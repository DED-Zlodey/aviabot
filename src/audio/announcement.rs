use std::collections::HashSet;
use std::io::Cursor;

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD as BASE64_STANDARD, Engine as _};
use rubato::{FftFixedInOut, Resampler};
use serde::Deserialize;
use symphonia::core::audio::SampleBuffer;
use symphonia::core::codecs::{DecoderOptions, CODEC_TYPE_NULL};
use symphonia::core::errors::Error as SymphoniaError;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::{MediaSourceStream, MediaSourceStreamOptions};
use symphonia::core::meta::MetadataOptions;
use symphonia::core::probe::Hint;

use super::{FRAME_SAMPLES, SAMPLE_RATE};

/// Локаль аудиодорожки и слушателя объявления.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AudioLocale {
    Ru,
    En,
}

impl AudioLocale {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ru => "ru",
            Self::En => "en",
        }
    }
}

/// Входящее RabbitMQ-сообщение с локализованными MP3-файлами.
#[derive(Debug, Deserialize)]
pub struct AnnouncementMessage {
    pub country: i32,
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub files: Vec<AnnouncementFile>,
}

#[derive(Debug, Deserialize)]
pub struct AnnouncementFile {
    pub locale: AudioLocale,
    /// MP3 в base64.
    pub data: String,
}

/// Полностью декодированное объявление, готовое к покадровому воспроизведению.
#[derive(Debug)]
pub struct Announcement {
    pub country: i32,
    pub x: f64,
    pub y: f64,
    pub z: f64,
    pub ru: Option<Vec<[i16; FRAME_SAMPLES]>>,
    pub en: Option<Vec<[i16; FRAME_SAMPLES]>>,
}

impl AnnouncementMessage {
    /// Проверяет контракт и переводит все варианты в mono PCM 48 кГц.
    pub fn into_announcement(self) -> Result<Announcement> {
        if self.country != 101 && self.country != 201 {
            bail!("country должен быть 101 или 201, получено {}", self.country);
        }
        if !self.x.is_finite() || !self.y.is_finite() || !self.z.is_finite() {
            bail!("Координаты объявления должны быть конечными числами");
        }
        if self.files.is_empty() {
            bail!("Список files не должен быть пустым");
        }

        let mut locales = HashSet::new();
        for file in &self.files {
            if !locales.insert(file.locale) {
                bail!("Локаль {} указана более одного раза", file.locale.as_str());
            }
        }

        let mut ru = None;
        let mut en = None;
        for file in self.files {
            let mp3 = BASE64_STANDARD.decode(file.data).with_context(|| {
                format!("Некорректный base64 для локали {}", file.locale.as_str())
            })?;
            let decoded = decode_mp3(&mp3).with_context(|| {
                format!(
                    "Не удалось декодировать MP3 для локали {}",
                    file.locale.as_str()
                )
            })?;
            let frames = into_frames(decoded)?;

            match file.locale {
                AudioLocale::Ru => ru = Some(frames),
                AudioLocale::En => en = Some(frames),
            }
        }

        Ok(Announcement {
            country: self.country,
            x: self.x,
            y: self.y,
            z: self.z,
            ru,
            en,
        })
    }
}

#[derive(Debug)]
struct DecodedMp3 {
    sample_rate: u32,
    channels: usize,
    samples: Vec<f32>,
}

fn decode_mp3(bytes: &[u8]) -> Result<DecodedMp3> {
    let source = Cursor::new(bytes.to_vec());
    let stream = MediaSourceStream::new(Box::new(source), MediaSourceStreamOptions::default());
    let mut hint = Hint::new();
    hint.with_extension("mp3");

    let probed = symphonia::default::get_probe().format(
        &hint,
        stream,
        &FormatOptions::default(),
        &MetadataOptions::default(),
    )?;
    let mut reader = probed.format;
    let track = reader
        .tracks()
        .iter()
        .find(|track| track.codec_params.codec != CODEC_TYPE_NULL)
        .context("В MP3 не найдена аудиодорожка")?;
    let track_id = track.id;
    let mut decoder =
        symphonia::default::get_codecs().make(&track.codec_params, &DecoderOptions::default())?;

    let mut sample_rate = None;
    let mut channels = None;
    let mut samples = Vec::new();

    loop {
        let packet = match reader.next_packet() {
            Ok(packet) => packet,
            Err(SymphoniaError::IoError(error))
                if error.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break
            }
            Err(error) => return Err(error.into()),
        };
        if packet.track_id() != track_id {
            continue;
        }

        let decoded = match decoder.decode(&packet) {
            Ok(decoded) => decoded,
            Err(SymphoniaError::IoError(error))
                if error.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break
            }
            Err(error) => return Err(error.into()),
        };
        if decoded.frames() == 0 {
            continue;
        }

        let spec = *decoded.spec();
        let decoded_channels = spec.channels.count();
        if decoded_channels == 0 {
            bail!("MP3 содержит дорожку без каналов");
        }
        if let Some(rate) = sample_rate {
            if rate != spec.rate {
                bail!("Частота дискретизации меняется внутри MP3");
            }
        } else {
            sample_rate = Some(spec.rate);
        }
        if let Some(count) = channels {
            if count != decoded_channels {
                bail!("Число каналов меняется внутри MP3");
            }
        } else {
            channels = Some(decoded_channels);
        }

        let mut buffer = SampleBuffer::<f32>::new(decoded.capacity() as u64, spec);
        buffer.copy_interleaved_ref(decoded);
        for frame in buffer.samples().chunks_exact(decoded_channels) {
            let mono = frame.iter().copied().sum::<f32>() / decoded_channels as f32;
            samples.push(mono);
        }
    }

    let sample_rate = sample_rate.context("MP3 не содержит аудиосэмплов")?;
    if sample_rate == 0 {
        bail!("MP3 содержит нулевую частоту дискретизации");
    }

    Ok(DecodedMp3 {
        sample_rate,
        channels: channels.unwrap_or(0),
        samples,
    })
}

fn into_frames(decoded: DecodedMp3) -> Result<Vec<[i16; FRAME_SAMPLES]>> {
    let samples = resample_mono(decoded.samples, decoded.sample_rate)?;
    if samples.is_empty() {
        bail!("После декодирования MP3 не осталось сэмплов");
    }

    let frames = samples
        .chunks(FRAME_SAMPLES)
        .map(|chunk| {
            let mut frame = [0i16; FRAME_SAMPLES];
            for (target, sample) in frame.iter_mut().zip(chunk) {
                *target = (sample.clamp(-1.0, 1.0) * i16::MAX as f32) as i16;
            }
            frame
        })
        .collect();
    Ok(frames)
}

fn resample_mono(samples: Vec<f32>, source_rate: u32) -> Result<Vec<f32>> {
    if source_rate == SAMPLE_RATE as u32 {
        return Ok(samples);
    }
    if samples.is_empty() {
        return Ok(samples);
    }

    let mut resampler =
        FftFixedInOut::<f32>::new(source_rate as usize, SAMPLE_RATE, 1024, 1)?;
    let expected_len = ((samples.len() as u128 * SAMPLE_RATE as u128 + source_rate as u128 - 1)
        / source_rate as u128) as usize;
    let mut output = Vec::with_capacity(expected_len);

    let mut offset = 0;
    while offset < samples.len() {
        // FftFixedInOut требует не исходные 1024, а текущее число входных кадров,
        // которое для 44 100 → 48 000 может быть равно 1029.
        let input_frames = resampler.input_frames_next();
        let end = (offset + input_frames).min(samples.len());
        let mut input = samples[offset..end].to_vec();
        if input.len() < input_frames {
            input.resize(input_frames, 0.0);
        }
        let resampled = resampler.process(&[input], None)?;
        output.extend_from_slice(&resampled[0]);
        offset = end;
    }

    output.truncate(expected_len);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_unknown_locale() {
        let json = r#"{
            "country":101,"x":0.0,"y":0.0,"z":0.0,
            "files":[{"locale":"de","data":"AA=="}]
        }"#;
        assert!(serde_json::from_str::<AnnouncementMessage>(json).is_err());
    }

    #[test]
    fn rejects_invalid_country_before_decoding() {
        let message = AnnouncementMessage {
            country: 100,
            x: 0.0,
            y: 0.0,
            z: 0.0,
            files: vec![AnnouncementFile {
                locale: AudioLocale::Ru,
                data: "AA==".into(),
            }],
        };
        let error = message.into_announcement().unwrap_err().to_string();
        assert!(error.contains("country"));
    }

    #[test]
    fn rejects_duplicate_locale_before_decoding() {
        let message = AnnouncementMessage {
            country: 101,
            x: 0.0,
            y: 0.0,
            z: 0.0,
            files: vec![
                AnnouncementFile {
                    locale: AudioLocale::Ru,
                    data: "AA==".into(),
                },
                AnnouncementFile {
                    locale: AudioLocale::Ru,
                    data: "AA==".into(),
                },
            ],
        };
        let error = message.into_announcement().unwrap_err().to_string();
        assert!(error.contains("более одного раза"));
    }

    #[test]
    fn rejects_invalid_base64() {
        let message = AnnouncementMessage {
            country: 101,
            x: 0.0,
            y: 0.0,
            z: 0.0,
            files: vec![AnnouncementFile {
                locale: AudioLocale::Ru,
                data: "not base64".into(),
            }],
        };
        let error = message.into_announcement().unwrap_err().to_string();
        assert!(error.contains("base64"));
    }

    #[test]
    fn decodes_stereo_44100_and_resamples_to_48000() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/tone-44100-stereo.mp3"
        );
        let bytes = std::fs::read(path).expect("MP3 fixture должен существовать");
        let decoded = decode_mp3(&bytes).expect("MP3 должен декодироваться");

        assert_eq!(decoded.sample_rate, 44_100);
        assert_eq!(decoded.channels, 2);
        let expected_mono_samples = decoded.samples.len();
        assert!((10_000..=13_000).contains(&expected_mono_samples));

        let resampled = resample_mono(decoded.samples, decoded.sample_rate).unwrap();
        let expected_resampled =
            (expected_mono_samples as u128 * SAMPLE_RATE as u128 + 44_100 - 1) / 44_100;
        assert_eq!(resampled.len(), expected_resampled as usize);

        let decoded = decode_mp3(&bytes).unwrap();
        let frames = into_frames(decoded).unwrap();
        let expected_frames = (expected_resampled as usize).div_ceil(FRAME_SAMPLES);
        assert_eq!(frames.len(), expected_frames);
        assert!(frames.iter().flatten().any(|sample| *sample != 0));

        let used_in_last = expected_resampled as usize % FRAME_SAMPLES;
        if used_in_last != 0 {
            assert!(frames.last().unwrap()[used_in_last..]
                .iter()
                .all(|sample| *sample == 0));
        }
    }
}
