use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use serde::Deserialize;
use std::fs;
use std::path::Path;
use toml_edit::{value, DocumentMut};
use tsclientlib::Identity;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    pub ts3: Ts3Config,
    pub rabbitmq: RabbitMqConfig,
    #[serde(default)]
    pub seq: SeqConfig,
    pub relay: RelayConfig,
    pub audio: AudioConfig,
    #[serde(default)]
    pub db: DbConfig,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Ts3Config {
    pub address: String,
    pub name: String,
    pub channel: String,
    pub channel_password: Option<String>,
    pub server_password: Option<String>,
    pub identity_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RabbitMqConfig {
    pub enabled: bool,
    pub hostname: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    /// Queue for IL-2 player position / session events.
    pub queue: String,
    /// Optional separate queue for TS3 server query events (join/leave/moved).
    #[serde(default)]
    pub ts3_events_queue: Option<String>,
    /// Exchange that publishes TS3 events (consumer will bind the queue to it).
    #[serde(default)]
    pub ts3_events_exchange: Option<String>,
    /// Очередь локализованных MP3-объявлений.
    #[serde(default)]
    pub announcements_queue: Option<String>,
    /// Topic-exchange, в который публикуются объявления.
    #[serde(default)]
    pub announcements_exchange: Option<String>,
    /// Routing key объявлений; по умолчанию совпадает с именем очереди.
    #[serde(default)]
    pub announcements_routing_key: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct SeqConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_seq_url")]
    pub url: String,
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default = "default_app_name")]
    pub application_name: String,
}

fn default_seq_url() -> String {
    "http://localhost:5341".to_string()
}

fn default_app_name() -> String {
    "AviaBot".to_string()
}

#[derive(Debug, Clone, Deserialize)]
pub struct RelayConfig {
    pub max_distance: f64,
    pub coalition_check: bool,
    pub radio_effects_enabled: bool,
    /// If set, bypass position/coalition routing and whisper the mix to this TS3 client id.
    /// Useful for testing that the audio pipeline works end-to-end.
    #[serde(default)]
    pub force_whisper_client_id: Option<u16>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct AudioConfig {
    #[serde(default = "default_output_gain")]
    pub output_gain: f32,
    #[serde(default)]
    pub synthetic_speakers: usize,
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct DbConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_db_url")]
    pub url: String,
}

fn default_output_gain() -> f32 { 5.0 }

fn default_db_url() -> String {
    "postgres://HawUser:password@localhost:5432/HawDb".to_string()
}

impl Config {
    pub fn load<P: AsRef<Path>>(path: P) -> anyhow::Result<Self> {
        let content = fs::read_to_string(path)?;
        let config: Config = toml::from_str(&content)?;
        Ok(config)
    }

    /// Создаёт и сохраняет TS3 identity, если её ключ не задан в конфигурации.
    pub fn ensure_identity_key<P: AsRef<Path>>(&mut self, path: P) -> Result<bool> {
        if self
            .ts3
            .identity_key
            .as_deref()
            .is_some_and(|key| !key.trim().is_empty())
        {
            return Ok(false);
        }

        let identity = Identity::create();
        let key = format!(
            "{}V{}",
            identity.counter(),
            BASE64_STANDARD.encode(identity.key().to_short())
        );

        let path = path.as_ref();
        let content = fs::read_to_string(path)
            .with_context(|| format!("Failed to read configuration from {}", path.display()))?;
        let mut document = content
            .parse::<DocumentMut>()
            .with_context(|| format!("Failed to edit configuration from {}", path.display()))?;
        document["ts3"]["identity_key"] = value(key.clone());
        fs::write(path, document.to_string())
            .with_context(|| format!("Failed to save TS3 identity to {}", path.display()))?;

        self.ts3.identity_key = Some(key);
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_and_persists_identity_key_only_once() {
        let unique = format!(
            "aviabot-config-{}-{}.toml",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        let path = std::env::temp_dir().join(unique);
        fs::write(
            &path,
            r#"[ts3]
address = "127.0.0.1:9987"
name = "Dispatcher"
channel = "Test"
# Комментарий должен сохраниться

[rabbitmq]
enabled = false
hostname = "localhost"
port = 5672
username = "guest"
password = "guest"
queue = "queue"
exchange = "exchange"

[relay]
max_distance = 42000.0
coalition_check = true
radio_effects_enabled = true

[audio]
output_gain = 5.0
"#,
        )
        .unwrap();

        let mut config = Config::load(&path).unwrap();
        assert!(config.ensure_identity_key(&path).unwrap());
        let key = config.ts3.identity_key.unwrap();
        Identity::new_from_str(&key).unwrap();

        let saved = fs::read_to_string(&path).unwrap();
        assert!(saved.contains("# Комментарий должен сохраниться"));
        let mut reloaded = Config::load(&path).unwrap();
        assert!(!reloaded.ensure_identity_key(&path).unwrap());
        assert_eq!(reloaded.ts3.identity_key.as_deref(), Some(key.as_str()));

        fs::remove_file(path).unwrap();
    }
}
