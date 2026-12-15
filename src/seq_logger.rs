use std::fmt;
use std::sync::{Arc, RwLock};

use chrono::Utc;
use reqwest::Client;
use serde_json::{json, Map, Value};
use tokio::sync::{mpsc, oneshot};
use tracing::field::{Field, Visit};
use tracing::{error, info, warn, Event, Level, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

/// Single event in CLEF format for Seq.
#[derive(Debug, Clone)]
pub struct SeqEvent {
    pub message_template: String,
    pub level: &'static str,
    pub properties: Map<String, Value>,
}

impl SeqEvent {
    pub fn new(template: impl Into<String>, level: &'static str) -> Self {
        Self {
            message_template: template.into(),
            level,
            properties: Map::new(),
        }
    }

    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}

/// Слой tracing, пересылающий общие события приложения в Seq.
#[derive(Clone, Default)]
pub struct SeqLayer {
    logger: Arc<RwLock<Option<Arc<SeqLogger>>>>,
}

impl SeqLayer {
    pub fn set_logger(&self, logger: Arc<SeqLogger>) {
        *self.logger.write().expect("Seq logger lock poisoned") = Some(logger);
    }

    pub async fn flush(&self) {
        let logger = self.logger.read().expect("Seq logger lock poisoned").clone();
        if let Some(logger) = logger {
            logger.flush().await;
        }
    }
}

impl<S> Layer<S> for SeqLayer
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let metadata = event.metadata();
        // Не отправляем события отправителя обратно в Seq, чтобы не создать цикл.
        if metadata.target() == module_path!() {
            return;
        }

        let logger = self.logger.read().expect("Seq logger lock poisoned").clone();
        let Some(logger) = logger else {
            return;
        };

        let mut visitor = SeqEventVisitor::default();
        event.record(&mut visitor);
        let level = match *metadata.level() {
            Level::ERROR => "Error",
            Level::WARN => "Warning",
            Level::INFO => "Information",
            Level::DEBUG => "Debug",
            Level::TRACE => "Verbose",
        };
        let message = visitor
            .message
            .unwrap_or_else(|| metadata.name().to_string());
        let mut seq_event = SeqEvent::new(message, level)
            .with_property("SourceContext", metadata.target().to_string());
        if let Some(file) = metadata.file() {
            seq_event = seq_event.with_property("SourceFile", file.to_string());
        }
        if let Some(line) = metadata.line() {
            seq_event = seq_event.with_property("SourceLine", i64::from(line));
        }
        for (key, value) in visitor.properties {
            seq_event = seq_event.with_property(key, value);
        }
        logger.log(seq_event);
    }
}

#[derive(Default)]
struct SeqEventVisitor {
    message: Option<String>,
    properties: Map<String, Value>,
}

impl SeqEventVisitor {
    fn insert(&mut self, field: &Field, value: Value) {
        if field.name() == "message" {
            self.message = Some(value_to_string(value));
        } else {
            self.properties.insert(field.name().to_string(), value);
        }
    }
}

impl Visit for SeqEventVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.insert(field, Value::String(format!("{:?}", value)));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.insert(field, Value::String(value.to_string()));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.insert(field, Value::from(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.insert(field, Value::from(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.insert(field, Value::from(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.insert(field, Value::from(value));
    }
}

fn value_to_string(value: Value) -> String {
    match value {
        Value::String(value) => value,
        other => other.to_string(),
    }
}

enum SeqCommand {
    Event(SeqEvent),
    Flush(oneshot::Sender<()>),
}

/// Async batch sender to a Seq server.
/// Events are queued on an unbounded channel and flushed in the background.
pub struct SeqLogger {
    tx: mpsc::UnboundedSender<SeqCommand>,
}

impl SeqLogger {
    pub fn new(seq_url: String, api_key: Option<String>, app_name: String) -> Arc<Self> {
        let (tx, mut rx) = mpsc::unbounded_channel::<SeqCommand>();
        let client = Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| Client::new());

        tokio::spawn(async move {
            let mut batch: Vec<SeqEvent> = Vec::with_capacity(128);
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
            info!("Seq background sender started for {}", seq_url);

            loop {
                tokio::select! {
                    Some(command) = rx.recv() => {
                        match command {
                            SeqCommand::Event(event) => {
                                batch.push(event);
                                if batch.len() >= 100 {
                                    Self::send_batch(&client, &seq_url, &api_key, &app_name, &batch).await;
                                    batch.clear();
                                }
                            }
                            SeqCommand::Flush(done) => {
                                if !batch.is_empty() {
                                    Self::send_batch(&client, &seq_url, &api_key, &app_name, &batch).await;
                                    batch.clear();
                                }
                                let _ = done.send(());
                            }
                        }
                    }
                    _ = interval.tick() => {
                        if !batch.is_empty() {
                            Self::send_batch(&client, &seq_url, &api_key, &app_name, &batch).await;
                            batch.clear();
                        }
                    }
                }
            }
        });

        Arc::new(Self { tx })
    }

    /// Send an event. Never blocks the caller.
    pub fn log(&self, event: SeqEvent) {
        if let Err(e) = self.tx.send(SeqCommand::Event(event)) {
            warn!("Seq channel closed, dropping event: {:?}", e);
        }
    }

    /// Отправляет все события, поставленные в очередь до вызова.
    pub async fn flush(&self) {
        let (done_tx, done_rx) = oneshot::channel();
        if self.tx.send(SeqCommand::Flush(done_tx)).is_ok() {
            let _ = done_rx.await;
        }
    }

    async fn send_batch(
        client: &Client,
        seq_url: &str,
        api_key: &Option<String>,
        app_name: &str,
        events: &[SeqEvent],
    ) {
        let mut body = String::with_capacity(events.len() * 256);
        for event in events {
            let mut obj = json!({
                "@t": Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                "@mt": &event.message_template,
                "@l": event.level,
                "Application": app_name,
            });
            if let Some(map) = obj.as_object_mut() {
                for (k, v) in &event.properties {
                    map.insert(k.clone(), v.clone());
                }
            }
            body.push_str(&obj.to_string());
            body.push('\n');
        }

        let url = format!("{}/api/events/raw?clef", seq_url.trim_end_matches('/'));
        let mut req = client
            .post(&url)
            .header("Content-Type", "application/vnd.serilog.clef")
            .body(body);

        if let Some(key) = api_key {
            req = req.header("X-Seq-ApiKey", key);
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    info!("Seq batch sent ({} events) -> {}", events.len(), status);
                } else {
                    let body = resp.text().await.unwrap_or_default();
                    warn!("Seq rejected batch: {} — {}", status, body);
                }
            }
            Err(e) => {
                error!("Seq batch send failed: {:?}", e);
            }
        }
    }
}
