mod audio;
mod config;
mod db;
mod position;
mod rabbitmq;
mod seq_logger;
mod test_load;
mod ts3_client;
mod ts3_client_list;

use std::path::PathBuf;
use std::sync::Arc;

use crate::seq_logger::SeqLayer;
use crate::ts3_client_list::{Ts3ClientInfo, Ts3ClientList};
use anyhow::{Context, Result};
use tracing::{error, info, warn};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() {
    let seq_layer = SeqLayer::default();
    init_logging(seq_layer.clone());

    let result = run(seq_layer.clone()).await;
    if let Err(e) = &result {
        error!("Fatal error: {:#}", e);
    }
    seq_layer.flush().await;
    if result.is_err() {
        std::process::exit(1);
    }
}

fn init_logging(seq_layer: SeqLayer) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer().with_ansi(false))
        .with(seq_layer)
        .init();

    std::panic::set_hook(Box::new(|panic| {
        error!(
            "Panic: {}\nBacktrace:\n{}",
            panic,
            std::backtrace::Backtrace::force_capture()
        );
    }));
}

fn executable_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|path| path.parent().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."))
}

async fn run(seq_layer: SeqLayer) -> Result<()> {
    let config_path = executable_dir().join("config.toml");
    let mut cfg = config::Config::load(&config_path)
        .with_context(|| format!("Failed to load configuration from {}", config_path.display()))?;
    info!("Configuration loaded");

    let position_service = Arc::new(position::PlayerPositionService::new());

    // Optional Seq logger for structured remote logging.
    let seq_logger = if cfg.seq.enabled {
        let logger = seq_logger::SeqLogger::new(
            cfg.seq.url.clone(),
            cfg.seq.api_key.clone(),
            cfg.seq.application_name.clone(),
        );
        seq_layer.set_logger(logger.clone());
        info!(
            "Seq logging enabled at {} (app={})",
            cfg.seq.url, cfg.seq.application_name
        );
        Some(logger)
    } else {
        info!("Seq logging disabled");
        None
    };

    if cfg.ensure_identity_key(&config_path)? {
        info!("TS3 identity generated and saved to {}", config_path.display());
    }

    // Shared TS3 client list cache (populated from DB + runtime events).
    let client_list = Arc::new(Ts3ClientList::new());

    // Готовые PCM-объявления передаются микшеру через ограниченную очередь.
    let (announcement_tx, announcement_rx) = crossbeam::channel::bounded(8);

    // Seed client list from PostgreSQL if enabled.
    if cfg.db.enabled {
        match db::connect(&cfg.db.url).await {
            Ok(pool) => {
                match db::fetch_online_users(&pool).await {
                    Ok(users) => {
                        for (uid, client_id) in users {
                            client_list.insert_or_update(Ts3ClientInfo {
                                client_id,
                                uid: Some(uid),
                            });
                        }
                    }
                    Err(e) => {
                        warn!("Failed to fetch online TS3 users from DB: {}", e);
                    }
                }
            }
            Err(e) => {
                warn!("Failed to connect to PostgreSQL: {}", e);
            }
        }
    }

    // Start RabbitMQ IL-2 consumer (player positions / sessions).
    let rabbit = rabbitmq::RabbitMqConsumer::new(
        cfg.rabbitmq.clone(),
        position_service.clone(),
        seq_logger.clone(),
    );
    let rabbit_task = tokio::spawn(async move {
        if let Err(e) = rabbit.run().await {
            error!("RabbitMQ IL-2 consumer error: {:?}", e);
        }
    });

    // Start RabbitMQ TS3 consumer (query bot events: join/leave/moved).
    let client_list_for_ts3_rabbit = client_list.clone();
    let rabbit_ts3 = rabbitmq::RabbitMqTs3Consumer::new(
        cfg.rabbitmq.clone(),
        client_list_for_ts3_rabbit,
    );
    let rabbit_ts3_task = tokio::spawn(async move {
        if let Err(e) = rabbit_ts3.run().await {
            error!("RabbitMQ TS3 consumer error: {:?}", e);
        }
    });

    // Start RabbitMQ announcement consumer (localized MP3 files).
    let rabbit_announcements = rabbitmq::RabbitMqAnnouncementConsumer::new(
        cfg.rabbitmq.clone(),
        announcement_tx,
    );
    let rabbit_announcements_task = tokio::spawn(async move {
        if let Err(e) = rabbit_announcements.run().await {
            error!("RabbitMQ announcement consumer error: {:?}", e);
        }
    });

    // Start TS3 client (blocks until shutdown)
    let ts3 = ts3_client::Ts3Client::new(cfg.ts3, cfg.relay, cfg.audio, position_service);
    let ts3_result = ts3.run(client_list, announcement_rx).await;

    // Shutdown
    rabbit_task.abort();
    rabbit_ts3_task.abort();
    rabbit_announcements_task.abort();
    ts3_result?;
    Ok(())
}
