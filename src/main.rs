use std::sync::Arc;
use clap::Parser;
use zafka::broker::Broker;
use zafka::config::settings::BrokerConfig;
use zafka::network::server::Server;
use tracing::info;
use tracing_subscriber::{fmt, EnvFilter};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("zafka=info".parse().unwrap()))
        .init();

    let config = BrokerConfig::parse();
    info!("Starting Zafka Broker ID {} on {}", config.broker_id, config.address);

    // Initialize the in-memory state
    let broker = Arc::new(Broker::new());

    let server = Server::new(&config.address, broker).await?;
    server.run().await?;
    
    Ok(())
}