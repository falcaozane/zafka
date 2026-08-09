use clap::Parser;

#[derive(Parser, Debug, Clone)]
#[command(author, version, about = "Mini-Kafka Broker")]
pub struct BrokerConfig {
    /// The address to bind the broker to
    #[arg(long, default_value = "127.0.0.1:9092")]
    pub address: String,

    /// Unique ID for this broker
    #[arg(long, default_value_t = 1)]
    pub broker_id: u32,
}