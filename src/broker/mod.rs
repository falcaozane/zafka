// src/broker/mod.rs
pub mod partition;
pub mod topic;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

use self::topic::Topic;

#[derive(Clone)]
pub struct Broker {
    // We wrap the HashMap in an Arc<RwLock<...>> so multiple async 
    // TCP connections can read/write to it safely without blocking the executor.
    pub topics: Arc<RwLock<HashMap<String, Arc<Topic>>>>,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            topics: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    pub async fn create_topic(&self, name: String, num_partitions: u32) -> Result<(), String> {
        let mut topics = self.topics.write().await;
        
        if topics.contains_key(&name) {
            return Err(format!("Topic {} already exists", name));
        }

        let topic = Topic::new(name.clone(), num_partitions);
        topics.insert(name.clone(), Arc::new(topic));
        info!("Topic '{}' created with {} partitions", name, num_partitions);
        Ok(())
    }
    
    pub async fn get_topic(&self, name: &str) -> Option<Arc<Topic>> {
        let topics = self.topics.read().await;
        topics.get(name).cloned()
    }

        pub async fn produce(&self, topic_name: &str, key: Option<String>, payload: Vec<u8>) -> Result<(u32, u64), String> {
        // 1. Read-lock the topics map to find our topic
        let topics = self.topics.read().await;
        let topic = topics.get(topic_name).ok_or_else(|| format!("Topic {} not found", topic_name))?;
        
        // 2. Calculate which partition this message belongs to
        let partition_idx = topic.get_partition_index(&key) as usize;
        let partition_lock = &topic.partitions[partition_idx];
        
        // 3. Write-lock ONLY that specific partition (fine-grained locking!)
        // This allows other clients to write to different partitions concurrently.
        let mut partition = partition_lock.write().await;
        let offset = partition.append(key, payload);
        
        Ok((partition.id, offset))
    }
}

