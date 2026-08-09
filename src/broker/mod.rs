// src/broker/mod.rs
pub mod partition;
pub mod topic;

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::info;

use self::partition::Message;
use self::topic::Topic;

#[derive(Clone)]
pub struct Broker {
    // We wrap the HashMap in an Arc<RwLock<...>> so multiple async 
    // TCP connections can read/write to it safely without blocking the executor.
    pub topics: Arc<RwLock<HashMap<String, Arc<Topic>>>>,
    pub consumer_offsets: Arc<RwLock<HashMap<String, HashMap<String, HashMap<u32, u64>>>>>,
}

impl Broker {
    pub fn new() -> Self {
        Self {
            topics: Arc::new(RwLock::new(HashMap::new())),
            consumer_offsets: Arc::new(RwLock::new(HashMap::new())),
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
        // Auto-create with 3 partitions if it doesn't exist
        let topic = self.get_or_create_topic(topic_name, 3).await; 
        
        let partition_idx = topic.get_partition_index(&key) as usize;
        let partition_lock = &topic.partitions[partition_idx];
        let mut partition = partition_lock.write().await;
        let offset = partition.append(key, payload);
        
        Ok((partition.id, offset))
    }

    pub async fn fetch(&self, group: &str, topic_name: &str, partition_id: u32, max_messages: usize) -> Result<(Vec<Message>, u64), String> {
        
        // Auto-create with 3 partitions if it doesn't exist
        let topic = self.get_or_create_topic(topic_name, 3).await;
        
        if partition_id >= topic.partitions.len() as u32 {
            return Err("Invalid partition ID".to_string());
        }
        
        // 1. Get the last committed offset for this group/topic/partition
        let mut offsets = self.consumer_offsets.write().await;
        let group_offsets = offsets.entry(group.to_string()).or_default();
        let topic_offsets = group_offsets.entry(topic_name.to_string()).or_default();
        let current_offset = topic_offsets.entry(partition_id).or_insert(0);
        let offset_to_read = *current_offset;
        
        // 2. Read the messages from the partition (Read lock only!)
        let partition_lock = &topic.partitions[partition_id as usize];
        let partition = partition_lock.read().await; 
        let messages = partition.fetch(offset_to_read, max_messages);
        
        // 3. Auto-commit the offset (advance it by the number of messages read)
        let new_offset = offset_to_read + messages.len() as u64;
        *current_offset = new_offset;
        
        Ok((messages, new_offset))
    }

    pub async fn get_or_create_topic(&self, topic_name: &str, default_partitions: u32) -> Arc<Topic> {
        // 1. Fast path: Cheap Read Lock
        {
            let topics = self.topics.read().await;
            if let Some(topic) = topics.get(topic_name) {
                return topic.clone();
            }
        } // Read lock is dropped here!

        // 2. Slow path: Expensive Write Lock
        let mut topics = self.topics.write().await;
        
        // 3. Double-check: Another async task might have created it while we waited for the write lock!
        if let Some(topic) = topics.get(topic_name) {
            return topic.clone();
        }

        // 4. Create and insert
        let topic = Topic::new(topic_name.to_string(), default_partitions);
        let arc_topic = Arc::new(topic);
        topics.insert(topic_name.to_string(), arc_topic.clone());
        info!("Auto-created topic '{}' with {} partitions", topic_name, default_partitions);
        arc_topic
    }
}

