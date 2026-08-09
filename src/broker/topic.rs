// src/broker/topic.rs
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use tokio::sync::RwLock;
use crate::broker::partition::Partition;

pub struct Topic {
    pub name: String,
    pub partitions: Vec<Arc<RwLock<Partition>>>,
    // AtomicU32 is lock-free and perfectly safe for concurrent round-robin counting
    rr_counter: AtomicU32, 
}

impl Topic {
    pub fn new(name: String, num_partitions: u32) -> Self {
        let mut partitions = Vec::with_capacity(num_partitions as usize);
        for i in 0..num_partitions {
            partitions.push(Arc::new(RwLock::new(Partition::new(i))));
        }
        Self { 
            name, 
            partitions,
            rr_counter: AtomicU32::new(0),
        }
    }

    pub fn get_partition_index(&self, key: &Option<String>) -> u32 {
        let num_partitions = self.partitions.len() as u32;
        if num_partitions == 0 { return 0; } 
        
        match key {
            Some(k) => {
                // djb2 hash algorithm - fast, standard string hashing
                let mut hash: u32 = 5381;
                for byte in k.bytes() {
                    hash = ((hash << 5).wrapping_add(hash)).wrapping_add(byte as u32);
                }
                hash % num_partitions
            },
            None => {
                // Round Robin for messages without a key
                self.rr_counter.fetch_add(1, Ordering::Relaxed) % num_partitions
            }
        }
    }
}