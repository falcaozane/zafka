// src/broker/partition.rs
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Message {
    pub offset: u64,
    pub key: Option<String>,
    pub payload: Vec<u8>,
}

pub struct Partition {
    pub id: u32,
    pub messages: Vec<Message>, // In Phase 3, this gets flushed to disk segments!
    pub next_offset: u64,
}

impl Partition {
    pub fn new(id: u32) -> Self {
        Self {
            id,
            messages: Vec::new(),
            next_offset: 0,
        }
    }

    // Appends a message and returns its assigned offset
    pub fn append(&mut self, key: Option<String>, payload: Vec<u8>) -> u64 {
        let offset = self.next_offset;
        self.messages.push(Message { offset, key, payload });
        self.next_offset += 1;
        offset
    }
}