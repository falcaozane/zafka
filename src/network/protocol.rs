use bytes::{Buf, BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProtocolError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    
    #[error("Serialization error: {0}")]
    Serialization(String),
    
    #[error("Invalid frame length")]
    InvalidFrame,
}

// --- The Messages ---

#[derive(Debug, Serialize, Deserialize)]
pub enum Request {
    Produce {
        topic: String,
        key: Option<String>, // Used for consistent hashing to partitions
        payload: Vec<u8>,
    },
    Fetch {
        group: String,
        topic: String,
        partition: u32,
        max_messages: u32,
    },
    CreateTopic {
        topic: String,
        partitions: u32,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Response {
    ProduceAck { partition: u32, offset: u64 },
    FetchResult { 
        partition: u32, 
        next_offset: u64, 
        messages: Vec<(u64, Option<String>, Vec<u8>)> // (offset, key, payload)
    },
    Success,
    Error(String),
}

// --- The Framing Logic ---

pub fn encode<T: Serialize>(msg: &T, buf: &mut BytesMut) -> Result<(), ProtocolError> {
    let serialized = bincode::serialize(msg).map_err(|e| ProtocolError::Serialization(e.to_string()))?;
    let len = serialized.len() as u32;
    
    buf.reserve(4 + serialized.len());
    buf.put_u32(len); // `put_u32` writes in Big-Endian by default
    buf.put_slice(&serialized);
    
    Ok(())
}

pub fn decode<T: for<'de> Deserialize<'de>>(buf: &mut BytesMut) -> Result<Option<T>, ProtocolError> {
    if buf.len() < 4 {
        return Ok(None); // Not enough data for the length prefix yet
    }
    
    // Peek at the length without consuming it
    let mut len_bytes = [0u8; 4];
    len_bytes.copy_from_slice(&buf[..4]);
    let len = u32::from_be_bytes(len_bytes) as usize;

    // SECURITY: Prevent malicious clients from forcing us to allocate gigabytes of RAM
    if len > 10 * 1024 * 1024 {
        return Err(ProtocolError::InvalidFrame);
    }

    if buf.len() < 4 + len {
        return Ok(None); // We have the length, but not the full payload yet
    }

    // Consume the length prefix
    buf.advance(4);
    let payload = buf.split_to(len);
    
    let msg: T = bincode::deserialize(&payload).map_err(|e| ProtocolError::Serialization(e.to_string()))?;
    Ok(Some(msg))
}