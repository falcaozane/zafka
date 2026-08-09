use crate::network::protocol::{encode, decode, Request, Response, ProtocolError};
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ConsumerError {
    #[error("Network error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("Broker error: {0}")]
    Broker(String),
}

#[derive(Debug)]
pub struct ConsumedMessage {
    pub offset: u64,
    pub key: Option<String>,
    pub payload: Vec<u8>,
}

pub struct Consumer {
    stream: TcpStream,
    pub group: String,
    pub topic: String,
    pub partition: u32,
}

impl Consumer {
    pub async fn connect(addr: &str, group: &str, topic: &str, partition: u32) -> Result<Self, ConsumerError> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self { 
            stream,
            group: group.to_string(),
            topic: topic.to_string(),
            partition,
        })
    }

    pub async fn poll(&mut self, max_messages: u32) -> Result<(Vec<ConsumedMessage>, u64), ConsumerError> {
        let req = Request::Fetch {
            group: self.group.clone(),
            topic: self.topic.clone(),
            partition: self.partition,
            max_messages,
        };

        let mut buf = BytesMut::new();
        encode(&req, &mut buf)?;
        self.stream.write_all(&buf).await?;

        // Allocate a larger buffer for fetching batches of data
        let mut read_buf = BytesMut::with_capacity(8192); 
        self.stream.read_buf(&mut read_buf).await?;
        
        let resp: Option<Response> = decode(&mut read_buf)?;
        match resp {
            Some(Response::FetchResult { partition: _, next_offset, messages }) => {
                let consumed = messages.into_iter().map(|(offset, key, payload)| {
                    ConsumedMessage { offset, key, payload }
                }).collect();
                Ok((consumed, next_offset))
            },
            Some(Response::Error(e)) => Err(ConsumerError::Broker(e)),
            _ => Err(ConsumerError::Broker("Unexpected response from broker".to_string())),
        }
    }
}