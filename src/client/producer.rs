use crate::network::protocol::{encode, decode, Request, Response, ProtocolError};
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ProducerError {
    #[error("Network error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Protocol error: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("Broker error: {0}")]
    Broker(String),
}

pub struct Producer {
    stream: TcpStream,
}

impl Producer {
    pub async fn connect(addr: &str) -> Result<Self, ProducerError> {
        let stream = TcpStream::connect(addr).await?;
        Ok(Self { stream })
    }

    pub async fn send(&mut self, topic: &str, key: Option<String>, payload: Vec<u8>) -> Result<(u32, u64), ProducerError> {
        let req = Request::Produce {
            topic: topic.to_string(),
            key,
            payload,
        };

        let mut buf = BytesMut::new();
        encode(&req, &mut buf)?;
        self.stream.write_all(&buf).await?;

        let mut read_buf = BytesMut::with_capacity(4096);
        self.stream.read_buf(&mut read_buf).await?;
        
        let resp: Option<Response> = decode(&mut read_buf)?;
        match resp {
            Some(Response::ProduceAck { partition, offset }) => Ok((partition, offset)),
            Some(Response::Error(e)) => Err(ProducerError::Broker(e)),
            _ => Err(ProducerError::Broker("Unexpected response from broker".to_string())),
        }
    }
}