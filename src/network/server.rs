use crate::network::protocol::{decode, encode, Request, Response, ProtocolError};
use crate::broker::Broker; // Import the broker
use bytes::BytesMut;
use std::sync::Arc; // Import Arc
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, error, info};

pub struct Server {
    listener: TcpListener,
    broker: Arc<Broker>, // Hold a reference to the broker state
}

impl Server {
    pub async fn new(address: &str, broker: Arc<Broker>) -> Result<Self, std::io::Error> {
        let listener = TcpListener::bind(address).await?;
        Ok(Self { listener, broker })
    }

    pub async fn run(self) -> Result<(), std::io::Error> {
        info!("Zafka Broker is listening for connections...");
        
        loop {
            let (socket, addr) = self.listener.accept().await?;
            info!("New client connected: {}", addr);
            
            // Clone the Arc<Broker> pointer for this specific client task
            let broker = self.broker.clone();
            
            tokio::spawn(async move {
                if let Err(e) = handle_client(socket, broker).await {
                    error!("Client {} disconnected with error: {}", addr, e);
                }
            });
        }
    }
}

async fn handle_client(mut socket: TcpStream, broker: Arc<Broker>) -> Result<(), ProtocolError> {
    let mut buf = BytesMut::with_capacity(4096);
    
    loop {
        let bytes_read = socket.read_buf(&mut buf).await?;
        if bytes_read == 0 {
            return Ok(()); 
        }

        while let Some(request) = decode::<Request>(&mut buf)? {
            debug!("Received request: {:?}", request);
            
                        let response = match request {
                Request::CreateTopic { topic, partitions } => {
                    match broker.create_topic(topic, partitions).await {
                        Ok(_) => Response::Success,
                        Err(e) => Response::Error(e),
                    }
                },
                Request::Produce { topic, key, payload } => {
                    match broker.produce(&topic, key, payload).await {
                        Ok((partition, offset)) => Response::ProduceAck { partition, offset },
                        Err(e) => Response::Error(e),
                    }
                },
                // Make sure Fetch is ABOVE the `_` catch-all
                Request::Fetch { group, topic, partition, max_messages } => {
                    match broker.fetch(&group, &topic, partition, max_messages as usize).await {
                        Ok((messages, next_offset)) => {
                            let resp_msgs = messages.into_iter().map(|m| (m.offset, m.key, m.payload)).collect();
                            Response::FetchResult { partition, next_offset, messages: resp_msgs }
                        },
                        Err(e) => Response::Error(e),
                    }
                },
            };

            let mut response_buf = BytesMut::new();
            encode(&response, &mut response_buf)?;
            socket.write_all(&response_buf).await?;
        }
    }
}