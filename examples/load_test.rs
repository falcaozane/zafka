use zafka::client::producer::Producer;
use zafka::network::protocol::{encode, decode, Request, Response};
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Connecting to Zafka...");
    
    // 1. Setup: Create Topic (Using raw protocol for simplicity here)
    let mut setup_stream = TcpStream::connect("127.0.0.1:9092").await?;
    let req = Request::CreateTopic { topic: "user-events".to_string(), partitions: 3 };
    let mut buf = BytesMut::new();
    encode(&req, &mut buf)?;
    setup_stream.write_all(&buf).await?;
    let mut r_buf = BytesMut::with_capacity(4096);
    setup_stream.read_buf(&mut r_buf).await?;
    println!("Setup: {:?}", decode::<Response>(&mut r_buf)?);

    // 2. Connect the Producer API
    let mut producer = Producer::connect("127.0.0.1:9092").await?;

    // 3. Send Messages!
    for i in 0..10 {
        let payload = format!("Event data #{}", i).into_bytes();
        
        // Alternate between keyed messages and unkeyed messages
        let key = if i % 2 == 0 { Some(format!("user_{}", i % 3)) } else { None };
        
        match producer.send("user-events", key.clone(), payload).await {
            Ok((partition, offset)) => {
                println!("✅ Sent! Key: {:?} -> Partition: {} | Offset: {}", key, partition, offset);
            },
            Err(e) => println!("❌ Failed: {}", e),
        }
    }

    Ok(())
}