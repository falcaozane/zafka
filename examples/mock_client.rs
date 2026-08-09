use zafka::network::protocol::{encode, decode, Request, Response};
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Connecting to Zafka Broker...");
    let mut stream = TcpStream::connect("127.0.0.1:9092").await?;
    
    // 1. Create a Request
    let req = Request::CreateTopic {
        topic: "my-test-topic".to_string(),
        partitions: 3,
    };
    
    // 2. Encode and Send
    let mut buf = BytesMut::new();
    encode(&req, &mut buf)?;
    stream.write_all(&buf).await?;
    println!("Sent CreateTopic request!");
    
    // 3. Read and Decode Response
    let mut read_buf = BytesMut::with_capacity(4096);
    stream.read_buf(&mut read_buf).await?;
    
    let resp: Option<Response> = decode(&mut read_buf)?;
    println!("Received response: {:?}", resp);
    
    Ok(())
}