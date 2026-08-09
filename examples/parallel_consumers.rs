use zafka::client::consumer::Consumer;
use tokio::time::{sleep, Duration};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("Starting Zafka Consumer Group...");
    let mut handles = vec![];
    
    // Spawn a task for each partition
    for p in 0..3 {
        let handle = tokio::spawn(async move {
            let mut consumer = Consumer::connect(
                "127.0.0.1:9092", 
                "analytics-group",  // Our Consumer Group Name
                "user-events", 
                p
            ).await.expect("Failed to connect");
            
            println!("Consumer for Partition {} connected.", p);
            
            loop {
                match consumer.poll(5).await {
                    Ok((messages, next_offset)) => {
                        if messages.is_empty() {
                            sleep(Duration::from_millis(500)).await; // Wait if no messages
                            continue;
                        }
                        for msg in messages {
                            println!("[Partition {}] Offset: {} | Key: {:?} | Data: {}", 
                                p, msg.offset, msg.key, String::from_utf8_lossy(&msg.payload));
                        }
                    },
                    Err(e) => {
                        println!("Error polling: {}", e);
                        break;
                    }
                }
            }
        });
        handles.push(handle);
    }
    
    for handle in handles {
        handle.await?;
    }
    
    Ok(())
}