//! Run against the three nodes in actor-local.json. No cluster dependencies
//! are needed in the SDK process.
use std::time::Duration;

use anyhow::Result;
use homekv::client::{ClientConfig, HomeKvClient};
use tokio::time::{sleep, timeout};

async fn wait_for(client: &HomeKvClient, key: &str, expected: Option<&str>) -> Result<()> {
    timeout(Duration::from_secs(10), async {
        while client.get::<String>(key).await?.as_deref() != expected {
            sleep(Duration::from_millis(25)).await;
        }
        Ok(())
    })
    .await?
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut replicas = Vec::new();
    for port in 21001..=21003 {
        replicas.push(
            HomeKvClient::connect(ClientConfig::new(vec![format!("127.0.0.1:{port}")])).await?,
        );
    }
    let key = format!("actor-example-{}", rand::random::<u64>());
    replicas[0].set(&key, "hello").send().await?;
    for replica in &replicas {
        wait_for(replica, &key, Some("hello")).await?;
    }
    println!("All three replicas read hello for {key}");
    replicas[1].del(&key).await?;
    for replica in &replicas {
        wait_for(replica, &key, None).await?;
    }
    println!("All three replicas observed the delete");
    Ok(())
}
