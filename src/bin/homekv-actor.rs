use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result};
use clap::Parser;
use homekv::actor::ActorNode;
use tokio::net::TcpListener;

/// Experimental in-memory, eventually consistent RF=3 HomeKV server.
/// Only deploy on a trusted network. Peer traffic is unauthenticated.
#[derive(Parser)]
struct Args {
    /// Local member ID in the shared cluster configuration.
    #[arg(long)]
    id: u64,
    /// JSON roster containing cluster_id and nodes with id, data and peer addresses.
    #[arg(long)]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let config = serde_json::from_slice(&std::fs::read(args.config)?)?;
    let node = Arc::new(ActorNode::new(args.id, config)?);
    let data = TcpListener::bind(node.local().data)
        .await
        .context("binding data endpoint")?;
    let peer = TcpListener::bind(node.local().peer)
        .await
        .context("binding peer endpoint")?;
    eprintln!(
        "HomeKV actor {} serving {} (volatile, eventual consistency)",
        args.id,
        node.local().data
    );
    node.serve(data, peer).await
}
