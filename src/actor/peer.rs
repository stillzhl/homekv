//! One push stream per neighbor. Reconnection starts from revision zero,
//! repairing a lost acknowledgement or an empty, restarted replica. A
//! connected peer only receives changed keys.
use super::shard::{Page, Record, Stamp, PAGE_BYTES, PAGE_RECORDS};
use super::ActorNode;
use crate::data_model::DataModelLimits;
use crate::data_plane::CodecLimits;
use crate::storage::{shard_for_key, LOGICAL_SHARD_COUNT};
use anyhow::{ensure, Context, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufStream};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

type Stream = BufStream<TcpStream>;
const MAGIC: u32 = u32::from_be_bytes(*b"HKA1");
const TOMBSTONE: u32 = u32::MAX;
const PING: u16 = u16::MAX;
const ACK: u8 = 1;
const DEADLINE: Duration = Duration::from_secs(5);
const INTERVAL: Duration = Duration::from_millis(100);
const MAX_CONNECTIONS: usize = 16;

impl ActorNode {
    /// Accept inbound merges only. Embedders can drive outbound repair with
    /// sync_peer, or use serve for both directions and the v2 data endpoint.
    pub async fn serve_peers(self: Arc<Self>, listener: TcpListener) -> Result<()> {
        ensure!(
            listener.local_addr()? == self.local.peer,
            "wrong peer listener"
        );
        let mut tasks = JoinSet::new();
        loop {
            tokio::select! {
                Some(result) = tasks.join_next() => { result?; }
                incoming = listener.accept(), if tasks.len() < MAX_CONNECTIONS => {
                    let (socket, _) = incoming?;
                    socket.set_nodelay(true)?;
                    let node = self.clone();
                    tasks.spawn(async move {
                        if let Err(error) = node.receive(BufStream::new(socket)).await {
                            log::debug!("actor peer closed: {error:#}");
                        }
                    });
                }
            }
        }
    }

    async fn receive(&self, mut io: Stream) -> Result<()> {
        let source = timeout(DEADLINE, async {
            ensure!(io.read_u32().await? == MAGIC, "unknown peer protocol");
            ensure!(
                io.read_u128().await? == self.roster,
                "cluster or roster mismatch"
            );
            ensure!(io.read_u64().await? == self.local.id, "wrong target");
            let source = io.read_u64().await?;
            ensure!(self.shared.contains_key(&source), "unknown peer");
            acknowledge(&mut io).await?;
            Ok::<_, anyhow::Error>(source)
        })
        .await??;
        loop {
            timeout(DEADLINE, self.receive_page(&mut io, source)).await??;
        }
    }

    async fn receive_page(&self, io: &mut Stream, source: u64) -> Result<()> {
        let shard = io.read_u16().await?;
        if shard == PING {
            return acknowledge(io).await;
        }
        ensure!(shard < LOGICAL_SHARD_COUNT, "invalid shard");
        let voters = self.topology.shards[usize::from(shard)].voters;
        ensure!(
            voters.contains(&source) && voters.contains(&self.local.id),
            "non-replica"
        );
        let count = usize::from(io.read_u16().await?);
        ensure!((1..=PAGE_RECORDS).contains(&count), "invalid page length");
        let mut records = Vec::with_capacity(count);
        let mut bytes = 0;
        for _ in 0..count {
            let stamp = Stamp {
                tick: io.read_u64().await?,
                writer: io.read_u64().await?,
            };
            ensure!(
                stamp.tick != 0 && voters.contains(&stamp.writer),
                "invalid stamp"
            );
            let key_len = usize::from(io.read_u16().await?);
            let len = io.read_u32().await?;
            let size = if len == TOMBSTONE { 0 } else { len as usize };
            ensure!(
                key_len <= DataModelLimits::default().max_key_bytes
                    && size <= CodecLimits::default().max_value,
                "record too large"
            );
            bytes += key_len + size;
            ensure!(count == 1 || bytes <= PAGE_BYTES, "page too large");
            let mut key = vec![0; key_len];
            io.read_exact(&mut key).await?;
            ensure!(shard_for_key(&key).as_u16() == shard, "wrong shard");
            let value = if len == TOMBSTONE {
                None
            } else {
                let mut value = vec![0; size];
                io.read_exact(&mut value).await?;
                Some(value)
            };
            records.push(Record { stamp, key, value });
        }
        // A malformed or truncated page cannot install a valid prefix.
        ensure!(
            self.replica(shard).merge(records).await?,
            "revision exhausted"
        );
        acknowledge(io).await
    }

    /// Push all changes visible at the start of a pass, including retained
    /// deletes. A failure may have delivered a prefix. Retry is safe.
    pub async fn sync_peer(&self, id: u64) -> Result<()> {
        self.push(id, false).await
    }

    pub(super) async fn replicate(&self, id: u64) {
        loop {
            if let Err(error) = self.push(id, true).await {
                log::debug!("replication to {id} interrupted: {error:#}");
            }
            sleep(Duration::from_secs(1)).await;
        }
    }

    async fn push(&self, id: u64, continuous: bool) -> Result<()> {
        let shards = self.shared.get(&id).context("not a replication neighbor")?;
        let mut io = timeout(DEADLINE, async {
            let socket = TcpStream::connect(self.members[&id].peer).await?;
            socket.set_nodelay(true)?;
            let mut io = BufStream::new(socket);
            io.write_u32(MAGIC).await?;
            io.write_u128(self.roster).await?;
            io.write_u64(id).await?;
            io.write_u64(self.local.id).await?;
            wait_ack(&mut io).await?;
            Ok::<_, anyhow::Error>(io)
        })
        .await??;
        let mut cursors = vec![0; shards.len()];
        let mut targets = vec![0; shards.len()];
        loop {
            for (target, &shard) in targets.iter_mut().zip(shards) {
                *target = self.replicas[usize::from(shard)]
                    .get()
                    .map_or(0, |r| r.revision());
            }
            // Round robin across shards so a large backlog cannot starve others.
            loop {
                let mut pending = false;
                for (index, &shard) in shards.iter().enumerate() {
                    if cursors[index] >= targets[index] {
                        continue;
                    }
                    let page = self.replica(shard).page(cursors[index]).await?;
                    ensure!(page.through > cursors[index], "missing change");
                    timeout(DEADLINE, send_page(&mut io, shard, &page)).await??;
                    cursors[index] = page.through;
                    pending |= page.through < targets[index];
                }
                if !pending {
                    break;
                }
            }
            if !continuous {
                return Ok(());
            }
            sleep(INTERVAL).await;
            // Detect a peer restart even when no new writes arrive.
            timeout(DEADLINE, async {
                io.write_u16(PING).await?;
                wait_ack(&mut io).await
            })
            .await??;
        }
    }
}

async fn send_page(io: &mut Stream, shard: u16, page: &Page) -> Result<()> {
    io.write_u16(shard).await?;
    io.write_u16(page.records.len() as u16).await?;
    for record in &page.records {
        io.write_u64(record.stamp.tick).await?;
        io.write_u64(record.stamp.writer).await?;
        io.write_u16(record.key.len() as u16).await?;
        io.write_u32(record.value.as_ref().map_or(TOMBSTONE, |v| v.len() as u32))
            .await?;
        io.write_all(&record.key).await?;
        if let Some(value) = &record.value {
            io.write_all(value).await?;
        }
    }
    wait_ack(io).await
}

async fn wait_ack(io: &mut Stream) -> Result<()> {
    io.flush().await?;
    ensure!(io.read_u8().await? == ACK, "invalid acknowledgement");
    Ok(())
}

async fn acknowledge(io: &mut Stream) -> Result<()> {
    io.write_u8(ACK).await?;
    io.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::actor::{ClusterConfig, Member};

    #[tokio::test]
    async fn malformed_pages_never_install_a_valid_prefix() {
        let node = ActorNode::new(
            1,
            ClusterConfig {
                cluster_id: "actor-tests-0001".into(),
                nodes: (1..=3)
                    .map(|id| Member {
                        id,
                        data: format!("127.0.0.1:90{id}").parse().unwrap(),
                        peer: format!("127.0.0.1:91{id}").parse().unwrap(),
                    })
                    .collect(),
            },
        )
        .unwrap();
        let key = b"key";
        let shard = shard_for_key(key).as_u16();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        for fault in ["truncated", "oversize", "wrong-shard", "foreign-writer"] {
            let mut sender = TcpStream::connect(listener.local_addr().unwrap())
                .await
                .unwrap();
            let mut receiver = BufStream::new(listener.accept().await.unwrap().0);
            sender.write_u16(shard).await.unwrap();
            sender.write_u16(2).await.unwrap();
            for i in 0..2 {
                let bad = i == 1;
                sender.write_u64(1).await.unwrap();
                sender
                    .write_u64(if bad && fault == "foreign-writer" {
                        4
                    } else {
                        2
                    })
                    .await
                    .unwrap();
                sender.write_u16(3).await.unwrap();
                sender
                    .write_u32(if bad && fault == "oversize" {
                        u32::MAX - 1
                    } else {
                        1
                    })
                    .await
                    .unwrap();
                let bytes = if bad && fault == "wrong-shard" {
                    b"bad"
                } else {
                    key
                };
                sender.write_all(bytes).await.unwrap();
                if !bad || fault != "truncated" {
                    sender.write_u8(7).await.unwrap();
                }
            }
            sender.shutdown().await.unwrap();
            assert!(
                node.receive_page(&mut receiver, 2).await.is_err(),
                "{fault}"
            );
            assert!(node.replicas[usize::from(shard)].get().is_none());
        }
    }
}
