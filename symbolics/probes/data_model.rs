use std::fs;
use std::path::Path;

use homekv::data_model::{
    DataCommand, DataError, DataResponse, DataValue, IdempotencyToken, SetCondition, ShardData,
    TotalF64, TtlSpec, ZAddOptions,
};

const INIT_TS_MS: u64 = 100;
const RETRY_TS_MS: u64 = 250;

fn build_initial(initial: &str) -> ShardData {
    let mut shard = ShardData::new();
    match initial {
        "absent" => {
            shard.apply_expire_batch(INIT_TS_MS, &[]);
        }
        "bytes-text" => {
            shard
                .apply_command(
                    INIT_TS_MS,
                    None,
                    DataCommand::Set {
                        key: b"k".to_vec(),
                        value: b"alpha".to_vec(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .expect("setup bytes-text");
        }
        "bytes-int" => {
            shard
                .apply_command(
                    INIT_TS_MS,
                    None,
                    DataCommand::Set {
                        key: b"k".to_vec(),
                        value: b"41".to_vec(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .expect("setup bytes-int");
        }
        "int64" => {
            shard
                .apply_command(
                    INIT_TS_MS,
                    None,
                    DataCommand::IncrBy {
                        key: b"k".to_vec(),
                        delta: 10,
                    },
                )
                .expect("setup int64");
        }
        "hash" => {
            shard
                .apply_command(
                    INIT_TS_MS,
                    None,
                    DataCommand::HSet {
                        key: b"k".to_vec(),
                        entries: vec![(b"f1".to_vec(), b"v1".to_vec())],
                    },
                )
                .expect("setup hash");
        }
        "zset" => {
            shard
                .apply_command(
                    INIT_TS_MS,
                    None,
                    DataCommand::ZAdd {
                        key: b"k".to_vec(),
                        options: ZAddOptions::default(),
                        items: vec![
                            (TotalF64::new(10.0).unwrap(), b"m0".to_vec()),
                            (TotalF64::new(10.0).unwrap(), b"m1".to_vec()),
                        ],
                    },
                )
                .expect("setup zset");
        }
        other => panic!("unexpected initial state {other}"),
    }
    shard
}

fn build_command(op: &str) -> (Option<IdempotencyToken>, DataCommand) {
    match op {
        "set-nx" => (
            None,
            DataCommand::Set {
                key: b"k".to_vec(),
                value: b"new".to_vec(),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        ),
        "cas-ver-mismatch" => (
            None,
            DataCommand::Set {
                key: b"k".to_vec(),
                value: b"cas".to_vec(),
                condition: SetCondition::IfVersion(99),
                ttl: TtlSpec::Clear,
                return_prev: false,
            },
        ),
        "incr" => (None, DataCommand::Incr { key: b"k".to_vec() }),
        "hset" => (
            None,
            DataCommand::HSet {
                key: b"k".to_vec(),
                entries: vec![(b"f2".to_vec(), b"v2".to_vec())],
            },
        ),
        "zadd-gt-ch" => (
            None,
            DataCommand::ZAdd {
                key: b"k".to_vec(),
                options: ZAddOptions {
                    gt: true,
                    ch: true,
                    ..Default::default()
                },
                items: vec![
                    (TotalF64::new(15.0).unwrap(), b"m1".to_vec()),
                    (TotalF64::new(5.0).unwrap(), b"m0".to_vec()),
                ],
            },
        ),
        "dedup-retry" => (
            Some(IdempotencyToken {
                client_id: 42,
                seq_no: 1,
            }),
            DataCommand::GetSet {
                key: b"k".to_vec(),
                value: b"dedup-v".to_vec(),
            },
        ),
        other => panic!("unexpected op {other}"),
    }
}

fn inspect_key(shard: &ShardData) -> (bool, u64) {
    match shard
        .read(&DataCommand::Inspect { key: b"k".to_vec() })
        .expect("inspect key")
    {
        DataResponse::Entry(Some(record)) => (true, record.version),
        DataResponse::Entry(None) => (false, 0),
        other => panic!("unexpected inspect response {other:?}"),
    }
}

fn classify_status(res: &Result<DataResponse, DataError>) -> &'static str {
    match res {
        Ok(DataResponse::Mutation(m)) if !m.applied => "cas-rejected",
        Ok(_) => "applied",
        Err(DataError::WrongType) => "wrong-type",
        Err(_) => "error",
    }
}

fn independent_logical_bytes(shard: &ShardData) -> u64 {
    shard
        .entries
        .iter()
        .map(|(k, rec)| {
            let payload: u64 = match &rec.value {
                DataValue::Bytes(v) => v.len() as u64,
                DataValue::Int64(_) => 8,
                DataValue::Hash(m) => m
                    .iter()
                    .map(|(f, v)| (f.len() as u64) + (v.len() as u64))
                    .sum(),
                DataValue::List(l) => l.iter().map(|e| e.len() as u64).sum(),
                DataValue::Set(s) => s.iter().map(|m| m.len() as u64).sum(),
                DataValue::ZSet(z) => z
                    .range(0, -1)
                    .iter()
                    .map(|(m, _)| (m.len() as u64) + 8)
                    .sum(),
            };
            (k.len() as u64) + payload
        })
        .sum()
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

#[test]
fn nomos_data_model_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let initials = ["absent", "bytes-text", "bytes-int", "int64", "hash", "zset"];
    let ops = [
        "set-nx",
        "cas-ver-mismatch",
        "incr",
        "hset",
        "zadd-gt-ch",
        "dedup-retry",
    ];
    let mut rows = Vec::with_capacity(initials.len() * ops.len());

    for initial in initials {
        for op in ops {
            let mut shard = build_initial(initial);
            let (before_live, before_version) = inspect_key(&shard);
            let before_digest = format!("{:016x}", shard.state_digest());

            let (token, cmd) = build_command(op);
            let res = shard.apply_command(INIT_TS_MS, token, cmd.clone());
            let status = classify_status(&res);
            let outcome = format!("{res:?}");
            let (after_live, after_version) = inspect_key(&shard);
            let after_digest = format!("{:016x}", shard.state_digest());

            let (retry_outcome, retry_version, retry_digest) = if op == "dedup-retry" {
                let retry_res = shard.apply_command(RETRY_TS_MS, token, cmd.clone());
                let retry_out = format!("{retry_res:?}");
                let (_, retry_ver) = inspect_key(&shard);
                let retry_dig = format!("{:016x}", shard.state_digest());
                (retry_out, retry_ver, retry_dig)
            } else {
                ("none".to_string(), after_version, "none".to_string())
            };

            let final_digest = format!("{:016x}", shard.state_digest());

            let mut replay = build_initial(initial);
            let _ = replay.apply_command(INIT_TS_MS, token, cmd.clone());
            if op == "dedup-retry" {
                let _ = replay.apply_command(RETRY_TS_MS, token, cmd);
            }
            let replay_digest = format!("{:016x}", replay.state_digest());

            let metrics = shard.metrics();
            let dedup_hits = metrics.dedup_hits;
            let logical_bytes = shard.logical_bytes;
            let metrics_logical_bytes = metrics.logical_bytes;
            let expected_bytes = independent_logical_bytes(&shard);
            let structural_ok = shard.validate_structural().is_ok();

            rows.push(format!(
                "{{:initial {} :op {} :before-live {before_live} :before-version {before_version} :before-digest {} :status {} :outcome {} :after-live {after_live} :after-version {after_version} :after-digest {} :retry-outcome {} :retry-version {retry_version} :retry-digest {} :final-digest {} :replay-digest {} :dedup-hits {dedup_hits} :logical-bytes {logical_bytes} :metrics-logical-bytes {metrics_logical_bytes} :expected-bytes {expected_bytes} :structural-ok {structural_ok}}}",
                edn_str(initial),
                edn_str(op),
                edn_str(&before_digest),
                edn_str(status),
                edn_str(&outcome),
                edn_str(&after_digest),
                edn_str(&retry_outcome),
                edn_str(&retry_digest),
                edn_str(&final_digest),
                edn_str(&replay_digest),
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("data_model.edn"), body).expect("write data_model.edn");
}
