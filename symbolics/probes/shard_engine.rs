use std::fs;
use std::path::Path;
use std::sync::Arc;

use homekv::data_model::{
    Clock, DataCommand, DataError, DataModelMetricsSnapshot, DataResponse, IdempotencyToken,
    SeededRng, SetCondition, SimClock, TtlSpec,
};
use homekv::storage::{shard_for_key, ShardEngine, ShardEngineError, ShardId};

const INIT_TS_MS: u64 = 1_000;
const BASELINE_TS_MS: u64 = 500;

struct ScenarioFacts {
    status: &'static str,
    secondary_status: &'static str,
    wrong_shard_rejected: bool,
    before_mutations: u64,
    after_mutations: u64,
    before_digest: String,
    after_digest: String,
    shard_key_count: u64,
    v2_type_sum: u64,
    shard_logical_bytes: u64,
    v2_logical_bytes: u64,
    expected_bytes: u64,
    empty_metrics_keys: u64,
    after_metrics_keys: u64,
    metrics_keys_match: bool,
    cas_succeeded: u64,
    active_expirations: u64,
    dedup_hits: u64,
}

fn keys_for_shard(shard: ShardId, count: usize) -> Vec<Vec<u8>> {
    let mut keys = Vec::with_capacity(count);
    for i in 0_u64..1_000_000 {
        let key = format!("nomos-shard-key-{i}").into_bytes();
        if shard_for_key(&key) == shard {
            keys.push(key);
            if keys.len() == count {
                return keys;
            }
        }
    }
    panic!(
        "failed to collect {count} keys for shard {}",
        shard.as_u16()
    );
}

fn key_on_different_shard(shard: ShardId) -> Vec<u8> {
    for i in 0_u64..100_000 {
        let key = format!("nomos-foreign-key-{i}").into_bytes();
        if shard_for_key(&key) != shard {
            return key;
        }
    }
    panic!("failed to find foreign shard key");
}

fn set_plain(key: Vec<u8>, value: Vec<u8>) -> DataCommand {
    DataCommand::Set {
        key,
        value,
        condition: SetCondition::Always,
        ttl: TtlSpec::Clear,
        return_prev: false,
    }
}

fn metric_keys(snapshot: &DataModelMetricsSnapshot) -> Vec<String> {
    let value = serde_json::to_value(snapshot).expect("serialize DataModelMetricsSnapshot");
    let obj = value.as_object().expect("metrics snapshot JSON object");
    let mut keys: Vec<String> = obj.keys().cloned().collect();
    keys.sort();
    keys
}

fn classify_v2_result(
    res: &Result<Result<DataResponse, DataError>, ShardEngineError>,
) -> &'static str {
    match res {
        Ok(Ok(DataResponse::Mutation(m))) if !m.applied => "cas-rejected",
        Ok(Ok(_)) => "applied",
        Ok(Err(DataError::WrongType)) => "wrong-type",
        Ok(Err(_)) => "error",
        Err(ShardEngineError::WrongShard { .. }) => "wrong-shard",
        Err(_) => "error",
    }
}

fn classify_unit_result(res: &Result<(), ShardEngineError>) -> &'static str {
    match res {
        Ok(()) => "applied",
        Err(ShardEngineError::WrongShard { .. }) => "wrong-shard",
        Err(_) => "error",
    }
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

async fn run_sequence(
    shard: ShardId,
    route: &str,
    op: &str,
    owned_key: &[u8],
    baseline_key: &[u8],
    foreign_key: &[u8],
) -> ScenarioFacts {
    let clock = Arc::new(SimClock::new(INIT_TS_MS));
    let engine = ShardEngine::spawn_with_clock(shard, 32, clock.clone());

    let empty_keys = metric_keys(&engine.metrics_v2().await.expect("empty metrics_v2"));
    let empty_metrics_keys = empty_keys.len() as u64;

    if route == "wrong-shard" {
        engine
            .execute_at(
                BASELINE_TS_MS,
                None,
                set_plain(baseline_key.to_vec(), b"safe".to_vec()),
            )
            .await
            .expect("baseline shard admission")
            .expect("baseline set");
    }

    let m1_before = engine.metrics().await.expect("before metrics");
    let before_mutations = m1_before.applied_mutations;
    let before_digest = format!(
        "{:016x}",
        engine.state_digest().await.expect("before digest")
    );

    let target_key = if route == "owned" {
        owned_key.to_vec()
    } else {
        foreign_key.to_vec()
    };

    let (status, secondary_status, wrong_shard_rejected, expected_bytes) = match op {
        "put-get-legacy" => {
            let val = b"legacy-val".to_vec();
            let put_res = engine.put(target_key.clone(), val.clone()).await;
            let status = classify_unit_result(&put_res);
            let get_res = engine.get(&target_key).await;
            let secondary_status = match &get_res {
                Ok(Some(got)) if got == &val => "found",
                Ok(Some(_)) => "wrong-val",
                Ok(None) => "missing",
                Err(ShardEngineError::WrongShard { .. }) => "wrong-shard",
                Err(_) => "error",
            };
            let wrong_shard = matches!(put_res, Err(ShardEngineError::WrongShard { .. }))
                && matches!(get_res, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                (owned_key.len() + val.len()) as u64
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, secondary_status, wrong_shard, exp)
        }
        "cas-if-absent" => {
            let val = b"cas-v1".to_vec();
            let res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::Set {
                        key: target_key,
                        value: val.clone(),
                        condition: SetCondition::IfAbsent,
                        ttl: TtlSpec::Clear,
                        return_prev: false,
                    },
                )
                .await;
            let status = match &res {
                Ok(Ok(DataResponse::Mutation(m))) if m.applied && m.version == 1 => "applied",
                _ => classify_v2_result(&res),
            };
            let wrong_shard = matches!(res, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                (owned_key.len() + val.len()) as u64
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, "none", wrong_shard, exp)
        }
        "incr" => {
            let res = engine
                .execute_at(clock.now_ms(), None, DataCommand::Incr { key: target_key })
                .await;
            let status = match &res {
                Ok(Ok(DataResponse::Int(1))) => "applied",
                _ => classify_v2_result(&res),
            };
            let wrong_shard = matches!(res, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                (owned_key.len() + 8) as u64
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, "none", wrong_shard, exp)
        }
        "hset-hdel-empty" => {
            let hset_res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::HSet {
                        key: target_key.clone(),
                        entries: vec![
                            (b"f1".to_vec(), b"v1".to_vec()),
                            (b"f2".to_vec(), b"v2".to_vec()),
                        ],
                    },
                )
                .await;
            let status = match &hset_res {
                Ok(Ok(DataResponse::Uint(2))) => "applied",
                _ => classify_v2_result(&hset_res),
            };
            clock.advance_ms(50);
            let hdel_res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::HDel {
                        key: target_key.clone(),
                        fields: vec![b"f1".to_vec(), b"f2".to_vec()],
                    },
                )
                .await;
            let exists_res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::Exists { key: target_key },
                )
                .await;
            let secondary_status = match (&hdel_res, &exists_res) {
                (Ok(Ok(DataResponse::Uint(2))), Ok(Ok(DataResponse::Bool(false)))) => "emptied",
                (
                    Err(ShardEngineError::WrongShard { .. }),
                    Err(ShardEngineError::WrongShard { .. }),
                ) => "wrong-shard",
                (Ok(Ok(_)), Ok(Ok(DataResponse::Bool(true)))) => "nonempty",
                _ => "error",
            };
            let wrong_shard = matches!(hset_res, Err(ShardEngineError::WrongShard { .. }))
                && matches!(hdel_res, Err(ShardEngineError::WrongShard { .. }))
                && matches!(exists_res, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                0
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, secondary_status, wrong_shard, exp)
        }
        "ttl-expire-simclock" => {
            let val = b"ephemeral".to_vec();
            let set_res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::Set {
                        key: target_key.clone(),
                        value: val.clone(),
                        condition: SetCondition::Always,
                        ttl: TtlSpec::RelativeMs(500),
                        return_prev: false,
                    },
                )
                .await;
            let status = match &set_res {
                Ok(Ok(DataResponse::Mutation(m))) if m.applied => "applied",
                _ => classify_v2_result(&set_res),
            };
            clock.set_ms(1_499);
            let mid_get = engine
                .execute(DataCommand::Get {
                    key: target_key.clone(),
                })
                .await;
            clock.set_ms(1_500);
            let mut rng = SeededRng::new(0x5EED_0008);
            let expired_keys = if route == "owned" {
                engine
                    .collect_expired(clock.now_ms(), 8, &mut rng)
                    .await
                    .expect("collect_expired")
            } else {
                vec![target_key.clone()]
            };
            let exp_res = engine.expire_batch(clock.now_ms(), expired_keys).await;
            let exists_res = engine
                .execute_at(
                    clock.now_ms(),
                    None,
                    DataCommand::Exists { key: target_key },
                )
                .await;
            let secondary_status = match (&mid_get, &exp_res, &exists_res) {
                (
                    Ok(Ok(DataResponse::OptBytes(Some(got)))),
                    Ok(1),
                    Ok(Ok(DataResponse::Bool(false))),
                ) if got == &val => "expired",
                (
                    Err(ShardEngineError::WrongShard { .. }),
                    Err(ShardEngineError::WrongShard { .. }),
                    Err(ShardEngineError::WrongShard { .. }),
                ) => "wrong-shard",
                _ => "not-expired",
            };
            let wrong_shard = matches!(set_res, Err(ShardEngineError::WrongShard { .. }))
                && matches!(mid_get, Err(ShardEngineError::WrongShard { .. }))
                && matches!(exp_res, Err(ShardEngineError::WrongShard { .. }))
                && matches!(exists_res, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                0
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, secondary_status, wrong_shard, exp)
        }
        "dedup-retry" => {
            let tok = Some(IdempotencyToken {
                client_id: 77,
                seq_no: 1,
            });
            let cmd = DataCommand::Incr { key: target_key };
            let res1 = engine.execute_at(clock.now_ms(), tok, cmd.clone()).await;
            let status = match &res1 {
                Ok(Ok(DataResponse::Int(1))) => "applied",
                _ => classify_v2_result(&res1),
            };
            clock.advance_ms(250);
            let res2 = engine.try_execute_at(clock.now_ms(), tok, cmd).await;
            let secondary_status = match (&res1, &res2) {
                (Ok(Ok(DataResponse::Int(1))), Ok(Ok(DataResponse::Int(1)))) => "replayed",
                (
                    Err(ShardEngineError::WrongShard { .. }),
                    Err(ShardEngineError::WrongShard { .. }),
                ) => "wrong-shard",
                _ => "error",
            };
            let wrong_shard = matches!(res1, Err(ShardEngineError::WrongShard { .. }))
                && matches!(res2, Err(ShardEngineError::WrongShard { .. }));
            let exp = if route == "owned" {
                (owned_key.len() + 8) as u64
            } else {
                (baseline_key.len() + b"safe".len()) as u64
            };
            (status, secondary_status, wrong_shard, exp)
        }
        other => panic!("unexpected op {other}"),
    };

    let m1_after = engine.metrics().await.expect("after metrics");
    let m2_after = engine.metrics_v2().await.expect("after metrics_v2");
    let after_mutations = m1_after.applied_mutations;
    let after_digest = format!(
        "{:016x}",
        engine.state_digest().await.expect("after digest")
    );
    let shard_key_count = m1_after.key_count as u64;
    let v2_type_sum = m2_after.keys_bytes
        + m2_after.keys_int64
        + m2_after.keys_hash
        + m2_after.keys_list
        + m2_after.keys_set
        + m2_after.keys_zset;
    let shard_logical_bytes = m1_after.logical_bytes as u64;
    let v2_logical_bytes = m2_after.logical_bytes;
    let after_keys = metric_keys(&m2_after);
    let after_metrics_keys = after_keys.len() as u64;
    let metrics_keys_match = !empty_keys.is_empty() && empty_keys == after_keys;
    let cas_succeeded = m2_after.cas_succeeded;
    let active_expirations = m2_after.active_expirations;
    let dedup_hits = m2_after.dedup_hits;

    engine.shutdown().await.expect("shutdown shard engine");

    ScenarioFacts {
        status,
        secondary_status,
        wrong_shard_rejected,
        before_mutations,
        after_mutations,
        before_digest,
        after_digest,
        shard_key_count,
        v2_type_sum,
        shard_logical_bytes,
        v2_logical_bytes,
        expected_bytes,
        empty_metrics_keys,
        after_metrics_keys,
        metrics_keys_match,
        cas_succeeded,
        active_expirations,
        dedup_hits,
    }
}

#[tokio::test]
async fn nomos_shard_engine_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let routes = ["owned", "wrong-shard"];
    let ops = [
        "put-get-legacy",
        "cas-if-absent",
        "incr",
        "hset-hdel-empty",
        "ttl-expire-simclock",
        "dedup-retry",
    ];

    let seed = b"nomos-shard-engine-seed";
    let shard = shard_for_key(seed);
    let owned_keys = keys_for_shard(shard, 2);
    let owned_key = owned_keys[0].clone();
    let baseline_key = owned_keys[1].clone();
    let foreign_key = key_on_different_shard(shard);

    let mut rows = Vec::with_capacity(routes.len() * ops.len());

    for route in routes {
        for op in ops {
            let primary =
                run_sequence(shard, route, op, &owned_key, &baseline_key, &foreign_key).await;
            let replay =
                run_sequence(shard, route, op, &owned_key, &baseline_key, &foreign_key).await;

            rows.push(format!(
                "{{:route {} :op {} :status {} :secondary-status {} :wrong-shard-rejected {} :before-mutations {} :after-mutations {} :before-digest {} :after-digest {} :replay-digest {} :shard-key-count {} :v2-type-sum {} :shard-logical-bytes {} :v2-logical-bytes {} :expected-bytes {} :empty-metrics-keys {} :after-metrics-keys {} :metrics-keys-match {} :cas-succeeded {} :active-expirations {} :dedup-hits {}}}",
                edn_str(route),
                edn_str(op),
                edn_str(primary.status),
                edn_str(primary.secondary_status),
                primary.wrong_shard_rejected,
                primary.before_mutations,
                primary.after_mutations,
                edn_str(&primary.before_digest),
                edn_str(&primary.after_digest),
                edn_str(&replay.after_digest),
                primary.shard_key_count,
                primary.v2_type_sum,
                primary.shard_logical_bytes,
                primary.v2_logical_bytes,
                primary.expected_bytes,
                primary.empty_metrics_keys,
                primary.after_metrics_keys,
                primary.metrics_keys_match,
                primary.cas_succeeded,
                primary.active_expirations,
                primary.dedup_hits,
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("shard_engine.edn"), body).expect("write shard_engine.edn");
}
