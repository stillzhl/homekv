use std::sync::Arc;

use homekv::data_model::{
    BytesMetaView, Clock, DataCommand, DataError, DataModelLimits, DataResponse, DataValue,
    DeleteCondition, EntryRecord, ExpirySweeper, IdempotencyToken, MutationResult, ScoreBound,
    SeededRng, SetCondition, ShardData, SimClock, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::storage::{
    shard_for_key, Mutation, ShardBatch, ShardEngine, ShardEngineError, ShardId, ShardStore,
    LOGICAL_SHARD_COUNT,
};

fn b(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

fn keys_for_shard(shard: ShardId, count: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(count);
    for i in 0_u64..1_000_000 {
        let key = format!("m8-shard-key-{i}").into_bytes();
        if shard_for_key(&key) == shard {
            out.push(key);
            if out.len() == count {
                return out;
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
        let key = format!("m8-other-key-{i}").into_bytes();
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

#[tokio::test]
async fn all_six_data_types_crud_and_ordering() {
    let seed = b("m8-all-types");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 6);
    let engine = ShardEngine::spawn(shard, 32);

    // 1. Bytes
    let k_bytes = keys[0].clone();
    assert_eq!(
        engine
            .execute(set_plain(k_bytes.clone(), b("hello")))
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        engine
            .execute(DataCommand::Append {
                key: k_bytes.clone(),
                suffix: b(" world"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(11)
    );
    assert_eq!(
        engine
            .execute(DataCommand::StrLen {
                key: k_bytes.clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(11)
    );
    assert_eq!(
        engine
            .execute(DataCommand::GetWithMeta {
                key: k_bytes.clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::BytesWithMeta(Some(BytesMetaView {
            value: b("hello world"),
            version: 2,
            expires_at_ms: None,
        }))
    );
    assert_eq!(
        engine
            .execute(DataCommand::GetSet {
                key: k_bytes.clone(),
                value: b("41"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::PrevValue(Some(DataValue::Bytes(b("hello world"))))
    );
    // Strict ASCII integer promotion from Bytes -> Int64.
    assert_eq!(
        engine
            .execute(DataCommand::Incr {
                key: k_bytes.clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(42)
    );
    assert_eq!(
        engine
            .execute(DataCommand::Type { key: k_bytes })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptType(Some(ValueType::Int64))
    );

    // 2. Int64
    let k_int = keys[1].clone();
    assert_eq!(
        engine
            .execute(DataCommand::IncrBy {
                key: k_int.clone(),
                delta: 10,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(10)
    );
    assert_eq!(
        engine
            .execute(DataCommand::DecrBy {
                key: k_int.clone(),
                delta: 3,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(7)
    );
    assert_eq!(
        engine
            .execute(DataCommand::Decr { key: k_int.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(6)
    );
    assert_eq!(
        engine
            .execute(DataCommand::GetInt { key: k_int.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(6))
    );
    assert_eq!(
        engine
            .execute(DataCommand::IncrBy {
                key: k_int.clone(),
                delta: i64::MAX,
            })
            .await
            .unwrap(),
        Err(DataError::IntegerOverflow)
    );
    assert_eq!(
        engine
            .execute(DataCommand::GetInt { key: k_int })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptInt(Some(6))
    );

    // 3. Hash
    let k_hash = keys[2].clone();
    assert_eq!(
        engine
            .execute(DataCommand::HSet {
                key: k_hash.clone(),
                entries: vec![(b("z"), b("1")), (b("a"), b("10")), (b("a"), b("20"))],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(2)
    );
    assert_eq!(
        engine
            .execute(DataCommand::HIncrBy {
                key: k_hash.clone(),
                field: b("a"),
                delta: 5,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(25)
    );
    assert_eq!(
        engine
            .execute(DataCommand::HGetAll {
                key: k_hash.clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::FieldValues(vec![(b("a"), b("25")), (b("z"), b("1"))])
    );
    assert_eq!(
        engine
            .execute(DataCommand::HmGet {
                key: k_hash.clone(),
                fields: vec![b("z"), b("missing"), b("a")],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptBytesList(vec![Some(b("1")), None, Some(b("25"))])
    );
    assert_eq!(
        engine
            .execute(DataCommand::HExists {
                key: k_hash.clone(),
                field: b("a"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        engine
            .execute(DataCommand::HLen { key: k_hash })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(2)
    );

    // 4. List
    let k_list = keys[3].clone();
    assert_eq!(
        engine
            .execute(DataCommand::RPush {
                key: k_list.clone(),
                values: vec![b("b"), b("c"), b("d")],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );
    assert_eq!(
        engine
            .execute(DataCommand::LPush {
                key: k_list.clone(),
                values: vec![b("a")],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(4)
    );
    assert_eq!(
        engine
            .execute(DataCommand::LIndex {
                key: k_list.clone(),
                index: -1,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptBytes(Some(b("d")))
    );
    assert_eq!(
        engine
            .execute(DataCommand::LRange {
                key: k_list.clone(),
                start: 1,
                stop: -2,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::BytesList(vec![b("b"), b("c")])
    );
    assert_eq!(
        engine
            .execute(DataCommand::LPop {
                key: k_list.clone(),
                count: 1,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::BytesList(vec![b("a")])
    );
    assert_eq!(
        engine
            .execute(DataCommand::LLen { key: k_list })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );

    // 5. Set
    let k_set = keys[4].clone();
    assert_eq!(
        engine
            .execute(DataCommand::SAdd {
                key: k_set.clone(),
                members: vec![b("c"), b("a"), b("b"), b("a")],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );
    assert_eq!(
        engine
            .execute(DataCommand::SMembers { key: k_set.clone() })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::BytesList(vec![b("a"), b("b"), b("c")])
    );
    assert_eq!(
        engine
            .execute(DataCommand::SIsMember {
                key: k_set.clone(),
                member: b("b"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        engine
            .execute(DataCommand::SCard { key: k_set })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );

    // 6. ZSet
    let k_zset = keys[5].clone();
    assert_eq!(
        engine
            .execute(DataCommand::ZAdd {
                key: k_zset.clone(),
                options: ZAddOptions::default(),
                items: vec![
                    (TotalF64::new(-0.0).unwrap(), b("b")),
                    (TotalF64::new(0.0).unwrap(), b("a")),
                    (TotalF64::new(10.0).unwrap(), b("c")),
                ],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZAdd {
                key: k_zset.clone(),
                options: ZAddOptions {
                    gt: true,
                    ch: true,
                    ..Default::default()
                },
                items: vec![
                    (TotalF64::new(5.0).unwrap(), b("c")),
                    (TotalF64::new(12.0).unwrap(), b("b")),
                ],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(1)
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZIncrBy {
                key: k_zset.clone(),
                delta: 2.5,
                member: b("a"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Score(TotalF64::new(2.5).unwrap())
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZRank {
                key: k_zset.clone(),
                member: b("c"),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::OptUint(Some(1))
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZRange {
                key: k_zset.clone(),
                start: 0,
                stop: -1,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::ScoredMembers(vec![
            (b("a"), TotalF64::new(2.5).unwrap()),
            (b("c"), TotalF64::new(10.0).unwrap()),
            (b("b"), TotalF64::new(12.0).unwrap()),
        ])
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZRangeByScore {
                key: k_zset.clone(),
                min: ScoreBound::Exclusive(TotalF64::new(2.5).unwrap()),
                max: ScoreBound::Inclusive(TotalF64::new(12.0).unwrap()),
                offset: 0,
                count: None,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::ScoredMembers(vec![
            (b("c"), TotalF64::new(10.0).unwrap()),
            (b("b"), TotalF64::new(12.0).unwrap()),
        ])
    );
    assert_eq!(
        engine
            .execute(DataCommand::ZCard { key: k_zset })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(3)
    );

    let m2 = engine.metrics_v2().await.unwrap();
    assert_eq!(
        (
            m2.keys_bytes,
            m2.keys_int64,
            m2.keys_hash,
            m2.keys_list,
            m2.keys_set,
            m2.keys_zset
        ),
        (0, 2, 1, 1, 1, 1)
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_type_preserves_value_version_ttl_and_digest() {
    let seed = b("m8-wrong-type");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 6);
    let clock = Arc::new(SimClock::new(1_000));
    let engine = ShardEngine::spawn_with_clock(shard, 32, clock);

    engine
        .execute(DataCommand::Set {
            key: keys[0].clone(),
            value: b("not-an-int"),
            condition: SetCondition::Always,
            ttl: TtlSpec::RelativeMs(10_000),
            return_prev: false,
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::Incr {
            key: keys[1].clone(),
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::HSet {
            key: keys[2].clone(),
            entries: vec![(b("f"), b("v"))],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::LPush {
            key: keys[3].clone(),
            values: vec![b("e")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::SAdd {
            key: keys[4].clone(),
            members: vec![b("m")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::ZAdd {
            key: keys[5].clone(),
            options: ZAddOptions::default(),
            items: vec![(TotalF64::new(1.0).unwrap(), b("z"))],
        })
        .await
        .unwrap()
        .unwrap();

    let digest_before = engine.state_digest().await.unwrap();
    let mutations_before = engine.metrics().await.unwrap().applied_mutations;

    let bad_cmds = vec![
        DataCommand::Incr {
            key: keys[0].clone(),
        },
        DataCommand::HSet {
            key: keys[0].clone(),
            entries: vec![(b("a"), b("b"))],
        },
        DataCommand::Get {
            key: keys[1].clone(),
        },
        DataCommand::LPush {
            key: keys[1].clone(),
            values: vec![b("x")],
        },
        DataCommand::Append {
            key: keys[2].clone(),
            suffix: b("x"),
        },
        DataCommand::Incr {
            key: keys[3].clone(),
        },
        DataCommand::ZCard {
            key: keys[3].clone(),
        },
        DataCommand::ZRem {
            key: keys[4].clone(),
            members: vec![b("m")],
        },
        DataCommand::SMembers {
            key: keys[5].clone(),
        },
        DataCommand::HDel {
            key: keys[5].clone(),
            fields: vec![b("z")],
        },
    ];

    let expected_errors = bad_cmds.len() as u64;
    for cmd in bad_cmds {
        assert_eq!(
            engine.execute(cmd).await.unwrap(),
            Err(DataError::WrongType)
        );
    }

    assert_eq!(engine.state_digest().await.unwrap(), digest_before);
    assert_eq!(
        engine.metrics().await.unwrap().applied_mutations,
        mutations_before
    );
    assert_eq!(
        engine.metrics_v2().await.unwrap().wrong_type_errors,
        expected_errors
    );
    assert_eq!(
        engine
            .execute(DataCommand::Inspect {
                key: keys[0].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Entry(Some(EntryRecord {
            value: DataValue::Bytes(b("not-an-int")),
            version: 1,
            expires_at_ms: Some(11_000),
        }))
    );

    // Explicit replacement via Set and Del succeeds across types.
    assert_eq!(
        engine
            .execute(set_plain(keys[2].clone(), b("replaced")))
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: None,
        })
    );
    assert_eq!(
        engine
            .execute(DataCommand::Del {
                key: keys[5].clone(),
                condition: DeleteCondition::Always,
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: None,
        })
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn empty_container_auto_cleanup_frees_keys_and_logical_bytes() {
    let seed = b("m8-empty-cleanup");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 4);
    let engine = ShardEngine::spawn(shard, 32);

    engine
        .execute(DataCommand::HSet {
            key: keys[0].clone(),
            entries: vec![(b("f1"), b("v1")), (b("f2"), b("v2"))],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::RPush {
            key: keys[1].clone(),
            values: vec![b("e1"), b("e2")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::SAdd {
            key: keys[2].clone(),
            members: vec![b("m1"), b("m2")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::ZAdd {
            key: keys[3].clone(),
            options: ZAddOptions::default(),
            items: vec![
                (TotalF64::new(1.0).unwrap(), b("z1")),
                (TotalF64::new(2.0).unwrap(), b("z2")),
            ],
        })
        .await
        .unwrap()
        .unwrap();

    assert_eq!(engine.metrics().await.unwrap().key_count, 4);
    assert!(engine.metrics().await.unwrap().logical_bytes > 0);

    engine
        .execute(DataCommand::HDel {
            key: keys[0].clone(),
            fields: vec![b("f1"), b("f2")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::LPop {
            key: keys[1].clone(),
            count: 5,
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::SRem {
            key: keys[2].clone(),
            members: vec![b("m1"), b("m2")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::ZRem {
            key: keys[3].clone(),
            members: vec![b("z1"), b("z2")],
        })
        .await
        .unwrap()
        .unwrap();

    for key in &keys {
        assert_eq!(
            engine
                .execute(DataCommand::Exists { key: key.clone() })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::Bool(false)
        );
        assert_eq!(
            engine
                .execute(DataCommand::Type { key: key.clone() })
                .await
                .unwrap()
                .unwrap(),
            DataResponse::OptType(None)
        );
    }

    let m1 = engine.metrics().await.unwrap();
    let m2 = engine.metrics_v2().await.unwrap();
    assert_eq!(m1.key_count, 0);
    assert_eq!(m1.logical_bytes, 0);
    assert_eq!(m2.logical_bytes, 0);
    assert_eq!(
        (m2.keys_hash, m2.keys_list, m2.keys_set, m2.keys_zset),
        (0, 0, 0, 0)
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn data_model_limits_enforced_without_partial_mutation() {
    let seed = b("m8-limits");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 3);
    let limits = DataModelLimits {
        max_key_bytes: 20,
        max_value_bytes: 8,
        max_command_elements: 2,
        max_collection_elements: 3,
        ..DataModelLimits::default()
    };
    let engine = ShardEngine::spawn_with_config(shard, 32, limits, Arc::new(SimClock::new(100)));

    let big_key = {
        let mut candidate = None;
        for i in 0_u64..10_000 {
            let k = format!("oversized-shard-key-{i:06}").into_bytes();
            if shard_for_key(&k) == shard && k.len() > 20 {
                candidate = Some(k);
                break;
            }
        }
        candidate.expect("oversized key on shard")
    };
    assert!(matches!(
        engine.execute(set_plain(big_key, b("ok"))).await.unwrap(),
        Err(DataError::LimitExceeded(_))
    ));
    assert!(matches!(
        engine
            .execute(set_plain(keys[0].clone(), b("0123456789")))
            .await
            .unwrap(),
        Err(DataError::LimitExceeded(_))
    ));
    assert!(matches!(
        engine
            .execute(DataCommand::SAdd {
                key: keys[1].clone(),
                members: vec![b("a"), b("b"), b("c")],
            })
            .await
            .unwrap(),
        Err(DataError::LimitExceeded(_))
    ));

    // Populate 2 elements cleanly, then reject a 2-element add that would grow set to 4 > 3.
    engine
        .execute(DataCommand::SAdd {
            key: keys[2].clone(),
            members: vec![b("1"), b("2")],
        })
        .await
        .unwrap()
        .unwrap();
    let digest_before = engine.state_digest().await.unwrap();
    let mutations_before = engine.metrics().await.unwrap().applied_mutations;

    assert!(matches!(
        engine
            .execute(DataCommand::SAdd {
                key: keys[2].clone(),
                members: vec![b("3"), b("4")],
            })
            .await
            .unwrap(),
        Err(DataError::LimitExceeded(_))
    ));

    assert_eq!(engine.state_digest().await.unwrap(), digest_before);
    assert_eq!(
        engine.metrics().await.unwrap().applied_mutations,
        mutations_before
    );
    assert_eq!(engine.metrics_v2().await.unwrap().limit_exceeded_errors, 4);
    assert_eq!(
        engine
            .execute(DataCommand::SMembers {
                key: keys[2].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::BytesList(vec![b("1"), b("2")])
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn cas_predicates_and_post_expiry_evaluation() {
    let seed = b("m8-cas");
    let shard = shard_for_key(&seed);
    let key = keys_for_shard(shard, 1).remove(0);
    let clock = Arc::new(SimClock::new(100));
    let engine = ShardEngine::spawn_with_clock(shard, 32, clock.clone());

    // IfPresent fails on absent key.
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v0"),
                condition: SetCondition::IfPresent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 0,
            prev_value: None,
        })
    );

    // IfAbsent succeeds with version=1 and 500ms TTL (expires at 600ms).
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v1"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::RelativeMs(500),
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );

    // IfValueEq mismatch fails without changing version or TTL.
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v2"),
                condition: SetCondition::IfValueEq(b("wrong")),
                ttl: TtlSpec::Clear,
                return_prev: true,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 1,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );

    // IfVersion(1) + Keep preserves expiry at 600ms and bumps version -> 2.
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v2"),
                condition: SetCondition::IfVersion(1),
                ttl: TtlSpec::Keep,
                return_prev: true,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 2,
            prev_value: Some(DataValue::Bytes(b("v1"))),
        })
    );

    // Del IfVersion(1) fails against version 2.
    assert_eq!(
        engine
            .execute(DataCommand::Del {
                key: key.clone(),
                condition: DeleteCondition::IfVersion(1),
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 2,
            prev_value: None,
        })
    );

    // Advance clock to 600ms -> key expired -> treated as absent for CAS!
    clock.set_ms(600);
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v3"),
                condition: SetCondition::IfVersion(2),
                ttl: TtlSpec::Clear,
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 0,
            prev_value: None,
        })
    );
    assert_eq!(
        engine
            .execute(DataCommand::Set {
                key: key.clone(),
                value: b("v3"),
                condition: SetCondition::IfAbsent,
                ttl: TtlSpec::Clear,
                return_prev: false,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        engine
            .execute(DataCommand::Del {
                key,
                condition: DeleteCondition::IfValueEq(b("v3")),
                return_prev: true,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 0,
            prev_value: Some(DataValue::Bytes(b("v3"))),
        })
    );

    let m2 = engine.metrics_v2().await.unwrap();
    assert_eq!(m2.cas_attempts, 8);
    assert_eq!(m2.cas_succeeded, 4);
    assert_eq!(m2.cas_rejected, 4);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn sim_clock_deterministic_ttl_and_legacy_get_expiry_purge() {
    let seed = b("m8-simclock-ttl");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 3);
    let clock = Arc::new(SimClock::new(10_000));
    let engine = ShardEngine::spawn_with_clock(shard, 32, clock.clone());

    // Persistent key + TTL key.
    engine
        .execute(set_plain(keys[0].clone(), b("persist")))
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::Set {
            key: keys[1].clone(),
            value: b("temp"),
            condition: SetCondition::Always,
            ttl: TtlSpec::RelativeMs(500),
            return_prev: false,
        })
        .await
        .unwrap()
        .unwrap();

    // Backward wall-clock skew must not regress logical_clock_ms.
    clock.set_ms(4_000);
    assert_eq!(
        engine
            .execute(DataCommand::PTtl {
                key: keys[1].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(500)
    );
    assert_eq!(engine.metrics_v2().await.unwrap().logical_clock_ms, 10_000);

    // Advance clock to 10_499 -> still visible via legacy get().
    clock.set_ms(10_499);
    assert_eq!(engine.get(&keys[1]).await.unwrap(), Some(b("temp")));

    // Advance clock to 10_500 -> legacy get() purges expiry and returns None.
    clock.set_ms(10_500);
    assert_eq!(engine.get(&keys[1]).await.unwrap(), None);
    assert_eq!(engine.metrics().await.unwrap().key_count, 1);
    assert_eq!(
        engine.metrics().await.unwrap().logical_bytes,
        keys[0].len() + b("persist").len()
    );
    assert_eq!(engine.metrics_v2().await.unwrap().lazy_expirations, 1);

    // Expire / Persist / AbsoluteMs past deletion.
    assert_eq!(
        engine
            .execute(DataCommand::Expire {
                key: keys[0].clone(),
                seconds: 3,
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        engine
            .execute(DataCommand::Ttl {
                key: keys[0].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(3)
    );
    assert_eq!(
        engine
            .execute(DataCommand::Persist {
                key: keys[0].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Bool(true)
    );
    assert_eq!(
        engine
            .execute(DataCommand::Ttl {
                key: keys[0].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(-1)
    );
    engine
        .execute(DataCommand::Set {
            key: keys[2].clone(),
            value: b("dead-on-arrival"),
            condition: SetCondition::Always,
            ttl: TtlSpec::AbsoluteMs(10_500),
            return_prev: false,
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        engine
            .execute(DataCommand::Exists {
                key: keys[2].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Bool(false)
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn expire_batch_and_expiry_sweeper_race_safety() {
    let seed = b("m8-sweeper");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 6);
    let clock = Arc::new(SimClock::new(1_000));
    let engine = ShardEngine::spawn_with_clock(shard, 64, clock.clone());

    let mut reference = ShardData::new();
    for (idx, key) in keys.iter().enumerate() {
        let ttl_ms = if idx < 4 { 500 } else { 5_000 };
        let cmd = DataCommand::Set {
            key: key.clone(),
            value: format!("val-{idx}").into_bytes(),
            condition: SetCondition::Always,
            ttl: TtlSpec::RelativeMs(ttl_ms),
            return_prev: false,
        };
        engine.execute(cmd.clone()).await.unwrap().unwrap();
        reference.apply_command(1_000, None, cmd).unwrap();
    }

    clock.set_ms(1_500);
    let mut rng_a = SeededRng::new(0x1234_5678);
    let mut rng_b = SeededRng::new(0x1234_5678);
    let candidates = engine.collect_expired(1_500, 10, &mut rng_a).await.unwrap();
    let direct_candidates = ExpirySweeper::collect_expired(&reference, 1_500, 10, &mut rng_b);
    assert_eq!(candidates, direct_candidates);
    assert_eq!(rng_a, rng_b);
    assert_eq!(candidates.len(), 4);

    // Refresh one candidate via Set before the sweep batch commits (simulates concurrent refresh).
    engine
        .execute_at(
            1_500,
            None,
            DataCommand::Set {
                key: keys[0].clone(),
                value: b("val-0"),
                condition: SetCondition::Always,
                ttl: TtlSpec::RelativeMs(10_000),
                return_prev: false,
            },
        )
        .await
        .unwrap()
        .unwrap();

    let removed = engine.expire_batch(1_500, candidates).await.unwrap();
    assert_eq!(removed, 3);
    assert_eq!(engine.metrics_v2().await.unwrap().active_expirations, 3);
    assert_eq!(engine.get(&keys[0]).await.unwrap(), Some(b("val-0")));
    assert_eq!(engine.metrics().await.unwrap().key_count, 3);

    // Foreign key in expire_batch rejects before mutating any state.
    let foreign = key_on_different_shard(shard);
    assert!(matches!(
        engine
            .expire_batch(10_000, vec![keys[4].clone(), foreign])
            .await,
        Err(ShardEngineError::WrongShard { .. })
    ));
    assert_eq!(engine.get(&keys[4]).await.unwrap(), Some(b("val-4")));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn idempotency_token_dedup_replay_conflict_and_window_expiry() {
    let seed = b("m8-dedup");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 2);
    let limits = DataModelLimits {
        max_dedup_entries: 2,
        max_dedup_response_bytes: 4096,
        max_dedup_clients: 8,
        ..DataModelLimits::default()
    };
    let engine = ShardEngine::spawn_with_config(shard, 32, limits, Arc::new(SimClock::new(100)));

    let tok1 = IdempotencyToken {
        client_id: 42,
        seq_no: 1,
    };
    let incr = DataCommand::Incr {
        key: keys[0].clone(),
    };
    assert_eq!(
        engine
            .execute_at(100, Some(tok1), incr.clone())
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );
    let digest_after_first = engine.state_digest().await.unwrap();
    let mutations_after_first = engine.metrics().await.unwrap().applied_mutations;

    // Retry with newer timestamp hits DedupTable without incrementing counter or applied_mutations.
    assert_eq!(
        engine
            .try_execute_at(500, Some(tok1), incr.clone())
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(1)
    );
    assert_eq!(engine.state_digest().await.unwrap(), digest_after_first);
    assert_eq!(
        engine.metrics().await.unwrap().applied_mutations,
        mutations_after_first
    );
    assert_eq!(engine.metrics_v2().await.unwrap().dedup_hits, 1);

    // Reusing token with different payload fails with IdempotencyConflict.
    assert_eq!(
        engine
            .execute_at(
                510,
                Some(tok1),
                DataCommand::IncrBy {
                    key: keys[0].clone(),
                    delta: 9,
                },
            )
            .await
            .unwrap(),
        Err(DataError::IdempotencyConflict)
    );
    assert_eq!(engine.state_digest().await.unwrap(), digest_after_first);
    assert_eq!(engine.metrics_v2().await.unwrap().dedup_conflicts, 1);

    // Fill dedup cache beyond max_dedup_entries=2 to evict tok1 -> WindowExpired on retry.
    for seq_no in 2..=3_u64 {
        engine
            .execute_at(
                510 + seq_no,
                Some(IdempotencyToken {
                    client_id: 42,
                    seq_no,
                }),
                incr.clone(),
            )
            .await
            .unwrap()
            .unwrap();
    }
    assert_eq!(
        engine.execute_at(600, Some(tok1), incr).await.unwrap(),
        Err(DataError::IdempotencyWindowExpired)
    );
    let m2 = engine.metrics_v2().await.unwrap();
    assert_eq!(m2.dedup_entries, 2);
    assert_eq!(m2.dedup_evictions, 1);
    assert_eq!(m2.dedup_window_expired, 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn wrong_shard_rejection_across_v2_and_expire_batch() {
    let seed = b("m8-wrong-shard");
    let shard = shard_for_key(&seed);
    let own_key = keys_for_shard(shard, 1).remove(0);
    let foreign_key = key_on_different_shard(shard);
    let foreign_shard = shard_for_key(&foreign_key);
    let engine = ShardEngine::spawn(shard, 16);

    engine
        .execute(set_plain(own_key.clone(), b("safe")))
        .await
        .unwrap()
        .unwrap();
    let digest_before = engine.state_digest().await.unwrap();

    for err in [
        engine
            .execute(set_plain(foreign_key.clone(), b("bad")))
            .await
            .unwrap_err(),
        engine
            .try_execute(DataCommand::Get {
                key: foreign_key.clone(),
            })
            .await
            .unwrap_err(),
        engine
            .execute_at(
                999,
                None,
                DataCommand::Incr {
                    key: foreign_key.clone(),
                },
            )
            .await
            .unwrap_err(),
        engine
            .try_execute_at(
                999,
                None,
                DataCommand::HGetAll {
                    key: foreign_key.clone(),
                },
            )
            .await
            .unwrap_err(),
    ] {
        assert_eq!(
            err,
            ShardEngineError::WrongShard {
                expected: shard,
                actual: foreign_shard,
            }
        );
    }

    assert_eq!(
        engine
            .expire_batch(10_000, vec![own_key, foreign_key])
            .await
            .unwrap_err(),
        ShardEngineError::WrongShard {
            expected: shard,
            actual: foreign_shard,
        }
    );
    assert_eq!(engine.state_digest().await.unwrap(), digest_before);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn try_execute_and_try_execute_at_queue_full_backpressure() {
    let seed = b("m8-backpressure");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 4);
    let engine = ShardEngine::spawn(shard, 1);
    // Ensure owner task is initialized and waiting on rx.recv().
    let _ = engine.metrics().await.unwrap();

    // Poll four try_execute futures in a single scheduler turn against queue_capacity=1:
    // the first enters the 1-slot channel, while the remaining three observe QueueFull.
    let (r0, r1, r2, r3) = tokio::join!(
        engine.try_execute(set_plain(keys[0].clone(), b("v0"))),
        engine.try_execute(set_plain(keys[1].clone(), b("v1"))),
        engine.try_execute(set_plain(keys[2].clone(), b("v2"))),
        engine.try_execute_at(123, None, set_plain(keys[3].clone(), b("v3"))),
    );

    assert!(r0.is_ok());
    assert_eq!(r1, Err(ShardEngineError::QueueFull));
    assert_eq!(r2, Err(ShardEngineError::QueueFull));
    assert_eq!(r3, Err(ShardEngineError::QueueFull));

    let metrics = engine.metrics().await.unwrap();
    assert_eq!(metrics.overload_rejections, 3);
    assert_eq!(metrics.key_count, 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn metrics_and_metrics_v2_consistency_across_legacy_and_v2_ops() {
    let seed = b("m8-metrics-consistency");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 7);
    let clock = Arc::new(SimClock::new(1_000));
    let engine = ShardEngine::spawn_with_clock(shard, 64, clock.clone());

    // Legacy put + batch + delete.
    engine.put(keys[0].clone(), b("legacy")).await.unwrap();
    engine
        .apply_batch(
            ShardBatch::new(
                shard,
                vec![
                    Mutation::Put {
                        key: keys[1].clone(),
                        value: b("temp"),
                    },
                    Mutation::Delete {
                        key: keys[1].clone(),
                    },
                ],
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // v2 operations across remaining types.
    engine
        .execute(DataCommand::IncrBy {
            key: keys[2].clone(),
            delta: 99,
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::HSet {
            key: keys[3].clone(),
            entries: vec![(b("f"), b("vv"))],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::RPush {
            key: keys[4].clone(),
            values: vec![b("e1"), b("e2")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::SAdd {
            key: keys[5].clone(),
            members: vec![b("s1")],
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .execute(DataCommand::ZAdd {
            key: keys[6].clone(),
            options: ZAddOptions::default(),
            items: vec![(TotalF64::new(3.5).unwrap(), b("zm"))],
        })
        .await
        .unwrap()
        .unwrap();

    // Read-only + WrongType must not advance applied_mutations.
    engine
        .execute(DataCommand::Get {
            key: keys[0].clone(),
        })
        .await
        .unwrap()
        .unwrap();
    let _ = engine
        .execute(DataCommand::HSet {
            key: keys[0].clone(),
            entries: vec![(b("x"), b("y"))],
        })
        .await
        .unwrap();

    let expected_bytes = (keys[0].len() + b("legacy").len())
        + (keys[2].len() + 8)
        + (keys[3].len() + b("f").len() + b("vv").len())
        + (keys[4].len() + b("e1").len() + b("e2").len())
        + (keys[5].len() + b("s1").len())
        + (keys[6].len() + b("zm").len() + 8);

    let m1 = engine.metrics().await.unwrap();
    let m2 = engine.metrics_v2().await.unwrap();
    let total_v2_keys =
        m2.keys_bytes + m2.keys_int64 + m2.keys_hash + m2.keys_list + m2.keys_set + m2.keys_zset;

    assert_eq!(m1.key_count as u64, total_v2_keys);
    assert_eq!(m1.key_count, 6);
    assert_eq!(m1.logical_bytes, expected_bytes);
    assert_eq!(m1.logical_bytes as u64, m2.logical_bytes);
    assert_eq!(m1.applied_mutations, 8);
    assert_eq!(m2.wrong_type_errors, 1);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn legacy_and_v2_interoperability_and_cross_type_get_bytes() {
    let seed = b("m8-interop");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 3);
    let engine = ShardEngine::spawn(shard, 32);

    // Write via legacy put, inspect and promote via v2.
    engine.put(keys[0].clone(), b("123")).await.unwrap();
    assert_eq!(
        engine
            .execute(DataCommand::Incr {
                key: keys[0].clone(),
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Int(124)
    );
    // Legacy get() returns None for non-Bytes Int64 without recording WrongType.
    assert_eq!(engine.get(&keys[0]).await.unwrap(), None);
    assert_eq!(engine.metrics_v2().await.unwrap().wrong_type_errors, 0);

    // Write Hash via v2, overwrite via legacy put, then delete via legacy delete.
    engine
        .execute(DataCommand::HSet {
            key: keys[1].clone(),
            entries: vec![(b("field"), b("val"))],
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(engine.get(&keys[1]).await.unwrap(), None);
    engine.put(keys[1].clone(), b("raw-bytes")).await.unwrap();
    assert_eq!(engine.get(&keys[1]).await.unwrap(), Some(b("raw-bytes")));
    assert_eq!(
        engine.metrics().await.unwrap().logical_bytes,
        (keys[0].len() + 8) + (keys[1].len() + b("raw-bytes").len())
    );
    engine.delete(keys[0].clone()).await.unwrap();
    engine.delete(keys[1].clone()).await.unwrap();
    assert_eq!(engine.metrics().await.unwrap().key_count, 0);
    assert_eq!(engine.metrics().await.unwrap().logical_bytes, 0);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn shard_store_v2_routing_and_per_shard_metrics() {
    let clock = Arc::new(SimClock::new(2_000));
    let store = ShardStore::spawn_with_clock(16, clock.clone());

    let k_a = b("store-alpha");
    let k_b = b("store-beta");
    let shard_a = shard_for_key(&k_a);
    let shard_b = shard_for_key(&k_b);
    assert_ne!(shard_a, shard_b);

    assert_eq!(
        store
            .execute(set_plain(k_a.clone(), b("one")))
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Mutation(MutationResult {
            applied: true,
            version: 1,
            prev_value: None,
        })
    );
    assert_eq!(
        store
            .try_execute(DataCommand::HSet {
                key: k_b.clone(),
                entries: vec![(b("f"), b("two"))],
            })
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(1)
    );
    assert_eq!(
        store
            .execute_at(
                2_100,
                Some(IdempotencyToken {
                    client_id: 7,
                    seq_no: 1,
                }),
                DataCommand::Append {
                    key: k_a.clone(),
                    suffix: b("-more"),
                },
            )
            .await
            .unwrap()
            .unwrap(),
        DataResponse::Uint(8)
    );

    let m_a = store.metrics_v2_on_shard(shard_a.as_u16()).await.unwrap();
    let m_b = store.metrics_v2_on_shard(shard_b.as_u16()).await.unwrap();
    assert_eq!(m_a.keys_bytes, 1);
    assert_eq!(m_b.keys_hash, 1);

    let agg = store.metrics().await.unwrap();
    assert_eq!(agg.key_count, 2);
    assert_eq!(
        agg.logical_bytes as u64,
        m_a.logical_bytes + m_b.logical_bytes
    );

    // Declared-shard helpers reject wrong shard and invalid shard IDs.
    assert!(matches!(
        store
            .execute_on_shard(shard_b.as_u16(), DataCommand::Get { key: k_a })
            .await,
        Err(ShardEngineError::WrongShard { .. })
    ));
    assert_eq!(
        store.metrics_v2_on_shard(LOGICAL_SHARD_COUNT).await,
        Err(ShardEngineError::InvalidShard(LOGICAL_SHARD_COUNT))
    );
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn concurrent_v2_workload_and_shutdown_drain() {
    let seed = b("m8-concurrent-shutdown");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 4);
    let engine = ShardEngine::spawn(shard, 64);

    let mut tasks = Vec::new();
    for key in keys.iter().take(4) {
        let engine = engine.clone();
        let key = key.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..50_u64 {
                let res = engine
                    .execute(DataCommand::IncrBy {
                        key: key.clone(),
                        delta: 2,
                    })
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(res, DataResponse::Int(((i + 1) * 2) as i64));
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    assert_eq!(engine.metrics_v2().await.unwrap().keys_int64, 4);
    assert_eq!(engine.metrics().await.unwrap().applied_mutations, 200);

    engine.shutdown().await.unwrap();
    assert_eq!(
        engine
            .execute(DataCommand::Get {
                key: keys[0].clone(),
            })
            .await,
        Err(ShardEngineError::Closed)
    );
    assert_eq!(
        engine
            .try_execute(DataCommand::Exists {
                key: keys[0].clone(),
            })
            .await,
        Err(ShardEngineError::Closed)
    );
    assert_eq!(
        engine
            .execute_at(1, None, set_plain(keys[0].clone(), b("closed")))
            .await,
        Err(ShardEngineError::Closed)
    );
    assert_eq!(
        engine
            .try_execute_at(1, None, set_plain(keys[0].clone(), b("closed")))
            .await,
        Err(ShardEngineError::Closed)
    );
    assert_eq!(
        engine.expire_batch(1, vec![keys[0].clone()]).await,
        Err(ShardEngineError::Closed)
    );
    assert_eq!(engine.metrics_v2().await, Err(ShardEngineError::Closed));
    assert_eq!(engine.state_digest().await, Err(ShardEngineError::Closed));
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn dst_same_seed_sim_clock_seeded_rng_state_digest_reproducibility() {
    async fn run_trace(seed: u64) -> (Vec<u64>, u64) {
        let shard = shard_for_key(b"m8-dst-seed");
        let keys = keys_for_shard(shard, 8);
        let clock = Arc::new(SimClock::new(1_000));
        let engine = ShardEngine::spawn_with_clock(shard, 64, clock.clone());
        let mut rng = SeededRng::new(seed);
        let mut digests = Vec::with_capacity(250);

        for step in 0..250_u64 {
            if step % 19 == 0 {
                clock.set_ms(clock.now_ms().saturating_sub(30));
            } else {
                clock.advance_ms((rng.next_u32() % 50 + 5) as u64);
            }
            let key = keys[rng.gen_range(keys.len())].clone();
            let token = if step % 3 == 0 {
                Some(IdempotencyToken {
                    client_id: (rng.gen_range(4) + 1) as u64,
                    seq_no: step + 1,
                })
            } else {
                None
            };
            let cmd = match rng.gen_range(8) {
                0 => DataCommand::Set {
                    key,
                    value: format!("val-{step}").into_bytes(),
                    condition: if step % 4 == 0 {
                        SetCondition::IfAbsent
                    } else {
                        SetCondition::Always
                    },
                    ttl: if step % 5 == 0 {
                        TtlSpec::RelativeMs(180)
                    } else {
                        TtlSpec::Clear
                    },
                    return_prev: step % 2 == 0,
                },
                1 => DataCommand::IncrBy {
                    key,
                    delta: (rng.gen_range(11) as i64) - 4,
                },
                2 => DataCommand::HSet {
                    key,
                    entries: vec![(
                        format!("f{}", rng.gen_range(4)).into_bytes(),
                        format!("v{step}").into_bytes(),
                    )],
                },
                3 => DataCommand::RPush {
                    key,
                    values: vec![format!("item-{step}").into_bytes()],
                },
                4 => DataCommand::LPop { key, count: 1 },
                5 => DataCommand::SAdd {
                    key,
                    members: vec![format!("m{}", rng.gen_range(5)).into_bytes()],
                },
                6 => DataCommand::ZAdd {
                    key,
                    options: ZAddOptions::default(),
                    items: vec![(
                        TotalF64::new((rng.gen_range(40) as f64) - 10.0).unwrap(),
                        format!("z{}", rng.gen_range(5)).into_bytes(),
                    )],
                },
                _ => DataCommand::Get { key },
            };

            let _ = if let Some(tok) = token {
                engine.execute_at(clock.now_ms(), Some(tok), cmd).await
            } else {
                engine.execute(cmd).await
            };

            if step % 12 == 0 {
                let ts = clock.now_ms();
                let expired = engine.collect_expired(ts, 4, &mut rng).await.unwrap();
                if !expired.is_empty() {
                    let _ = engine.expire_batch(ts, expired).await.unwrap();
                }
            }

            digests.push(engine.state_digest().await.unwrap());
        }

        let final_digest = *digests.last().unwrap();
        engine.shutdown().await.unwrap();
        (digests, final_digest)
    }

    let (digests_a, final_a) = run_trace(0xA11C_E5ED_0000_0008).await;
    let (digests_b, final_b) = run_trace(0xA11C_E5ED_0000_0008).await;
    assert_eq!(digests_a, digests_b);
    assert_eq!(final_a, final_b);

    let (_, final_other) = run_trace(0x9999_8888_7777_6666).await;
    assert_ne!(final_a, final_other);
}

#[tokio::test]
async fn inline_mutation_large_collection_avoids_whole_shard_amplification() {
    let seed = b("m8-inline-perf");
    let shard = shard_for_key(&seed);
    let keys = keys_for_shard(shard, 3);
    let engine = ShardEngine::spawn(shard, 128);

    // Populate a 2,000-field hash + unrelated bytes blob on the same shard.
    let initial_entries: Vec<(Vec<u8>, Vec<u8>)> = (0..2_000_u32)
        .map(|i| (format!("field-{i:04}").into_bytes(), vec![b'x'; 32]))
        .collect();
    engine
        .execute(DataCommand::HSet {
            key: keys[0].clone(),
            entries: initial_entries,
        })
        .await
        .unwrap()
        .unwrap();
    engine
        .put(keys[1].clone(), vec![b'p'; 65_536])
        .await
        .unwrap();

    let before_digest = engine.state_digest().await.unwrap();
    let before_bytes = engine.metrics().await.unwrap().logical_bytes;

    // 500 targeted single-field mutations + counter increments execute inline on OwnerState.
    for i in 0..500_u32 {
        engine
            .execute(DataCommand::HSet {
                key: keys[0].clone(),
                entries: vec![(format!("field-{i:04}").into_bytes(), vec![b'y'; 40])],
            })
            .await
            .unwrap()
            .unwrap();
        engine
            .execute(DataCommand::Incr {
                key: keys[2].clone(),
            })
            .await
            .unwrap()
            .unwrap();
    }

    let after_digest = engine.state_digest().await.unwrap();
    assert_ne!(after_digest, before_digest);
    let expected_bytes = before_bytes + 500 * (40 - 32) + (keys[2].len() + 8);
    assert_eq!(
        engine.metrics().await.unwrap().logical_bytes,
        expected_bytes
    );
    assert_eq!(engine.metrics().await.unwrap().key_count, 3);
    engine.shutdown().await.unwrap();
}
