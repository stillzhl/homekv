use std::collections::{BTreeMap, BTreeSet, VecDeque};

use homekv::cluster::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use homekv::data_model::{
    BytesMetaView, DataCommand, DataError, DataModelLimits, DataResponse, DataValue,
    DeleteCondition, EntryRecord, IdempotencyToken, MutationResult, ScoreBound, SeededRng,
    SetCondition, ShardData, SortedSet, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix, decode_prefix_versioned, decode_request, decode_request_v2, decode_response,
    decode_response_v2, encode_request, encode_request_v2, encode_response, encode_response_v2,
    CodecError, CodecLimits, CodecLimitsV2, FrameKind, Request, RequestBody, RequestPayloadV2,
    RequestV2, Response, ResponsePayloadV2, ResponseV2, Status, TopologyNodeInfo,
    TopologyShardInfo, TopologySnapshot, VersionedFramePrefix, FRAME_PREFIX_LEN, MAGIC,
    MAX_SHARD_ID, VERSION, VERSION_V1, VERSION_V2,
};
use homekv::storage::shard_for_key;

fn default_v2() -> CodecLimitsV2 {
    CodecLimitsV2::default()
}

fn small_v2() -> CodecLimitsV2 {
    CodecLimitsV2 {
        base: CodecLimits {
            max_frame: 1024,
            max_key: 16,
            max_value: 32,
            max_batch_mutations: 4,
            max_batch_payload: 64,
        },
        max_command_elements: 4,
        max_response_elements: 8,
        max_topology_nodes: 3,
        max_topology_shards: 3,
    }
}

fn make_zset(items: &[(f64, &[u8])]) -> SortedSet {
    let mut sd = ShardData::with_limits(DataModelLimits::default());
    let zitems = items
        .iter()
        .map(|(s, m)| (TotalF64::new(*s).unwrap(), m.to_vec()))
        .collect();
    sd.apply_command(
        1,
        None,
        DataCommand::ZAdd {
            key: b"z".to_vec(),
            options: ZAddOptions::default(),
            items: zitems,
        },
    )
    .unwrap();
    match sd.entries.remove(&b"z"[..]).unwrap().value {
        DataValue::ZSet(z) => z,
        other => panic!("expected ZSet, got {other:?}"),
    }
}

#[test]
fn golden_vectors_v2_data_command_and_topology_query() {
    let req = RequestV2 {
        request_id: 0x0102_0304_0506_0708,
        shard_id: 17,
        token: Some(IdempotencyToken {
            client_id: 0xaabb_ccdd_eeff_0011,
            seq_no: 42,
        }),
        payload: RequestPayloadV2::Data(DataCommand::IncrBy {
            key: vec![0x00, 0xff],
            delta: -5,
        }),
    };
    let wire = encode_request_v2(&req, default_v2()).unwrap();
    let expected = vec![
        // Prefix: MAGIC(0x484b), v=2, kind=1(Request), flags=0, payload_len=44(0x2c), reserved=0
        0x48, 0x4b, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2c, 0x00, 0x00,
        // Envelope: request_id, shard_id=17, req_flags=1(HAS_TOKEN), client_id, seq_no
        0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00, 0x11, 0x00, 0x01, 0xaa, 0xbb, 0xcc,
        0xdd, 0xee, 0xff, 0x00, 0x11, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a,
        // payload_kind=1(Data), opcode=0x13(IncrBy), key_len=2, key, delta=-5
        0x01, 0x13, 0x00, 0x00, 0x00, 0x02, 0x00, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
        0xfb,
    ];
    assert_eq!(wire, expected);
    assert_eq!(decode_request_v2(&wire, default_v2()).unwrap(), req);

    let topo_none = RequestV2 {
        request_id: 99,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
    };
    let topo_wire = encode_request_v2(&topo_none, default_v2()).unwrap();
    let expected_topo = vec![
        0x48, 0x4b, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0e, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x63, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00,
    ];
    assert_eq!(topo_wire, expected_topo);
    assert_eq!(
        decode_request_v2(&topo_wire, default_v2()).unwrap(),
        topo_none
    );
}

#[test]
fn golden_vectors_v2_responses_data_domain_error_redirect_topology() {
    let data_resp = ResponseV2 {
        request_id: 5,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::OptBytes(Some(vec![0xde, 0xad]))),
    };
    let data_wire = encode_response_v2(&data_resp, default_v2()).unwrap();
    let expected_data = vec![
        0x48, 0x4b, 0x02, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x15, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x01, 0x01, 0x01, 0x00, 0x00, 0x00,
        0x02, 0xde, 0xad,
    ];
    assert_eq!(data_wire, expected_data);
    assert_eq!(
        decode_response_v2(&data_wire, default_v2()).unwrap(),
        data_resp
    );

    let redirect_resp = ResponseV2 {
        request_id: 6,
        status: Status::StaleRouteOrNotOwner,
        payload: ResponsePayloadV2::Redirect(RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 3,
            leader_hint: Some(2),
            endpoint_hint: Some("n2".to_string()),
        }),
    };
    let redirect_wire = encode_response_v2(&redirect_resp, default_v2()).unwrap();
    let expected_redirect = vec![
        0x48, 0x4b, 0x02, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x27, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x06, 0x00, 0x03, 0x00, 0x00, 0x03, 0x00, 0x01, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x03, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01,
        0x00, 0x00, 0x00, 0x02, b'n', b'2',
    ];
    assert_eq!(redirect_wire, expected_redirect);
    assert_eq!(
        decode_response_v2(&redirect_wire, default_v2()).unwrap(),
        redirect_resp
    );

    let topo_resp = ResponseV2 {
        request_id: 7,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0x11; 16],
            placement_epoch: 9,
            nodes: vec![TopologyNodeInfo {
                node_id: 1,
                data_endpoint: "a".to_string(),
                failure_domain: "z".to_string(),
            }],
            shards: vec![TopologyShardInfo {
                shard_id: 0,
                voters: [1, 2, 3],
                desired_leader: 1,
                leader_hint: Some(1),
                epoch: 9,
            }],
        }),
    };
    let topo_wire = encode_response_v2(&topo_resp, default_v2()).unwrap();
    assert_eq!(
        decode_response_v2(&topo_wire, default_v2()).unwrap(),
        topo_resp
    );
    assert_eq!(topo_wire[2], VERSION_V2);
    assert_eq!(
        &topo_wire[FRAME_PREFIX_LEN + 8..FRAME_PREFIX_LEN + 10],
        &(Status::Ok as u16).to_be_bytes()
    );
}

#[test]
fn round_trip_all_53_data_command_variants_with_binary_data() {
    let bin_k = vec![0x00, 0xfe, 0xff, 0x01, 0x00];
    let bin_v = vec![0xff, 0x00, 0x7f, 0x80];
    let bin_f = vec![0x00, 0x42, 0xff];
    let s1 = TotalF64::new(-12.5).unwrap();
    let s2 = TotalF64::new(0.0).unwrap();
    let s3 = TotalF64::new(999.25).unwrap();

    let commands: Vec<DataCommand> = vec![
        // Bytes (10)
        DataCommand::Get { key: bin_k.clone() },
        DataCommand::GetWithMeta { key: bin_k.clone() },
        DataCommand::Inspect { key: bin_k.clone() },
        DataCommand::Set {
            key: bin_k.clone(),
            value: bin_v.clone(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        },
        DataCommand::Set {
            key: bin_k.clone(),
            value: vec![],
            condition: SetCondition::IfAbsent,
            ttl: TtlSpec::Clear,
            return_prev: true,
        },
        DataCommand::Set {
            key: bin_k.clone(),
            value: bin_v.clone(),
            condition: SetCondition::IfPresent,
            ttl: TtlSpec::RelativeMs(5_000),
            return_prev: false,
        },
        DataCommand::Set {
            key: bin_k.clone(),
            value: bin_v.clone(),
            condition: SetCondition::IfVersion(77),
            ttl: TtlSpec::AbsoluteMs(1_700_000_000_000),
            return_prev: true,
        },
        DataCommand::Set {
            key: bin_k.clone(),
            value: bin_v.clone(),
            condition: SetCondition::IfValueEq(vec![0, 0xff]),
            ttl: TtlSpec::Keep,
            return_prev: true,
        },
        DataCommand::GetSet {
            key: bin_k.clone(),
            value: bin_v.clone(),
        },
        DataCommand::Append {
            key: bin_k.clone(),
            suffix: bin_v.clone(),
        },
        DataCommand::StrLen { key: bin_k.clone() },
        DataCommand::Del {
            key: bin_k.clone(),
            condition: DeleteCondition::Always,
            return_prev: false,
        },
        DataCommand::Del {
            key: bin_k.clone(),
            condition: DeleteCondition::IfVersion(u64::MAX),
            return_prev: true,
        },
        DataCommand::Del {
            key: bin_k.clone(),
            condition: DeleteCondition::IfValueEq(bin_v.clone()),
            return_prev: true,
        },
        DataCommand::Exists { key: bin_k.clone() },
        DataCommand::Type { key: bin_k.clone() },
        // Int64 (5)
        DataCommand::GetInt { key: bin_k.clone() },
        DataCommand::Incr { key: bin_k.clone() },
        DataCommand::Decr { key: bin_k.clone() },
        DataCommand::IncrBy {
            key: bin_k.clone(),
            delta: i64::MAX,
        },
        DataCommand::DecrBy {
            key: bin_k.clone(),
            delta: i64::MIN,
        },
        // Hash (8)
        DataCommand::HSet {
            key: bin_k.clone(),
            entries: vec![(bin_f.clone(), bin_v.clone()), (vec![0], vec![])],
        },
        DataCommand::HGet {
            key: bin_k.clone(),
            field: bin_f.clone(),
        },
        DataCommand::HmGet {
            key: bin_k.clone(),
            fields: vec![bin_f.clone(), vec![1, 2]],
        },
        DataCommand::HDel {
            key: bin_k.clone(),
            fields: vec![bin_f.clone()],
        },
        DataCommand::HGetAll { key: bin_k.clone() },
        DataCommand::HLen { key: bin_k.clone() },
        DataCommand::HExists {
            key: bin_k.clone(),
            field: bin_f.clone(),
        },
        DataCommand::HIncrBy {
            key: bin_k.clone(),
            field: bin_f.clone(),
            delta: -42,
        },
        // List (7)
        DataCommand::LPush {
            key: bin_k.clone(),
            values: vec![bin_v.clone(), vec![0]],
        },
        DataCommand::RPush {
            key: bin_k.clone(),
            values: vec![vec![0xff], bin_v.clone()],
        },
        DataCommand::LPop {
            key: bin_k.clone(),
            count: 3,
        },
        DataCommand::RPop {
            key: bin_k.clone(),
            count: 0,
        },
        DataCommand::LIndex {
            key: bin_k.clone(),
            index: -1,
        },
        DataCommand::LRange {
            key: bin_k.clone(),
            start: -10,
            stop: 100,
        },
        DataCommand::LLen { key: bin_k.clone() },
        // Set (5)
        DataCommand::SAdd {
            key: bin_k.clone(),
            members: vec![bin_f.clone(), bin_v.clone()],
        },
        DataCommand::SRem {
            key: bin_k.clone(),
            members: vec![bin_v.clone()],
        },
        DataCommand::SIsMember {
            key: bin_k.clone(),
            member: bin_f.clone(),
        },
        DataCommand::SMembers { key: bin_k.clone() },
        DataCommand::SCard { key: bin_k.clone() },
        // ZSet (11)
        DataCommand::ZAdd {
            key: bin_k.clone(),
            options: ZAddOptions {
                nx: true,
                xx: false,
                gt: false,
                lt: false,
                ch: true,
            },
            items: vec![(s1, bin_f.clone()), (s2, bin_v.clone())],
        },
        DataCommand::ZIncrBy {
            key: bin_k.clone(),
            delta: -3.75,
            member: bin_f.clone(),
        },
        DataCommand::ZRem {
            key: bin_k.clone(),
            members: vec![bin_f.clone(), bin_v.clone()],
        },
        DataCommand::ZScore {
            key: bin_k.clone(),
            member: bin_f.clone(),
        },
        DataCommand::ZRank {
            key: bin_k.clone(),
            member: bin_f.clone(),
        },
        DataCommand::ZRevRank {
            key: bin_k.clone(),
            member: bin_f.clone(),
        },
        DataCommand::ZRange {
            key: bin_k.clone(),
            start: 0,
            stop: -1,
        },
        DataCommand::ZRevRange {
            key: bin_k.clone(),
            start: -5,
            stop: -1,
        },
        DataCommand::ZRangeByScore {
            key: bin_k.clone(),
            min: ScoreBound::Unbounded,
            max: ScoreBound::Inclusive(s3),
            offset: 2,
            count: Some(50),
        },
        DataCommand::ZRevRangeByScore {
            key: bin_k.clone(),
            max: ScoreBound::Exclusive(s3),
            min: ScoreBound::Inclusive(s1),
            offset: 0,
            count: None,
        },
        DataCommand::ZCard { key: bin_k.clone() },
        // TTL (7)
        DataCommand::Expire {
            key: bin_k.clone(),
            seconds: 60,
        },
        DataCommand::PExpire {
            key: bin_k.clone(),
            milliseconds: -1,
        },
        DataCommand::ExpireAt {
            key: bin_k.clone(),
            unix_seconds: 1_800_000_000,
        },
        DataCommand::PExpireAt {
            key: bin_k.clone(),
            unix_ms: 1_800_000_000_123,
        },
        DataCommand::Persist { key: bin_k.clone() },
        DataCommand::Ttl { key: bin_k.clone() },
        DataCommand::PTtl { key: bin_k },
    ];

    for (idx, cmd) in commands.into_iter().enumerate() {
        let token = if idx % 2 == 0 {
            Some(IdempotencyToken {
                client_id: 100 + idx as u64,
                seq_no: 1 + idx as u64,
            })
        } else {
            None
        };
        let req = RequestV2 {
            request_id: (idx as u64) + 1,
            shard_id: (idx as u16) % (MAX_SHARD_ID + 1),
            token,
            payload: RequestPayloadV2::Data(cmd),
        };
        let wire = encode_request_v2(&req, default_v2()).unwrap();
        let decoded = decode_request_v2(&wire, default_v2()).unwrap();
        assert_eq!(decoded, req, "round-trip failed for command index {idx}");
    }
}

#[test]
fn round_trip_all_17_data_response_variants_and_all_6_data_values() {
    let zset = make_zset(&[(-2.5, b"\x00m1"), (0.0, b"\xffm2"), (10.25, b"m3")]);
    let hash = BTreeMap::from([(vec![0, 1], vec![0xff, 2]), (vec![3], vec![])]);
    let list = VecDeque::from([vec![0x00, 0x01], vec![0xfe, 0xff]]);
    let set = BTreeSet::from([vec![0x00], vec![0xff, 0x10]]);

    let all_values = vec![
        DataValue::Bytes(vec![0x00, 0xff, 0x55]),
        DataValue::Int64(i64::MIN),
        DataValue::Hash(hash),
        DataValue::List(list),
        DataValue::Set(set),
        DataValue::ZSet(zset),
    ];

    let mut responses: Vec<DataResponse> = vec![
        DataResponse::OptBytes(None),
        DataResponse::OptBytes(Some(vec![0x00, 0xff])),
        DataResponse::BytesWithMeta(None),
        DataResponse::BytesWithMeta(Some(BytesMetaView {
            value: vec![0x01, 0x00, 0xff],
            version: 12,
            expires_at_ms: Some(99_999),
        })),
        DataResponse::Entry(None),
        DataResponse::Mutation(MutationResult {
            applied: false,
            version: 0,
            prev_value: None,
        }),
        DataResponse::PrevValue(None),
        DataResponse::Uint(u64::MAX),
        DataResponse::OptUint(None),
        DataResponse::OptUint(Some(77)),
        DataResponse::Int(i64::MIN),
        DataResponse::OptInt(None),
        DataResponse::OptInt(Some(-12345)),
        DataResponse::Bool(true),
        DataResponse::Bool(false),
        DataResponse::OptType(None),
        DataResponse::OptType(Some(ValueType::Bytes)),
        DataResponse::OptType(Some(ValueType::Int64)),
        DataResponse::OptType(Some(ValueType::Hash)),
        DataResponse::OptType(Some(ValueType::List)),
        DataResponse::OptType(Some(ValueType::Set)),
        DataResponse::OptType(Some(ValueType::ZSet)),
        DataResponse::OptBytesList(vec![None, Some(vec![0x00, 0xff]), Some(vec![])]),
        DataResponse::BytesList(vec![vec![0x00], vec![0xff, 0x01]]),
        DataResponse::FieldValues(vec![(vec![0x00], vec![0xff]), (vec![1], vec![])]),
        DataResponse::Score(TotalF64::new(42.5).unwrap()),
        DataResponse::OptScore(None),
        DataResponse::OptScore(Some(TotalF64::new(-0.0).unwrap())),
        DataResponse::ScoredMembers(vec![
            (vec![0x00, 0x01], TotalF64::new(-1.0).unwrap()),
            (vec![0xff], TotalF64::new(9.5).unwrap()),
        ]),
    ];

    for (i, val) in all_values.into_iter().enumerate() {
        responses.push(DataResponse::Entry(Some(EntryRecord {
            value: val.clone(),
            version: (i as u64) + 1,
            expires_at_ms: if i % 2 == 0 {
                Some(5000 + i as u64)
            } else {
                None
            },
        })));
        responses.push(DataResponse::PrevValue(Some(val.clone())));
        responses.push(DataResponse::Mutation(MutationResult {
            applied: true,
            version: (i as u64) + 2,
            prev_value: Some(val),
        }));
    }

    for (idx, dr) in responses.into_iter().enumerate() {
        let resp = ResponseV2 {
            request_id: (idx as u64) + 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(dr),
        };
        let wire = encode_response_v2(&resp, default_v2()).unwrap();
        let decoded = decode_response_v2(&wire, default_v2()).unwrap();
        assert_eq!(decoded, resp, "response round-trip failed at {idx}");
    }
}

#[test]
fn round_trip_all_7_data_error_variants() {
    let errors = vec![
        DataError::WrongType,
        DataError::IntegerOverflow,
        DataError::LimitExceeded("max_value exceeded".into()),
        DataError::InvalidArgument("ZADD NX and XX".into()),
        DataError::IdempotencyConflict,
        DataError::IdempotencyWindowExpired,
        DataError::StructuralCorruption("dual index mismatch".into()),
    ];

    for (idx, err) in errors.into_iter().enumerate() {
        let resp = ResponseV2 {
            request_id: (idx as u64) + 1,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(err),
        };
        let wire = encode_response_v2(&resp, default_v2()).unwrap();
        assert_eq!(decode_response_v2(&wire, default_v2()).unwrap(), resp);
    }
}

#[test]
fn round_trip_route_redirect_variants_and_version_check() {
    let redirects = vec![
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 1,
            leader_hint: Some(2),
            endpoint_hint: Some("10.0.0.2:7001".into()),
        },
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 0,
            leader_hint: None,
            endpoint_hint: None,
        },
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: u64::MAX,
            leader_hint: Some(99),
            endpoint_hint: None,
        },
    ];
    for (idx, r) in redirects.into_iter().enumerate() {
        let resp = ResponseV2 {
            request_id: (idx as u64) + 1,
            status: Status::StaleRouteOrNotOwner,
            payload: ResponsePayloadV2::Redirect(r),
        };
        let wire = encode_response_v2(&resp, default_v2()).unwrap();
        assert_eq!(decode_response_v2(&wire, default_v2()).unwrap(), resp);
    }

    let bad_ver = ResponseV2 {
        request_id: 1,
        status: Status::StaleRouteOrNotOwner,
        payload: ResponsePayloadV2::Redirect(RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION + 1,
            route_epoch: 1,
            leader_hint: None,
            endpoint_hint: None,
        }),
    };
    assert!(matches!(
        encode_response_v2(&bad_ver, default_v2()),
        Err(CodecError::InvalidResponseShape(_))
    ));
}

#[test]
fn round_trip_topology_snapshot_and_shard_validation() {
    let snap = TopologySnapshot {
        cluster_id: *b"homekv-cluster09",
        placement_epoch: 42,
        nodes: vec![
            TopologyNodeInfo {
                node_id: 1,
                data_endpoint: "127.0.0.1:9001".into(),
                failure_domain: "rack-a".into(),
            },
            TopologyNodeInfo {
                node_id: 2,
                data_endpoint: "127.0.0.1:9002".into(),
                failure_domain: "rack-b".into(),
            },
        ],
        shards: vec![
            TopologyShardInfo {
                shard_id: 0,
                voters: [1, 2, 3],
                desired_leader: 1,
                leader_hint: Some(2),
                epoch: 41,
            },
            TopologyShardInfo {
                shard_id: MAX_SHARD_ID,
                voters: [2, 3, 4],
                desired_leader: 2,
                leader_hint: None,
                epoch: 42,
            },
        ],
    };
    let resp = ResponseV2 {
        request_id: 12,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(snap),
    };
    let wire = encode_response_v2(&resp, default_v2()).unwrap();
    assert_eq!(decode_response_v2(&wire, default_v2()).unwrap(), resp);

    let empty_snap = ResponseV2 {
        request_id: 13,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 0,
            nodes: vec![],
            shards: vec![],
        }),
    };
    let empty_wire = encode_response_v2(&empty_snap, default_v2()).unwrap();
    assert_eq!(
        decode_response_v2(&empty_wire, default_v2()).unwrap(),
        empty_snap
    );

    let bad_shard_snap = ResponseV2 {
        request_id: 14,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![],
            shards: vec![TopologyShardInfo {
                shard_id: 1024,
                voters: [1, 2, 3],
                desired_leader: 1,
                leader_hint: None,
                epoch: 1,
            }],
        }),
    };
    assert_eq!(
        encode_response_v2(&bad_shard_snap, default_v2()),
        Err(CodecError::InvalidShardId(1024))
    );
}

#[test]
fn dual_version_prefix_dispatch_and_v1_strict_continuity() {
    let v1_req = Request {
        request_id: 1,
        shard_id: 5,
        body: RequestBody::Set {
            key: vec![1, 2],
            value: vec![3, 4],
        },
    };
    let v1_wire = encode_request(&v1_req, CodecLimits::default()).unwrap();
    assert_eq!(
        decode_prefix_versioned(&v1_wire, CodecLimits::default()).unwrap(),
        VersionedFramePrefix {
            version: VERSION_V1,
            kind: FrameKind::Request,
            payload_len: (v1_wire.len() - FRAME_PREFIX_LEN) as u32,
        }
    );
    assert_eq!(
        decode_request(&v1_wire, CodecLimits::default()).unwrap(),
        v1_req
    );

    let v2_req = RequestV2 {
        request_id: 2,
        shard_id: 5,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1, 2] }),
    };
    let v2_wire = encode_request_v2(&v2_req, default_v2()).unwrap();
    assert_eq!(
        decode_prefix_versioned(&v2_wire, CodecLimits::default()).unwrap(),
        VersionedFramePrefix {
            version: VERSION_V2,
            kind: FrameKind::Request,
            payload_len: (v2_wire.len() - FRAME_PREFIX_LEN) as u32,
        }
    );
    assert_eq!(
        decode_prefix(&v2_wire, CodecLimits::default()),
        Err(CodecError::UnsupportedVersion(VERSION_V2))
    );
    assert_eq!(
        decode_request(&v2_wire, CodecLimits::default()),
        Err(CodecError::UnsupportedVersion(VERSION_V2))
    );
    assert_eq!(
        decode_request_v2(&v1_wire, default_v2()),
        Err(CodecError::UnsupportedVersion(VERSION_V1))
    );

    // v1 response rejects DomainError(10) and v2 frames; v2 accepts DomainError(10).
    assert_eq!(VERSION, 1);
    assert_eq!(Status::try_from_v1(10), Err(CodecError::InvalidStatus(10)));
    assert_eq!(Status::try_from_v2(10), Ok(Status::DomainError));
    assert_eq!(
        encode_response(
            &Response {
                request_id: 1,
                status: Status::DomainError,
                body: vec![],
            },
            CodecLimits::default(),
        ),
        Err(CodecError::InvalidStatus(10))
    );
    let v2_resp_wire = encode_response_v2(
        &ResponseV2 {
            request_id: 1,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::WrongType),
        },
        default_v2(),
    )
    .unwrap();
    assert_eq!(
        decode_response(&v2_resp_wire, CodecLimits::default()),
        Err(CodecError::UnsupportedVersion(VERSION_V2))
    );
    let mut forged_v1_domain_err = v2_resp_wire;
    forged_v1_domain_err[2] = VERSION_V1;
    assert_eq!(
        decode_response(&forged_v1_domain_err, CodecLimits::default()),
        Err(CodecError::InvalidStatus(10))
    );

    // Other versions fail closed.
    for v in [0u8, 3, 255] {
        let mut bad = v2_wire.clone();
        bad[2] = v;
        assert_eq!(
            decode_prefix_versioned(&bad, CodecLimits::default()),
            Err(CodecError::UnsupportedVersion(v))
        );
    }
}

#[test]
fn prefix_bad_magic_reserved_flags_frame_kind_and_oversize() {
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    prefix[0..2].copy_from_slice(&MAGIC.to_be_bytes());
    prefix[2] = VERSION_V2;
    prefix[3] = FrameKind::Request as u8;
    prefix[6..10].copy_from_slice(&16u32.to_be_bytes());

    let mut bad_magic = prefix;
    bad_magic[1] = 0x00;
    assert!(matches!(
        decode_prefix_versioned(&bad_magic, CodecLimits::default()),
        Err(CodecError::BadMagic(_))
    ));

    let mut bad_kind = prefix;
    bad_kind[3] = 9;
    assert_eq!(
        decode_prefix_versioned(&bad_kind, CodecLimits::default()),
        Err(CodecError::InvalidFrameKind(9))
    );

    let mut bad_flags = prefix;
    bad_flags[5] = 1;
    assert_eq!(
        decode_prefix_versioned(&bad_flags, CodecLimits::default()),
        Err(CodecError::ReservedBits)
    );

    let mut bad_reserved = prefix;
    bad_reserved[11] = 1;
    assert_eq!(
        decode_prefix_versioned(&bad_reserved, CodecLimits::default()),
        Err(CodecError::ReservedBits)
    );

    let mut oversize = prefix;
    oversize[6..10].copy_from_slice(&1020u32.to_be_bytes());
    assert_eq!(
        decode_prefix_versioned(&oversize, small_v2().base),
        Err(CodecError::FrameTooLarge {
            actual: 1032,
            max: small_v2().base.max_frame,
        })
    );
    let mut way_too_big = prefix;
    way_too_big[6..10].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode_prefix_versioned(&way_too_big, CodecLimits::default()),
        Err(CodecError::FrameTooLarge { .. })
    ));
}

#[test]
fn request_v2_reserved_flags_and_wrong_frame_kind() {
    let req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Get { key: b"k".to_vec() }),
    };
    let mut wire = encode_request_v2(&req, default_v2()).unwrap();
    wire[FRAME_PREFIX_LEN + 10] = 0x02; // req_flags upper/reserved bit
    assert_eq!(
        decode_request_v2(&wire, default_v2()),
        Err(CodecError::ReservedBits)
    );
    wire[FRAME_PREFIX_LEN + 10] = 0;
    wire[FRAME_PREFIX_LEN + 11] = 0x04;
    assert_eq!(
        decode_request_v2(&wire, default_v2()),
        Err(CodecError::ReservedBits)
    );

    assert!(matches!(
        decode_response_v2(&wire, default_v2()),
        Err(CodecError::WrongFrameKind {
            expected: FrameKind::Response,
            actual: FrameKind::Request,
        })
    ));

    let resp = ResponseV2 {
        request_id: 1,
        status: Status::Overloaded,
        payload: ResponsePayloadV2::Empty,
    };
    let resp_wire = encode_response_v2(&resp, default_v2()).unwrap();
    assert!(matches!(
        decode_request_v2(&resp_wire, default_v2()),
        Err(CodecError::WrongFrameKind {
            expected: FrameKind::Request,
            actual: FrameKind::Response,
        })
    ));
}

#[test]
fn response_v2_invalid_flags_invalid_status_and_payload_kind() {
    let resp = ResponseV2 {
        request_id: 1,
        status: Status::Overloaded,
        payload: ResponsePayloadV2::Empty,
    };
    let wire = encode_response_v2(&resp, default_v2()).unwrap();

    let mut bad_flags = wire.clone();
    bad_flags[FRAME_PREFIX_LEN + 10] = 0x01;
    assert_eq!(
        decode_response_v2(&bad_flags, default_v2()),
        Err(CodecError::InvalidResponseFlags(0x0100))
    );

    let mut bad_status = wire.clone();
    bad_status[FRAME_PREFIX_LEN + 8..FRAME_PREFIX_LEN + 10].copy_from_slice(&11u16.to_be_bytes());
    assert_eq!(
        decode_response_v2(&bad_status, default_v2()),
        Err(CodecError::InvalidStatus(11))
    );

    let mut bad_pair = wire.clone();
    bad_pair[FRAME_PREFIX_LEN + 12] = 5;
    assert_eq!(
        decode_response_v2(&bad_pair, default_v2()),
        Err(CodecError::InvalidResponseShape(
            "response payload_kind is incompatible with status"
        ))
    );

    let mut bad_kind = wire;
    bad_kind[FRAME_PREFIX_LEN + 12] = 6;
    assert_eq!(
        decode_response_v2(&bad_kind, default_v2()),
        Err(CodecError::InvalidPayloadKind(6))
    );
}

#[test]
fn status_payload_pairing_exhaustive_matrix() {
    let payloads = vec![
        ResponsePayloadV2::Empty,
        ResponsePayloadV2::Data(DataResponse::Bool(true)),
        ResponsePayloadV2::DomainError(DataError::WrongType),
        ResponsePayloadV2::Redirect(RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 1,
            leader_hint: None,
            endpoint_hint: None,
        }),
        ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![],
            shards: vec![],
        }),
    ];
    let statuses = [
        Status::Ok,
        Status::NotFound,
        Status::WrongShard,
        Status::StaleRouteOrNotOwner,
        Status::Overloaded,
        Status::ClosedOrUnavailable,
        Status::MalformedRequest,
        Status::UnsupportedVersion,
        Status::InternalError,
        Status::DuplicateInflightRequestId,
        Status::DomainError,
    ];

    for status in statuses {
        for payload in &payloads {
            let expected_ok = matches!(
                (status, payload),
                (
                    Status::Ok,
                    ResponsePayloadV2::Data(_) | ResponsePayloadV2::Topology(_)
                ) | (
                    Status::NotFound,
                    ResponsePayloadV2::Empty | ResponsePayloadV2::Data(_)
                ) | (
                    Status::StaleRouteOrNotOwner,
                    ResponsePayloadV2::Redirect(_) | ResponsePayloadV2::Empty
                ) | (Status::DomainError, ResponsePayloadV2::DomainError(_))
                    | (
                        Status::WrongShard
                            | Status::Overloaded
                            | Status::ClosedOrUnavailable
                            | Status::MalformedRequest
                            | Status::UnsupportedVersion
                            | Status::InternalError
                            | Status::DuplicateInflightRequestId,
                        ResponsePayloadV2::Empty
                    )
            );
            let resp = ResponseV2 {
                request_id: 1,
                status,
                payload: payload.clone(),
            };
            let encoded = encode_response_v2(&resp, default_v2());
            if expected_ok {
                let wire = encoded.expect("valid status/payload pair must encode");
                assert_eq!(decode_response_v2(&wire, default_v2()).unwrap(), resp);
            } else {
                assert!(
                    matches!(encoded, Err(CodecError::InvalidResponseShape(_))),
                    "expected mismatch error for ({status:?}, {payload:?})"
                );
            }
        }
    }

    // Also verify wire-level mismatch rejection when status byte is mutated on an existing frame.
    let ok_data = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::Bool(true)),
    };
    let mut wire = encode_response_v2(&ok_data, default_v2()).unwrap();
    wire[FRAME_PREFIX_LEN + 8..FRAME_PREFIX_LEN + 10]
        .copy_from_slice(&(Status::Overloaded as u16).to_be_bytes());
    assert!(matches!(
        decode_response_v2(&wire, default_v2()),
        Err(CodecError::InvalidResponseShape(_))
    ));
}

#[test]
fn topology_query_rejects_nonzero_shard_and_token_on_encode_and_decode() {
    let bad_shard = RequestV2 {
        request_id: 1,
        shard_id: 10,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
    };
    assert!(matches!(
        encode_request_v2(&bad_shard, default_v2()),
        Err(CodecError::InvalidRequestShape(_))
    ));

    let with_token = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: Some(IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        }),
        payload: RequestPayloadV2::TopologyQuery { min_epoch: Some(5) },
    };
    assert!(matches!(
        encode_request_v2(&with_token, default_v2()),
        Err(CodecError::InvalidRequestShape(_))
    ));

    // Forge a valid tokenized DataCommand frame and change its payload_kind from 1 to 2 (TopologyQuery).
    let tokenized_get = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: Some(IdempotencyToken {
            client_id: 7,
            seq_no: 1,
        }),
        payload: RequestPayloadV2::Data(DataCommand::Get { key: b"a".to_vec() }),
    };
    let mut wire = encode_request_v2(&tokenized_get, default_v2()).unwrap();
    wire[FRAME_PREFIX_LEN + 8 + 2 + 2 + 16] = 2;
    assert!(matches!(
        decode_request_v2(&wire, default_v2()),
        Err(CodecError::InvalidRequestShape(_))
    ));
}

#[test]
fn total_f64_and_zincrby_finite_and_neg_zero_canonicalization() {
    // ScoreBound -0.0 on the wire canonicalizes to +0.0, and NaN/±inf are rejected.
    let zrange = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZRangeByScore {
            key: b"z".to_vec(),
            min: ScoreBound::Inclusive(TotalF64::new(1.0).unwrap()),
            max: ScoreBound::Exclusive(TotalF64::new(10.0).unwrap()),
            offset: 0,
            count: None,
        }),
    };
    let mut wire = encode_request_v2(&zrange, default_v2()).unwrap();
    // min ScoreBound: prefix(12) + req_id(8) + shard(2) + flags(2) + kind(1) + op(1) + key_len(4) + key(1) + tag(1) = 32
    let min_score_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1 + 1;
    wire[min_score_pos..min_score_pos + 8].copy_from_slice(&(-0.0_f64).to_be_bytes());
    let decoded = decode_request_v2(&wire, default_v2()).unwrap();
    match decoded.payload {
        RequestPayloadV2::Data(DataCommand::ZRangeByScore { min, .. }) => match min {
            ScoreBound::Inclusive(s) => {
                assert_eq!(s.get().to_bits(), 0.0_f64.to_bits());
                assert!(s.is_canonical());
            }
            other => panic!("unexpected bound: {other:?}"),
        },
        other => panic!("unexpected payload: {other:?}"),
    }

    let zincr = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZIncrBy {
            key: b"z".to_vec(),
            delta: 1.5,
            member: b"m".to_vec(),
        }),
    };
    let mut zincr_wire = encode_request_v2(&zincr, default_v2()).unwrap();
    let zincr_delta_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1;

    let scored_members = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::ScoredMembers(vec![(
            b"m".to_vec(),
            TotalF64::new(1.0).unwrap(),
        )])),
    };
    let mut sm_wire = encode_response_v2(&scored_members, default_v2()).unwrap();
    let sm_score_pos = sm_wire.len() - 8;

    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        wire[min_score_pos..min_score_pos + 8].copy_from_slice(&bad.to_be_bytes());
        assert_eq!(
            decode_request_v2(&wire, default_v2()),
            Err(CodecError::NonFiniteScore)
        );

        let bad_zincr = RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZIncrBy {
                key: b"z".to_vec(),
                delta: bad,
                member: b"m".to_vec(),
            }),
        };
        assert_eq!(
            encode_request_v2(&bad_zincr, default_v2()),
            Err(CodecError::NonFiniteScore)
        );

        zincr_wire[zincr_delta_pos..zincr_delta_pos + 8].copy_from_slice(&bad.to_be_bytes());
        assert_eq!(
            decode_request_v2(&zincr_wire, default_v2()),
            Err(CodecError::NonFiniteScore)
        );

        sm_wire[sm_score_pos..].copy_from_slice(&bad.to_be_bytes());
        assert_eq!(
            decode_response_v2(&sm_wire, default_v2()),
            Err(CodecError::NonFiniteScore)
        );
    }

    // Mutate DataResponse::OptScore wire bytes to -0.0 and +inf.
    let resp = ResponseV2 {
        request_id: 2,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::OptScore(Some(TotalF64::new(1.0).unwrap()))),
    };
    let mut rwire = encode_response_v2(&resp, default_v2()).unwrap();
    let score_pos = rwire.len() - 8;
    rwire[score_pos..].copy_from_slice(&(-0.0_f64).to_be_bytes());
    let decoded = decode_response_v2(&rwire, default_v2()).unwrap();
    assert_eq!(
        decoded.payload,
        ResponsePayloadV2::Data(DataResponse::OptScore(Some(TotalF64::new(0.0).unwrap())))
    );
    rwire[score_pos..].copy_from_slice(&f64::INFINITY.to_be_bytes());
    assert_eq!(
        decode_response_v2(&rwire, default_v2()),
        Err(CodecError::NonFiniteScore)
    );
}

#[test]
fn zadd_options_all_valid_bits_and_reserved_bits_rejected() {
    let all_valid = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZAdd {
            key: b"k".to_vec(),
            options: ZAddOptions {
                nx: true,
                xx: true,
                gt: true,
                lt: true,
                ch: true,
            },
            items: vec![(TotalF64::new(1.0).unwrap(), b"m".to_vec())],
        }),
    };
    let mut wire = encode_request_v2(&all_valid, default_v2()).unwrap();
    assert_eq!(decode_request_v2(&wire, default_v2()).unwrap(), all_valid);

    let opts_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1;
    assert_eq!(wire[opts_pos], 0x1f);
    for bit in [0x20u8, 0x40, 0x80, 0xff] {
        wire[opts_pos] = bit;
        assert_eq!(
            decode_request_v2(&wire, default_v2()),
            Err(CodecError::InvalidOperationFlags(bit))
        );
    }
}

#[test]
fn limits_enforcement_keys_values_elements_and_topology() {
    let lim = small_v2();
    assert_eq!(
        CodecLimitsV2::from(CodecLimits::default()),
        CodecLimitsV2::default()
    );

    // KeyTooLarge
    let big_key = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1; 17] }),
    };
    assert!(matches!(
        encode_request_v2(&big_key, lim),
        Err(CodecError::KeyTooLarge {
            actual: 17,
            max: 16
        })
    ));

    // ValueTooLarge on value / field / member / error message / topology endpoint
    let big_val = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Append {
            key: vec![1],
            suffix: vec![2; 33],
        }),
    };
    assert!(matches!(
        encode_request_v2(&big_val, lim),
        Err(CodecError::ValueTooLarge {
            actual: 33,
            max: 32
        })
    ));

    let big_msg = ResponseV2 {
        request_id: 1,
        status: Status::DomainError,
        payload: ResponsePayloadV2::DomainError(DataError::InvalidArgument("x".repeat(33))),
    };
    assert!(matches!(
        encode_response_v2(&big_msg, lim),
        Err(CodecError::ValueTooLarge {
            actual: 33,
            max: 32
        })
    ));

    // ElementCountTooLarge for command, response, nodes, shards
    let too_many_cmd = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::LPush {
            key: vec![1],
            values: vec![vec![1]; 5],
        }),
    };
    assert_eq!(
        encode_request_v2(&too_many_cmd, lim),
        Err(CodecError::ElementCountTooLarge { actual: 5, max: 4 })
    );

    let too_many_resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::BytesList(vec![vec![1]; 9])),
    };
    assert_eq!(
        encode_response_v2(&too_many_resp, lim),
        Err(CodecError::ElementCountTooLarge { actual: 9, max: 8 })
    );

    let too_many_nodes = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![
                TopologyNodeInfo {
                    node_id: 1,
                    data_endpoint: "a".into(),
                    failure_domain: "z".into(),
                };
                4
            ],
            shards: vec![],
        }),
    };
    assert_eq!(
        encode_response_v2(&too_many_nodes, lim),
        Err(CodecError::ElementCountTooLarge { actual: 4, max: 3 })
    );

    let too_many_shards = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![],
            shards: vec![
                TopologyShardInfo {
                    shard_id: 0,
                    voters: [1, 2, 3],
                    desired_leader: 1,
                    leader_hint: None,
                    epoch: 1,
                };
                4
            ],
        }),
    };
    assert_eq!(
        encode_response_v2(&too_many_shards, lim),
        Err(CodecError::ElementCountTooLarge { actual: 4, max: 3 })
    );
}

#[test]
fn preallocation_safety_bogus_u32_max_counts_fail_fast() {
    // 1. Forged huge count (> max_*_elements) must fail immediately with ElementCountTooLarge.
    let hset = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::HSet {
            key: b"k".to_vec(),
            entries: vec![(b"f".to_vec(), b"v".to_vec())],
        }),
    };
    let mut hset_wire = encode_request_v2(&hset, default_v2()).unwrap();
    let count_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1;
    hset_wire[count_pos..count_pos + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode_request_v2(&hset_wire, default_v2()),
        Err(CodecError::ElementCountTooLarge { .. })
    ));

    // 2. Count <= max_command_elements (e.g. 9999) in a tiny 35-byte frame must cap preallocation and return Truncated.
    hset_wire[count_pos..count_pos + 4].copy_from_slice(&9999u32.to_be_bytes());
    // Truncate after the first empty/short entry check by removing entries bytes
    let truncated_hset = hset_wire[..count_pos + 4].to_vec();
    // Fix payload_len to match truncated buffer so prefix check passes and decoder hits count=9999!
    let mut fixed = truncated_hset;
    let plen = (fixed.len() - FRAME_PREFIX_LEN) as u32;
    fixed[6..10].copy_from_slice(&plen.to_be_bytes());
    assert_eq!(
        decode_request_v2(&fixed, default_v2()),
        Err(CodecError::Truncated)
    );

    // 3. Forged u32::MAX on response vectors (BytesList, OptBytesList, FieldValues, ScoredMembers, Topology).
    let blist = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::BytesList(vec![b"x".to_vec()])),
    };
    let mut blist_wire = encode_response_v2(&blist, default_v2()).unwrap();
    let rcount_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1;
    blist_wire[rcount_pos..rcount_pos + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode_response_v2(&blist_wire, default_v2()),
        Err(CodecError::ElementCountTooLarge { .. })
    ));

    // Topology nodes & shards u32::MAX fail fast.
    let topo = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![],
            shards: vec![],
        }),
    };
    let mut topo_wire = encode_response_v2(&topo, default_v2()).unwrap();
    let node_count_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 16 + 8;
    topo_wire[node_count_pos..node_count_pos + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode_response_v2(&topo_wire, default_v2()),
        Err(CodecError::ElementCountTooLarge { .. })
    ));

    topo_wire[node_count_pos..node_count_pos + 4].copy_from_slice(&0u32.to_be_bytes());
    topo_wire[node_count_pos + 4..node_count_pos + 8].copy_from_slice(&u32::MAX.to_be_bytes());
    assert!(matches!(
        decode_response_v2(&topo_wire, default_v2()),
        Err(CodecError::ElementCountTooLarge { .. })
    ));
}

#[test]
fn datavalue_non_empty_and_duplicate_invariants() {
    for empty_val in [
        DataValue::Hash(BTreeMap::new()),
        DataValue::List(VecDeque::new()),
        DataValue::Set(BTreeSet::new()),
    ] {
        let resp = ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(empty_val))),
        };
        assert!(matches!(
            encode_response_v2(&resp, default_v2()),
            Err(CodecError::InvalidCollectionInvariant(_))
        ));
    }

    // Mutate valid non-empty Hash/List/Set counts on wire to 0 -> must reject.
    let hash_resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::Hash(
            BTreeMap::from([
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
            ]),
        )))),
    };
    let mut hwire = encode_response_v2(&hash_resp, default_v2()).unwrap();
    let count_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 1 + 1;
    // Duplicate field 'b' -> 'a' in Hash
    let second_field_pos = count_pos + 4 + 4 + 1 + 4 + 1 + 4;
    assert_eq!(hwire[second_field_pos], b'b');
    hwire[second_field_pos] = b'a';
    assert!(matches!(
        decode_response_v2(&hwire, default_v2()),
        Err(CodecError::InvalidCollectionInvariant(_))
    ));

    // Set duplicate member on wire
    let set_resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::Set(
            BTreeSet::from([b"x".to_vec(), b"y".to_vec()]),
        )))),
    };
    let mut swire = encode_response_v2(&set_resp, default_v2()).unwrap();
    let last_byte = swire.len() - 1;
    assert_eq!(swire[last_byte], b'y');
    swire[last_byte] = b'x';
    assert!(matches!(
        decode_response_v2(&swire, default_v2()),
        Err(CodecError::InvalidCollectionInvariant(_))
    ));

    // Empty ZSet count=0 on wire
    let zset_resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::ZSet(
            make_zset(&[(1.0, b"m")]),
        )))),
    };
    let mut zwire = encode_response_v2(&zset_resp, default_v2()).unwrap();
    zwire[count_pos..count_pos + 4].copy_from_slice(&0u32.to_be_bytes());
    let ztruncated = zwire[..count_pos + 4].to_vec();
    let mut zfixed = ztruncated;
    let plen = (zfixed.len() - FRAME_PREFIX_LEN) as u32;
    zfixed[6..10].copy_from_slice(&plen.to_be_bytes());
    assert_eq!(
        decode_response_v2(&zfixed, default_v2()),
        Err(CodecError::InvalidZSetInvariant)
    );
}

#[test]
fn truncation_at_every_byte_offset_across_diverse_frames() {
    let req_cases = vec![
        RequestV2 {
            request_id: 1,
            shard_id: 7,
            token: Some(IdempotencyToken {
                client_id: 11,
                seq_no: 22,
            }),
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: b"k1".to_vec(),
                value: b"v1".to_vec(),
                condition: SetCondition::IfValueEq(b"old".to_vec()),
                ttl: TtlSpec::RelativeMs(500),
                return_prev: true,
            }),
        },
        RequestV2 {
            request_id: 2,
            shard_id: 9,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: b"zk".to_vec(),
                options: ZAddOptions {
                    nx: true,
                    ch: true,
                    ..ZAddOptions::default()
                },
                items: vec![
                    (TotalF64::new(1.5).unwrap(), b"m1".to_vec()),
                    (TotalF64::new(2.5).unwrap(), b"m2".to_vec()),
                ],
            }),
        },
        RequestV2 {
            request_id: 3,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery {
                min_epoch: Some(99),
            },
        },
    ];

    for req in req_cases {
        let wire = encode_request_v2(&req, default_v2()).unwrap();
        for cut in 0..wire.len() {
            assert!(
                decode_request_v2(&wire[..cut], default_v2()).is_err(),
                "expected error at request cut {cut}/{}",
                wire.len()
            );
        }
    }

    let resp_cases = vec![
        ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::Entry(Some(EntryRecord {
                value: DataValue::ZSet(make_zset(&[(1.0, b"a"), (2.0, b"b")])),
                version: 5,
                expires_at_ms: Some(10_000),
            }))),
        },
        ResponseV2 {
            request_id: 2,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::LimitExceeded("too big".into())),
        },
        ResponseV2 {
            request_id: 3,
            status: Status::StaleRouteOrNotOwner,
            payload: ResponsePayloadV2::Redirect(RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 7,
                leader_hint: Some(2),
                endpoint_hint: Some("127.0.0.1:7002".into()),
            }),
        },
        ResponseV2 {
            request_id: 4,
            status: Status::Ok,
            payload: ResponsePayloadV2::Topology(TopologySnapshot {
                cluster_id: [3; 16],
                placement_epoch: 8,
                nodes: vec![TopologyNodeInfo {
                    node_id: 1,
                    data_endpoint: "127.0.0.1:7001".into(),
                    failure_domain: "az1".into(),
                }],
                shards: vec![TopologyShardInfo {
                    shard_id: 42,
                    voters: [1, 2, 3],
                    desired_leader: 1,
                    leader_hint: Some(2),
                    epoch: 8,
                }],
            }),
        },
    ];

    for resp in resp_cases {
        let wire = encode_response_v2(&resp, default_v2()).unwrap();
        for cut in 0..wire.len() {
            assert!(
                decode_response_v2(&wire[..cut], default_v2()).is_err(),
                "expected error at response cut {cut}/{}",
                wire.len()
            );
        }
    }
}

#[test]
fn trailing_bytes_rejected_on_all_v2_envelopes() {
    let req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
    };
    let mut rwire = encode_request_v2(&req, default_v2()).unwrap();
    rwire.push(0xaa);
    assert_eq!(
        decode_request_v2(&rwire, default_v2()),
        Err(CodecError::TrailingBytes)
    );

    let resp = ResponseV2 {
        request_id: 1,
        status: Status::Overloaded,
        payload: ResponsePayloadV2::Empty,
    };
    let mut swire = encode_response_v2(&resp, default_v2()).unwrap();
    swire.push(0xbb);
    assert_eq!(
        decode_response_v2(&swire, default_v2()),
        Err(CodecError::TrailingBytes)
    );
}

#[test]
fn malformed_utf8_rejected_in_errors_redirect_and_topology() {
    for err in [
        DataError::LimitExceeded("abc".into()),
        DataError::InvalidArgument("abc".into()),
        DataError::StructuralCorruption("abc".into()),
    ] {
        let resp = ResponseV2 {
            request_id: 1,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(err),
        };
        let mut wire = encode_response_v2(&resp, default_v2()).unwrap();
        let len = wire.len();
        wire[len - 1] = 0x80;
        assert_eq!(
            decode_response_v2(&wire, default_v2()),
            Err(CodecError::InvalidUtf8)
        );
    }

    let redir = ResponseV2 {
        request_id: 1,
        status: Status::StaleRouteOrNotOwner,
        payload: ResponsePayloadV2::Redirect(RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 1,
            leader_hint: None,
            endpoint_hint: Some("ep".into()),
        }),
    };
    let mut redir_wire = encode_response_v2(&redir, default_v2()).unwrap();
    let rlen = redir_wire.len();
    redir_wire[rlen - 1] = 0xff;
    assert_eq!(
        decode_response_v2(&redir_wire, default_v2()),
        Err(CodecError::InvalidUtf8)
    );

    let topo = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![TopologyNodeInfo {
                node_id: 1,
                data_endpoint: "ep".into(),
                failure_domain: "fd".into(),
            }],
            shards: vec![],
        }),
    };
    let mut topo_wire = encode_response_v2(&topo, default_v2()).unwrap();
    let tlen = topo_wire.len();
    topo_wire[tlen - 1 - 4] = 0xff; // failure_domain ("fd") ends right before 4B shard_count
    assert_eq!(
        decode_response_v2(&topo_wire, default_v2()),
        Err(CodecError::InvalidUtf8)
    );

    let mut topo_wire_ep = encode_response_v2(&topo, default_v2()).unwrap();
    // data_endpoint ("ep") sits before [4B len("fd") + 2B "fd" + 4B shard_count]
    topo_wire_ep[tlen - 1 - 4 - 2 - 4] = 0xff;
    assert_eq!(
        decode_response_v2(&topo_wire_ep, default_v2()),
        Err(CodecError::InvalidUtf8)
    );
}

#[test]
fn invalid_tags_rejected_across_all_sub_enums() {
    // Unknown DataCommand opcode
    let req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Get { key: b"k".to_vec() }),
    };
    let mut wire = encode_request_v2(&req, default_v2()).unwrap();
    let opcode_pos = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1;
    wire[opcode_pos] = 0xfe;
    assert_eq!(
        decode_request_v2(&wire, default_v2()),
        Err(CodecError::InvalidOperation(0xfe))
    );

    // Invalid payload_kind in RequestV2
    wire[opcode_pos - 1] = 9;
    assert_eq!(
        decode_request_v2(&wire, default_v2()),
        Err(CodecError::InvalidPayloadKind(9))
    );

    // Invalid SetCondition tag
    let set_req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Set {
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        }),
    };
    let mut swire = encode_request_v2(&set_req, default_v2()).unwrap();
    swire[opcode_pos + 1] = 99;
    assert_eq!(
        decode_request_v2(&swire, default_v2()),
        Err(CodecError::InvalidTag(99))
    );
    swire[opcode_pos + 1] = 0;
    swire[opcode_pos + 2] = 77; // invalid TtlSpec
    assert_eq!(
        decode_request_v2(&swire, default_v2()),
        Err(CodecError::InvalidTag(77))
    );
    swire[opcode_pos + 2] = 0;
    swire[opcode_pos + 3] = 2; // invalid bool
    assert_eq!(
        decode_request_v2(&swire, default_v2()),
        Err(CodecError::InvalidTag(2))
    );

    // Invalid DataResponse tag
    let resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::Bool(true)),
    };
    let mut rwire = encode_response_v2(&resp, default_v2()).unwrap();
    rwire[FRAME_PREFIX_LEN + 13] = 0xff;
    assert_eq!(
        decode_response_v2(&rwire, default_v2()),
        Err(CodecError::InvalidTag(0xff))
    );

    // Invalid DataError tag
    let derr = ResponseV2 {
        request_id: 1,
        status: Status::DomainError,
        payload: ResponsePayloadV2::DomainError(DataError::WrongType),
    };
    let mut dwire = encode_response_v2(&derr, default_v2()).unwrap();
    dwire[FRAME_PREFIX_LEN + 13] = 0x99;
    assert_eq!(
        decode_response_v2(&dwire, default_v2()),
        Err(CodecError::InvalidTag(0x99))
    );
}

#[test]
fn fuzz_like_arbitrary_and_bitflipped_byte_loop() {
    let mut rng = SeededRng::new(0x5eed_5eed_u64);
    let limits = small_v2();
    for len in 0..256usize {
        let mut buf = vec![0u8; len];
        for b in &mut buf {
            *b = (rng.next_u64() & 0xff) as u8;
        }
        let _ = decode_prefix_versioned(&buf, limits.base);
        let _ = decode_request_v2(&buf, limits);
        let _ = decode_response_v2(&buf, limits);
    }

    // Mutate bytes inside valid v2 request & response frames with deterministic PRNG.
    let valid_req = encode_request_v2(
        &RequestV2 {
            request_id: 1,
            shard_id: 2,
            token: Some(IdempotencyToken {
                client_id: 5,
                seq_no: 6,
            }),
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: b"zk".to_vec(),
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(3.5).unwrap(), b"m".to_vec())],
            }),
        },
        limits,
    )
    .unwrap();
    let valid_resp = encode_response_v2(
        &ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::Entry(Some(EntryRecord {
                value: DataValue::ZSet(make_zset(&[(1.0, b"a")])),
                version: 1,
                expires_at_ms: Some(1234),
            }))),
        },
        limits,
    )
    .unwrap();

    for _ in 0..1_000 {
        let mut r = valid_req.clone();
        let idx = rng.gen_range(r.len());
        r[idx] ^= (rng.next_u64() & 0xff) as u8;
        let _ = decode_request_v2(&r, limits);

        let mut s = valid_resp.clone();
        let idx = rng.gen_range(s.len());
        s[idx] ^= (rng.next_u64() & 0xff) as u8;
        let _ = decode_response_v2(&s, limits);
    }
}

#[test]
fn shard_for_key_determinism_with_v2_requests() {
    for i in 0..64u32 {
        let key = format!("m9-wire-key-{i}").into_bytes();
        let shard_id = shard_for_key(&key).as_u16();
        assert!(shard_id <= MAX_SHARD_ID);
        let req = RequestV2 {
            request_id: u64::from(i) + 1,
            shard_id,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key }),
        };
        let wire = encode_request_v2(&req, default_v2()).unwrap();
        let decoded = decode_request_v2(&wire, default_v2()).unwrap();
        assert_eq!(decoded.shard_id, shard_id);
        assert_eq!(decoded, req);
    }
}

#[test]
fn data_command_end_to_end_via_shard_data_and_wire_v2() {
    let mut sd = ShardData::new();
    let ops = vec![
        DataCommand::Set {
            key: b"k".to_vec(),
            value: b"10".to_vec(),
            condition: SetCondition::Always,
            ttl: TtlSpec::RelativeMs(5_000),
            return_prev: true,
        },
        DataCommand::IncrBy {
            key: b"k".to_vec(),
            delta: 5,
        },
        DataCommand::GetInt { key: b"k".to_vec() },
        // Intentional WrongType domain error over wire!
        DataCommand::LPush {
            key: b"k".to_vec(),
            values: vec![b"x".to_vec()],
        },
    ];

    for (idx, cmd) in ops.into_iter().enumerate() {
        let req = RequestV2 {
            request_id: (idx as u64) + 1,
            shard_id: shard_for_key(cmd.key()).as_u16(),
            token: Some(IdempotencyToken {
                client_id: 77,
                seq_no: (idx as u64) + 1,
            }),
            payload: RequestPayloadV2::Data(cmd),
        };
        let req_wire = encode_request_v2(&req, default_v2()).unwrap();
        let decoded_req = decode_request_v2(&req_wire, default_v2()).unwrap();
        let RequestPayloadV2::Data(exec_cmd) = decoded_req.payload else {
            unreachable!();
        };
        let resp = match sd.apply_command(1_000, decoded_req.token, exec_cmd) {
            Ok(data_resp) => ResponseV2 {
                request_id: decoded_req.request_id,
                status: Status::Ok,
                payload: ResponsePayloadV2::Data(data_resp),
            },
            Err(err) => ResponseV2 {
                request_id: decoded_req.request_id,
                status: Status::DomainError,
                payload: ResponsePayloadV2::DomainError(err),
            },
        };
        let resp_wire = encode_response_v2(&resp, default_v2()).unwrap();
        let decoded_resp = decode_response_v2(&resp_wire, default_v2()).unwrap();
        assert_eq!(decoded_resp, resp);
        if idx == 3 {
            assert_eq!(decoded_resp.status, Status::DomainError);
            assert_eq!(
                decoded_resp.payload,
                ResponsePayloadV2::DomainError(DataError::WrongType)
            );
        }
    }
}

#[test]
fn codec_limits_v2_defaults_and_frame_budget_enforcement() {
    let d = CodecLimitsV2::default();
    assert_eq!(d.base, CodecLimits::default());
    assert_eq!(d.max_command_elements, 10_000);
    assert_eq!(d.max_response_elements, 1_000_000);
    assert_eq!(d.max_topology_nodes, 1_024);
    assert_eq!(d.max_topology_shards, 1_024);

    let tight = CodecLimitsV2 {
        base: CodecLimits {
            max_frame: 30,
            max_key: 64,
            max_value: 64,
            max_batch_mutations: 4,
            max_batch_payload: 64,
        },
        ..CodecLimitsV2::default()
    };
    let req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::Set {
            key: b"k".to_vec(),
            value: vec![0xaa; 20],
            condition: SetCondition::Always,
            ttl: TtlSpec::Keep,
            return_prev: false,
        }),
    };
    assert!(matches!(
        encode_request_v2(&req, tight),
        Err(CodecError::FrameTooLarge { max: 30, .. })
    ));

    let wire = encode_request_v2(&req, default_v2()).unwrap();
    assert!(matches!(
        decode_request_v2(&wire, tight),
        Err(CodecError::FrameTooLarge { max: 30, .. })
    ));
}
