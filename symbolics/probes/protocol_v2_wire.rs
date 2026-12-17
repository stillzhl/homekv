use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;

use homekv::data_model::{
    BytesMetaView, DataCommand, DataError, DataModelLimits, DataResponse, DataValue,
    DeleteCondition, EntryRecord, IdempotencyToken, MutationResult, ScoreBound, SetCondition,
    ShardData, SortedSet, TotalF64, TtlSpec, ValueType, ZAddOptions,
};
use homekv::data_plane::{
    decode_prefix, decode_prefix_versioned, decode_request, decode_request_v2, decode_response,
    decode_response_v2, encode_request, encode_request_v2, encode_response, encode_response_v2,
    CodecError, CodecLimits, CodecLimitsV2, FrameKind, Mutation, Request, RequestBody,
    RequestPayloadV2, RequestV2, Response, ResponsePayloadV2, ResponseV2, Status, TopologyNodeInfo,
    TopologyShardInfo, TopologySnapshot, VersionedFramePrefix, FRAME_PREFIX_LEN, MAX_SHARD_ID,
    VERSION, VERSION_V1, VERSION_V2,
};
use homekv::routing::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};

struct CaseFacts {
    status: &'static str,
    wire_version: u64,
    dual_version_ok: bool,
    v1_rejected_v2: bool,
    roundtrip_exact: bool,
    token_roundtrip_exact: bool,
    topo_query_guarded: bool,
    status_payload_checked: bool,
    prealloc_rejected: bool,
    u32_max_count_rejected: bool,
    trunc_trailing_rejected: bool,
    nonfinite_rejected: bool,
    neg_zero_normalized: bool,
}

fn default_v2() -> CodecLimitsV2 {
    CodecLimitsV2::default()
}

fn small_v2() -> CodecLimitsV2 {
    CodecLimitsV2 {
        base: CodecLimits {
            max_frame: 1024,
            max_key: 16,
            max_value: 32,
            max_batch_mutations: 3,
            max_batch_payload: 32,
        },
        max_command_elements: 4,
        max_response_elements: 6,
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
    .expect("construct SortedSet");
    match sd.entries.remove(&b"z"[..]).unwrap().value {
        DataValue::ZSet(z) => z,
        other => panic!("expected ZSet, got {other:?}"),
    }
}

fn sample_v1_request() -> Request {
    Request {
        request_id: 0x0102_0304_0506_0708,
        shard_id: 7,
        body: RequestBody::Set {
            key: vec![0x00, 0xaa, 0xff],
            value: vec![0xff, 0x00, 0x55],
        },
    }
}

fn sample_v2_request() -> RequestV2 {
    RequestV2 {
        request_id: 11,
        shard_id: 3,
        token: Some(IdempotencyToken {
            client_id: 42,
            seq_no: 1,
        }),
        payload: RequestPayloadV2::Data(DataCommand::Get {
            key: vec![0x00, 0xff],
        }),
    }
}

fn check_dual_version_coexistence(v2_frame: &[u8]) -> (bool, bool) {
    let limits = CodecLimits::default();
    let v1_req = sample_v1_request();
    let Ok(v1_wire) = encode_request(&v1_req, limits) else {
        return (false, false);
    };
    let v1_pref_ok = matches!(
        decode_prefix_versioned(&v1_wire, limits),
        Ok(VersionedFramePrefix {
            version: VERSION_V1,
            kind: FrameKind::Request,
            ..
        })
    );
    let v2_pref = decode_prefix_versioned(v2_frame, limits);
    let v2_pref_ok = matches!(
        v2_pref,
        Ok(VersionedFramePrefix {
            version: VERSION_V2,
            ..
        })
    );
    let foreign_rejected = [0u8, 3, 255].into_iter().all(|v| {
        let mut bad = v2_frame.to_vec();
        bad[2] = v;
        decode_prefix_versioned(&bad, limits) == Err(CodecError::UnsupportedVersion(v))
    });
    let v2_rejects_v1 = decode_request_v2(&v1_wire, default_v2())
        == Err(CodecError::UnsupportedVersion(VERSION_V1));
    let v2_status_ok = Status::try_from_v2(10) == Ok(Status::DomainError)
        && Status::try_from(10) == Ok(Status::DomainError)
        && Status::try_from_v2(11) == Err(CodecError::InvalidStatus(11));

    let v1_prefix_rejects_v2 =
        decode_prefix(v2_frame, limits) == Err(CodecError::UnsupportedVersion(VERSION_V2));
    let v1_body_rejects_v2 = match v2_pref.map(|p| p.kind) {
        Ok(FrameKind::Request) => {
            decode_request(v2_frame, limits) == Err(CodecError::UnsupportedVersion(VERSION_V2))
        }
        Ok(FrameKind::Response) => {
            decode_response(v2_frame, limits) == Err(CodecError::UnsupportedVersion(VERSION_V2))
        }
        Err(_) => false,
    };
    let v1_rejects_domain_status = Status::try_from_v1(Status::DomainError as u16)
        == Err(CodecError::InvalidStatus(10))
        && encode_response(
            &Response {
                request_id: 1,
                status: Status::DomainError,
                body: Vec::new(),
            },
            limits,
        ) == Err(CodecError::InvalidStatus(10));

    let Ok(v2_domain_wire) = encode_response_v2(
        &ResponseV2 {
            request_id: 7,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::WrongType),
        },
        default_v2(),
    ) else {
        return (false, false);
    };
    let mut forged_v1_domain = v2_domain_wire;
    forged_v1_domain[2] = VERSION_V1;
    let forged_v1_rejected =
        decode_response(&forged_v1_domain, limits) == Err(CodecError::InvalidStatus(10));

    let dual_version_ok = VERSION == 1
        && v1_pref_ok
        && v2_pref_ok
        && foreign_rejected
        && v2_rejects_v1
        && v2_status_ok;
    let v1_rejected_v2 = v1_prefix_rejects_v2
        && v1_body_rejects_v2
        && v1_rejects_domain_status
        && forged_v1_rejected;
    (dual_version_ok, v1_rejected_v2)
}

fn check_rich_data_and_token_v2() -> (bool, bool, Vec<u8>) {
    let limits = default_v2();
    let bin_k = vec![0x00, 0xfe, 0xff, 0x01, 0x00];
    let bin_v = vec![0xff, 0x00, 0x7f, 0x80];
    let bin_f = vec![0x00, 0x42, 0xff];

    let reqs = vec![
        RequestV2 {
            request_id: 101,
            shard_id: 17,
            token: Some(IdempotencyToken {
                client_id: 0xaabb_ccdd_eeff_0011,
                seq_no: 1,
            }),
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: bin_k.clone(),
                value: bin_v.clone(),
                condition: SetCondition::IfVersion(7),
                ttl: TtlSpec::RelativeMs(5_000),
                return_prev: true,
            }),
        },
        RequestV2 {
            request_id: 102,
            shard_id: 1023,
            token: Some(IdempotencyToken {
                client_id: 0xaabb_ccdd_eeff_0011,
                seq_no: 2,
            }),
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: bin_k.clone(),
                options: ZAddOptions {
                    nx: true,
                    xx: false,
                    gt: false,
                    lt: false,
                    ch: true,
                },
                items: vec![
                    (TotalF64::new(-2.5).unwrap(), bin_f.clone()),
                    (TotalF64::new(0.0).unwrap(), bin_v.clone()),
                ],
            }),
        },
        RequestV2 {
            request_id: 103,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::HSet {
                key: bin_k.clone(),
                entries: vec![(bin_f.clone(), bin_v.clone()), (vec![0x00], vec![])],
            }),
        },
        RequestV2 {
            request_id: 104,
            shard_id: 512,
            token: Some(IdempotencyToken {
                client_id: 99,
                seq_no: 3,
            }),
            payload: RequestPayloadV2::Data(DataCommand::LPop {
                key: bin_k.clone(),
                count: 3,
            }),
        },
        RequestV2 {
            request_id: 105,
            shard_id: 8,
            token: Some(IdempotencyToken {
                client_id: 99,
                seq_no: 4,
            }),
            payload: RequestPayloadV2::Data(DataCommand::Del {
                key: bin_k,
                condition: DeleteCondition::IfValueEq(bin_v.clone()),
                return_prev: true,
            }),
        },
    ];

    let mut sample_wire = Vec::new();
    let mut req_ok = true;
    let mut token_ok = true;
    for (idx, req) in reqs.iter().enumerate() {
        let Ok(wire) = encode_request_v2(req, limits) else {
            req_ok = false;
            continue;
        };
        if idx == 0 {
            sample_wire = wire.clone();
        }
        let has_token_flag = (u16::from_be_bytes([wire[22], wire[23]]) & 0x0001) != 0;
        if has_token_flag != req.token.is_some() {
            token_ok = false;
        }
        match decode_request_v2(&wire, limits) {
            Ok(dec) => {
                if &dec != req {
                    req_ok = false;
                }
                if dec.token != req.token {
                    token_ok = false;
                }
                if encode_request_v2(&dec, limits).ok().as_ref() != Some(&wire) {
                    req_ok = false;
                }
            }
            Err(_) => {
                req_ok = false;
                token_ok = false;
            }
        }
    }

    let zset = make_zset(&[(-2.5, &bin_f), (0.0, &bin_v)]);
    let hash = BTreeMap::from([(bin_f.clone(), bin_v.clone()), (vec![0], vec![])]);
    let list = VecDeque::from([bin_v.clone(), vec![0x00, 0xff]]);
    let set = BTreeSet::from([vec![0x00], bin_f.clone()]);

    let resps = vec![
        ResponseV2 {
            request_id: 101,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::Mutation(MutationResult {
                applied: true,
                version: 8,
                prev_value: Some(DataValue::ZSet(zset)),
            })),
        },
        ResponseV2 {
            request_id: 102,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::ScoredMembers(vec![
                (bin_f.clone(), TotalF64::new(-2.5).unwrap()),
                (bin_v.clone(), TotalF64::new(0.0).unwrap()),
            ])),
        },
        ResponseV2 {
            request_id: 103,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::FieldValues(vec![
                (bin_f, bin_v.clone()),
                (vec![0x00], vec![]),
            ])),
        },
        ResponseV2 {
            request_id: 104,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::OptBytesList(vec![
                None,
                Some(bin_v.clone()),
                Some(vec![]),
            ])),
        },
        ResponseV2 {
            request_id: 105,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::Entry(Some(EntryRecord {
                value: DataValue::Hash(hash),
                version: 3,
                expires_at_ms: Some(12_345),
            }))),
        },
        ResponseV2 {
            request_id: 106,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::List(list)))),
        },
        ResponseV2 {
            request_id: 107,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::Set(set)))),
        },
        ResponseV2 {
            request_id: 108,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::BytesWithMeta(Some(BytesMetaView {
                value: bin_v,
                version: 9,
                expires_at_ms: None,
            }))),
        },
        ResponseV2 {
            request_id: 109,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::OptType(Some(ValueType::ZSet))),
        },
    ];

    let mut resp_ok = true;
    for resp in &resps {
        let Ok(wire) = encode_response_v2(resp, limits) else {
            resp_ok = false;
            continue;
        };
        match decode_response_v2(&wire, limits) {
            Ok(dec) => {
                if &dec != resp {
                    resp_ok = false;
                }
                if encode_response_v2(&dec, limits).ok().as_ref() != Some(&wire) {
                    resp_ok = false;
                }
            }
            Err(_) => resp_ok = false,
        }
    }

    (req_ok && resp_ok, token_ok, sample_wire)
}

fn check_rich_data_v1() -> bool {
    let limits = CodecLimits::default();
    let reqs = vec![
        Request {
            request_id: 1,
            shard_id: 0,
            body: RequestBody::Get {
                key: vec![0x00, 0xff],
            },
        },
        Request {
            request_id: 2,
            shard_id: 1023,
            body: RequestBody::Set {
                key: vec![0x00, 0x01, 0xff],
                value: vec![0xff, 0x00, 0x80],
            },
        },
        Request {
            request_id: 3,
            shard_id: 42,
            body: RequestBody::Delete { key: vec![0xfe] },
        },
        Request {
            request_id: 4,
            shard_id: 42,
            body: RequestBody::Batch {
                mutations: vec![
                    Mutation::Set {
                        key: vec![0x00, 0x01],
                        value: vec![0xff, 0x02],
                    },
                    Mutation::Delete { key: vec![0x03] },
                ],
            },
        },
    ];
    for req in &reqs {
        let Ok(wire) = encode_request(req, limits) else {
            return false;
        };
        let Ok(dec) = decode_request(&wire, limits) else {
            return false;
        };
        if &dec != req || encode_request(&dec, limits).ok().as_ref() != Some(&wire) {
            return false;
        }
    }
    let resp = Response {
        request_id: 2,
        status: Status::Ok,
        body: vec![0x00, 0xff, 0x42],
    };
    let Ok(rwire) = encode_response(&resp, limits) else {
        return false;
    };
    let Ok(rdec) = decode_response(&rwire, limits) else {
        return false;
    };
    rdec == resp && encode_response(&rdec, limits).ok().as_ref() == Some(&rwire)
}

fn sample_topology_snapshot() -> TopologySnapshot {
    TopologySnapshot {
        cluster_id: *b"homekv-m9t1-wire",
        placement_epoch: 9,
        nodes: vec![
            TopologyNodeInfo {
                node_id: 1,
                data_endpoint: "127.0.0.1:9001".to_string(),
                failure_domain: "az-1".to_string(),
            },
            TopologyNodeInfo {
                node_id: 2,
                data_endpoint: "127.0.0.1:9002".to_string(),
                failure_domain: "az-2".to_string(),
            },
        ],
        shards: vec![
            TopologyShardInfo {
                shard_id: 0,
                voters: [1, 2, 3],
                desired_leader: 1,
                leader_hint: Some(2),
                epoch: 8,
            },
            TopologyShardInfo {
                shard_id: MAX_SHARD_ID,
                voters: [2, 3, 4],
                desired_leader: 2,
                leader_hint: None,
                epoch: 9,
            },
        ],
    }
}

fn check_topology_v2() -> (bool, bool, bool, Vec<u8>) {
    let limits = default_v2();
    let topo_none = RequestV2 {
        request_id: 10,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
    };
    let topo_some = RequestV2 {
        request_id: 11,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::TopologyQuery { min_epoch: Some(7) },
    };
    let topo_resp = ResponseV2 {
        request_id: 11,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(sample_topology_snapshot()),
    };

    let Ok(wire_none) = encode_request_v2(&topo_none, limits) else {
        return (false, false, false, Vec::new());
    };
    let Ok(wire_some) = encode_request_v2(&topo_some, limits) else {
        return (false, false, false, Vec::new());
    };
    let Ok(wire_resp) = encode_response_v2(&topo_resp, limits) else {
        return (false, false, false, Vec::new());
    };

    let roundtrip_exact = decode_request_v2(&wire_none, limits).ok().as_ref() == Some(&topo_none)
        && decode_request_v2(&wire_some, limits).ok().as_ref() == Some(&topo_some)
        && decode_response_v2(&wire_resp, limits).ok().as_ref() == Some(&topo_resp)
        && encode_response_v2(&decode_response_v2(&wire_resp, limits).unwrap(), limits).ok()
            == Some(wire_resp.clone());

    let bad_shard_enc = matches!(
        encode_request_v2(
            &RequestV2 {
                request_id: 12,
                shard_id: 1,
                token: None,
                payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
            },
            limits,
        ),
        Err(CodecError::InvalidRequestShape(_))
    );
    let bad_token_enc = matches!(
        encode_request_v2(
            &RequestV2 {
                request_id: 13,
                shard_id: 0,
                token: Some(IdempotencyToken {
                    client_id: 1,
                    seq_no: 1,
                }),
                payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
            },
            limits,
        ),
        Err(CodecError::InvalidRequestShape(_))
    );

    // Tamper valid TopologyQuery frame on the wire to set shard_id = 5.
    let mut wire_bad_shard = wire_none.clone();
    wire_bad_shard[21] = 5;
    let bad_shard_dec = matches!(
        decode_request_v2(&wire_bad_shard, limits),
        Err(CodecError::InvalidRequestShape(_))
    );

    // Construct raw wire frame carrying TopologyQuery + HAS_IDEMPOTENCY_TOKEN flag + token bytes.
    let mut wire_bad_token = Vec::new();
    let payload_len = (8 + 2 + 2 + 16 + 1 + 1) as u32;
    wire_bad_token.extend_from_slice(&0x484bu16.to_be_bytes());
    wire_bad_token.push(VERSION_V2);
    wire_bad_token.push(FrameKind::Request as u8);
    wire_bad_token.extend_from_slice(&0u16.to_be_bytes());
    wire_bad_token.extend_from_slice(&payload_len.to_be_bytes());
    wire_bad_token.extend_from_slice(&0u16.to_be_bytes());
    wire_bad_token.extend_from_slice(&14u64.to_be_bytes());
    wire_bad_token.extend_from_slice(&0u16.to_be_bytes());
    wire_bad_token.extend_from_slice(&1u16.to_be_bytes()); // HAS_IDEMPOTENCY_TOKEN
    wire_bad_token.extend_from_slice(&1u64.to_be_bytes());
    wire_bad_token.extend_from_slice(&1u64.to_be_bytes());
    wire_bad_token.push(2); // TopologyQuery
    wire_bad_token.push(0); // min_epoch = None
    let bad_token_dec = matches!(
        decode_request_v2(&wire_bad_token, limits),
        Err(CodecError::InvalidRequestShape(_))
    );

    let bad_snap_shard = encode_response_v2(
        &ResponseV2 {
            request_id: 15,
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
        },
        limits,
    ) == Err(CodecError::InvalidShardId(1024));

    let topo_query_guarded =
        bad_shard_enc && bad_token_enc && bad_shard_dec && bad_token_dec && bad_snap_shard;

    let ok_empty_rejected = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 16,
                status: Status::Ok,
                payload: ResponsePayloadV2::Empty,
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let unavail_topo_rejected = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 17,
                status: Status::ClosedOrUnavailable,
                payload: ResponsePayloadV2::Topology(sample_topology_snapshot()),
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let mut tampered_wrong_shard_topo = wire_resp.clone();
    tampered_wrong_shard_topo[FRAME_PREFIX_LEN + 8..FRAME_PREFIX_LEN + 10]
        .copy_from_slice(&(Status::WrongShard as u16).to_be_bytes());
    let wrong_shard_topo_dec_rejected = matches!(
        decode_response_v2(&tampered_wrong_shard_topo, limits),
        Err(CodecError::InvalidResponseShape(_))
    );
    let mut tampered_ok_empty = wire_resp.clone();
    tampered_ok_empty.truncate(FRAME_PREFIX_LEN + 13);
    tampered_ok_empty[6..10].copy_from_slice(&13u32.to_be_bytes());
    tampered_ok_empty[FRAME_PREFIX_LEN + 12] = 0; // RESP_PAYLOAD_EMPTY with Status::Ok
    let ok_empty_dec_rejected = matches!(
        decode_response_v2(&tampered_ok_empty, limits),
        Err(CodecError::InvalidResponseShape(_))
    );

    let status_payload_checked = ok_empty_rejected
        && unavail_topo_rejected
        && wrong_shard_topo_dec_rejected
        && ok_empty_dec_rejected;

    (
        roundtrip_exact,
        topo_query_guarded,
        status_payload_checked,
        wire_resp,
    )
}

fn check_redirect_and_domain_err_v2() -> (bool, bool, Vec<u8>) {
    let limits = default_v2();
    let redirects = vec![
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 12,
            leader_hint: Some(2),
            endpoint_hint: Some("127.0.0.1:9002".to_string()),
        },
        RouteRedirect {
            format_version: ROUTE_REDIRECT_FORMAT_VERSION,
            route_epoch: 0,
            leader_hint: None,
            endpoint_hint: None,
        },
    ];
    let domain_errors = vec![
        DataError::WrongType,
        DataError::IntegerOverflow,
        DataError::LimitExceeded("max_value exceeded".into()),
        DataError::InvalidArgument("ZADD NX and XX".into()),
        DataError::IdempotencyConflict,
        DataError::IdempotencyWindowExpired,
        DataError::StructuralCorruption("dual index mismatch".into()),
    ];

    let mut sample_wire = Vec::new();
    let mut roundtrip_exact = true;
    for (idx, redirect) in redirects.into_iter().enumerate() {
        let resp = ResponseV2 {
            request_id: (idx as u64) + 1,
            status: Status::StaleRouteOrNotOwner,
            payload: ResponsePayloadV2::Redirect(redirect),
        };
        let Ok(wire) = encode_response_v2(&resp, limits) else {
            roundtrip_exact = false;
            continue;
        };
        if decode_response_v2(&wire, limits).ok().as_ref() != Some(&resp) {
            roundtrip_exact = false;
        }
    }
    for (idx, err) in domain_errors.into_iter().enumerate() {
        let resp = ResponseV2 {
            request_id: (idx as u64) + 10,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(err),
        };
        let Ok(wire) = encode_response_v2(&resp, limits) else {
            roundtrip_exact = false;
            continue;
        };
        if idx == 0 {
            sample_wire = wire.clone();
        }
        let Ok(dec) = decode_response_v2(&wire, limits) else {
            roundtrip_exact = false;
            continue;
        };
        if dec != resp || encode_response_v2(&dec, limits).ok().as_ref() != Some(&wire) {
            roundtrip_exact = false;
        }
    }

    let domain_empty_rej = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 20,
                status: Status::DomainError,
                payload: ResponsePayloadV2::Empty,
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let ok_domain_rej = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 21,
                status: Status::Ok,
                payload: ResponsePayloadV2::DomainError(DataError::WrongType),
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let wrong_shard_redirect_rej = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 22,
                status: Status::WrongShard,
                payload: ResponsePayloadV2::Redirect(RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                    route_epoch: 1,
                    leader_hint: None,
                    endpoint_hint: None,
                }),
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let bad_redirect_ver_rej = matches!(
        encode_response_v2(
            &ResponseV2 {
                request_id: 23,
                status: Status::StaleRouteOrNotOwner,
                payload: ResponsePayloadV2::Redirect(RouteRedirect {
                    format_version: ROUTE_REDIRECT_FORMAT_VERSION + 1,
                    route_epoch: 1,
                    leader_hint: None,
                    endpoint_hint: None,
                }),
            },
            limits,
        ),
        Err(CodecError::InvalidResponseShape(_))
    );
    let mut raw_domain_empty = sample_wire.clone();
    raw_domain_empty.truncate(FRAME_PREFIX_LEN + 13);
    raw_domain_empty[6..10].copy_from_slice(&13u32.to_be_bytes());
    raw_domain_empty[FRAME_PREFIX_LEN + 12] = 0;
    let raw_domain_empty_rej = matches!(
        decode_response_v2(&raw_domain_empty, limits),
        Err(CodecError::InvalidResponseShape(_))
    );

    let status_payload_checked = domain_empty_rej
        && ok_domain_rej
        && wrong_shard_redirect_rej
        && bad_redirect_ver_rej
        && raw_domain_empty_rej;

    (roundtrip_exact, status_payload_checked, sample_wire)
}

fn check_prealloc_bounds_v2() -> (bool, bool) {
    let small = small_v2();
    let default = default_v2();

    // 1. Oversize frame in prefix before payload read.
    let mut oversize_prefix = [0u8; FRAME_PREFIX_LEN];
    oversize_prefix[0..2].copy_from_slice(&0x484bu16.to_be_bytes());
    oversize_prefix[2] = VERSION_V2;
    oversize_prefix[3] = FrameKind::Request as u8;
    oversize_prefix[6..10].copy_from_slice(&(small.base.max_frame as u32).to_be_bytes());
    let frame_too_large = matches!(
        decode_prefix_versioned(&oversize_prefix, small.base),
        Err(CodecError::FrameTooLarge { .. })
    );

    // 2. Oversize key & value.
    let key_too_large = matches!(
        encode_request_v2(
            &RequestV2 {
                request_id: 1,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Get {
                    key: vec![0u8; small.base.max_key + 1],
                }),
            },
            small,
        ),
        Err(CodecError::KeyTooLarge { .. })
    );
    let val_too_large = matches!(
        encode_request_v2(
            &RequestV2 {
                request_id: 1,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::Set {
                    key: vec![1],
                    value: vec![0u8; small.base.max_value + 1],
                    condition: SetCondition::Always,
                    ttl: TtlSpec::Clear,
                    return_prev: false,
                }),
            },
            small,
        ),
        Err(CodecError::ValueTooLarge { .. })
    );

    // 3. ZeroRequestId & InvalidShardId.
    let zero_req_id = encode_request_v2(
        &RequestV2 {
            request_id: 0,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1] }),
        },
        small,
    ) == Err(CodecError::ZeroRequestId)
        && encode_response_v2(
            &ResponseV2 {
                request_id: 0,
                status: Status::WrongShard,
                payload: ResponsePayloadV2::Empty,
            },
            small,
        ) == Err(CodecError::ZeroRequestId);
    let invalid_shard_id = encode_request_v2(
        &RequestV2 {
            request_id: 1,
            shard_id: MAX_SHARD_ID + 1,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1] }),
        },
        small,
    ) == Err(CodecError::InvalidShardId(MAX_SHARD_ID + 1));

    // 4. Bogus u32::MAX element count inside short ZAdd and TopologySnapshot frames (no OOM).
    let zadd_req = RequestV2 {
        request_id: 9,
        shard_id: 2,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZAdd {
            key: vec![b'z'],
            options: ZAddOptions::default(),
            items: vec![(TotalF64::new(1.0).unwrap(), vec![b'm'])],
        }),
    };
    let mut zadd_wire = encode_request_v2(&zadd_req, default).expect("encode zadd");
    assert_eq!(zadd_wire.len(), 49);
    zadd_wire[32..36].copy_from_slice(&u32::MAX.to_be_bytes());
    let zadd_cap_err = matches!(
        decode_request_v2(&zadd_wire, default),
        Err(CodecError::ElementCountTooLarge { actual, max })
            if actual == u32::MAX as usize && max == default.max_command_elements
    );
    let unbounded_cmd = CodecLimitsV2 {
        max_command_elements: usize::MAX,
        ..default
    };
    let zadd_short_buf_safe =
        decode_request_v2(&zadd_wire, unbounded_cmd) == Err(CodecError::Truncated);

    // Bogus u32::MAX key length inside short buffer.
    let mut huge_key_wire = encode_request_v2(
        &RequestV2 {
            request_id: 9,
            shard_id: 2,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![b'k'] }),
        },
        default,
    )
    .expect("encode get");
    huge_key_wire[26..30].copy_from_slice(&u32::MAX.to_be_bytes());
    let huge_key_rej = matches!(
        decode_request_v2(&huge_key_wire, default),
        Err(CodecError::KeyTooLarge { .. })
    );

    // Bogus u32::MAX topology node count in short buffer.
    let topo_resp = ResponseV2 {
        request_id: 1,
        status: Status::Ok,
        payload: ResponsePayloadV2::Topology(TopologySnapshot {
            cluster_id: [0; 16],
            placement_epoch: 1,
            nodes: vec![],
            shards: vec![],
        }),
    };
    let mut topo_wire = encode_response_v2(&topo_resp, default).expect("encode empty topo");
    // Layout: 12 prefix + 8 req_id + 2 status + 2 flags + 1 kind + 16 cluster + 8 epoch = 49.
    assert_eq!(topo_wire.len(), 57);
    topo_wire[49..53].copy_from_slice(&u32::MAX.to_be_bytes());
    let topo_cap_err = matches!(
        decode_response_v2(&topo_wire, default),
        Err(CodecError::ElementCountTooLarge { actual, max })
            if actual == u32::MAX as usize && max == default.max_topology_nodes
    );
    let unbounded_topo = CodecLimitsV2 {
        max_topology_nodes: usize::MAX,
        ..default
    };
    let topo_short_buf_safe =
        decode_response_v2(&topo_wire, unbounded_topo) == Err(CodecError::Truncated);

    let u32_max_rejected =
        zadd_cap_err && zadd_short_buf_safe && topo_cap_err && topo_short_buf_safe;
    let prealloc_rejected = frame_too_large
        && key_too_large
        && val_too_large
        && zero_req_id
        && invalid_shard_id
        && huge_key_rej
        && u32_max_rejected;
    (prealloc_rejected, u32_max_rejected)
}

fn check_prealloc_bounds_v1() -> bool {
    let tiny = CodecLimits {
        max_frame: 256,
        max_key: 8,
        max_value: 16,
        max_batch_mutations: 3,
        max_batch_payload: 20,
    };
    let mut prefix = [0u8; FRAME_PREFIX_LEN];
    prefix[0..2].copy_from_slice(&0x484bu16.to_be_bytes());
    prefix[2] = VERSION_V1;
    prefix[3] = FrameKind::Request as u8;
    prefix[6..10].copy_from_slice(&500u32.to_be_bytes());
    let frame_too_large = matches!(
        decode_prefix(&prefix, tiny),
        Err(CodecError::FrameTooLarge { .. })
    );
    let key_too_large = matches!(
        encode_request(
            &Request {
                request_id: 1,
                shard_id: 1,
                body: RequestBody::Get { key: vec![0; 9] },
            },
            tiny,
        ),
        Err(CodecError::KeyTooLarge { .. })
    );
    let val_too_large = matches!(
        encode_request(
            &Request {
                request_id: 1,
                shard_id: 1,
                body: RequestBody::Set {
                    key: vec![1],
                    value: vec![0; 17],
                },
            },
            tiny,
        ),
        Err(CodecError::ValueTooLarge { .. })
    );
    let zero_req_id = encode_request(
        &Request {
            request_id: 0,
            shard_id: 1,
            body: RequestBody::Get { key: vec![1] },
        },
        tiny,
    ) == Err(CodecError::ZeroRequestId);
    let invalid_shard_id = encode_request(
        &Request {
            request_id: 1,
            shard_id: 1024,
            body: RequestBody::Get { key: vec![1] },
        },
        tiny,
    ) == Err(CodecError::InvalidShardId(1024));

    let batch = Request {
        request_id: 5,
        shard_id: 2,
        body: RequestBody::Batch {
            mutations: vec![Mutation::Delete { key: vec![1] }],
        },
    };
    let mut batch_wire = encode_request(&batch, CodecLimits::default()).expect("encode v1 batch");
    batch_wire[24..26].copy_from_slice(&u16::MAX.to_be_bytes());
    let batch_cap_err = matches!(
        decode_request(&batch_wire, CodecLimits::default()),
        Err(CodecError::BatchTooLarge { .. })
    );
    let unbounded_batch = CodecLimits {
        max_batch_mutations: usize::MAX,
        ..CodecLimits::default()
    };
    let batch_short_safe =
        decode_request(&batch_wire, unbounded_batch) == Err(CodecError::Truncated);

    frame_too_large
        && key_too_large
        && val_too_large
        && zero_req_id
        && invalid_shard_id
        && batch_cap_err
        && batch_short_safe
}

fn check_nonfinite_zset_v2() -> (bool, bool, Vec<u8>) {
    let limits = default_v2();
    let zadd_req = RequestV2 {
        request_id: 1,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZAdd {
            key: vec![b'z'],
            options: ZAddOptions::default(),
            items: vec![(TotalF64::new(1.0).unwrap(), vec![b'm'])],
        }),
    };
    let zadd_wire = encode_request_v2(&zadd_req, limits).expect("encode zadd");
    assert_eq!(zadd_wire.len(), 49);
    let zadd_score_off = 36;

    let zincr_req = RequestV2 {
        request_id: 2,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZIncrBy {
            key: vec![b'z'],
            delta: 1.5,
            member: vec![b'm'],
        }),
    };
    let zincr_wire = encode_request_v2(&zincr_req, limits).expect("encode zincr");
    // Layout: 12 prefix + 8 req + 2 shard + 2 flags + 1 kind + 1 op + 4 klen + 1 key = 31.
    let zincr_delta_off = 31;

    let range_req = RequestV2 {
        request_id: 3,
        shard_id: 0,
        token: None,
        payload: RequestPayloadV2::Data(DataCommand::ZRangeByScore {
            key: vec![b'z'],
            min: ScoreBound::Inclusive(TotalF64::new(1.0).unwrap()),
            max: ScoreBound::Unbounded,
            offset: 0,
            count: None,
        }),
    };
    let range_wire = encode_request_v2(&range_req, limits).expect("encode range");
    // Layout: 31 + 1 bound tag = 32.
    let range_score_off = 32;

    let score_resp = ResponseV2 {
        request_id: 4,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::Score(TotalF64::new(1.0).unwrap())),
    };
    let score_resp_wire = encode_response_v2(&score_resp, limits).expect("encode score resp");
    let resp_score_off = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1;

    let zset_entry_resp = ResponseV2 {
        request_id: 5,
        status: Status::Ok,
        payload: ResponsePayloadV2::Data(DataResponse::Entry(Some(EntryRecord {
            value: DataValue::ZSet(make_zset(&[(1.0, b"m")])),
            version: 1,
            expires_at_ms: None,
        }))),
    };
    let zset_entry_wire = encode_response_v2(&zset_entry_resp, limits).expect("encode zset entry");
    // Layout: 12 prefix + 12 header + 1 kind + 1 Entry + 1 Some + 1 ZSet + 4 count + 4 mlen + 1 member = 37.
    let entry_score_off = 37;

    let mut nonfinite_rejected = true;
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut w1 = zadd_wire.clone();
        w1[zadd_score_off..zadd_score_off + 8].copy_from_slice(&bad.to_be_bytes());
        nonfinite_rejected &= decode_request_v2(&w1, limits) == Err(CodecError::NonFiniteScore);

        let mut w2 = zincr_wire.clone();
        w2[zincr_delta_off..zincr_delta_off + 8].copy_from_slice(&bad.to_be_bytes());
        nonfinite_rejected &= decode_request_v2(&w2, limits) == Err(CodecError::NonFiniteScore);

        nonfinite_rejected &= encode_request_v2(
            &RequestV2 {
                request_id: 6,
                shard_id: 0,
                token: None,
                payload: RequestPayloadV2::Data(DataCommand::ZIncrBy {
                    key: vec![b'z'],
                    delta: bad,
                    member: vec![b'm'],
                }),
            },
            limits,
        ) == Err(CodecError::NonFiniteScore);

        let mut w3 = range_wire.clone();
        w3[range_score_off..range_score_off + 8].copy_from_slice(&bad.to_be_bytes());
        nonfinite_rejected &= decode_request_v2(&w3, limits) == Err(CodecError::NonFiniteScore);

        let mut w4 = score_resp_wire.clone();
        w4[resp_score_off..resp_score_off + 8].copy_from_slice(&bad.to_be_bytes());
        nonfinite_rejected &= decode_response_v2(&w4, limits) == Err(CodecError::NonFiniteScore);

        let mut w5 = zset_entry_wire.clone();
        w5[entry_score_off..entry_score_off + 8].copy_from_slice(&bad.to_be_bytes());
        nonfinite_rejected &= decode_response_v2(&w5, limits) == Err(CodecError::NonFiniteScore);
    }

    let neg_zero_bytes = (-0.0_f64).to_be_bytes();
    let pos_zero_bits = 0.0_f64.to_bits();

    let mut neg_zadd = zadd_wire.clone();
    neg_zadd[zadd_score_off..zadd_score_off + 8].copy_from_slice(&neg_zero_bytes);
    let zadd_norm = match decode_request_v2(&neg_zadd, limits) {
        Ok(dec) => {
            let re = encode_request_v2(&dec, limits).ok();
            let bits_ok = matches!(
                dec.payload,
                RequestPayloadV2::Data(DataCommand::ZAdd { ref items, .. })
                    if items.len() == 1
                        && items[0].0.get().to_bits() == pos_zero_bits
                        && items[0].0.is_canonical()
            );
            let wire_ok = re
                .as_ref()
                .is_some_and(|w| w[zadd_score_off..zadd_score_off + 8] == 0.0_f64.to_be_bytes());
            bits_ok && wire_ok
        }
        Err(_) => false,
    };

    let mut neg_zincr = zincr_wire;
    neg_zincr[zincr_delta_off..zincr_delta_off + 8].copy_from_slice(&neg_zero_bytes);
    let zincr_norm = matches!(
        decode_request_v2(&neg_zincr, limits),
        Ok(RequestV2 {
            payload: RequestPayloadV2::Data(DataCommand::ZIncrBy { delta, .. }),
            ..
        }) if delta.to_bits() == pos_zero_bits
    );

    let mut neg_range = range_wire;
    neg_range[range_score_off..range_score_off + 8].copy_from_slice(&neg_zero_bytes);
    let range_norm = matches!(
        decode_request_v2(&neg_range, limits),
        Ok(RequestV2 {
            payload: RequestPayloadV2::Data(DataCommand::ZRangeByScore {
                min: ScoreBound::Inclusive(s),
                ..
            }),
            ..
        }) if s.get().to_bits() == pos_zero_bits && s.is_canonical()
    );

    let mut neg_score_resp = score_resp_wire;
    neg_score_resp[resp_score_off..resp_score_off + 8].copy_from_slice(&neg_zero_bytes);
    let resp_norm = matches!(
        decode_response_v2(&neg_score_resp, limits),
        Ok(ResponseV2 {
            payload: ResponsePayloadV2::Data(DataResponse::Score(s)),
            ..
        }) if s.get().to_bits() == pos_zero_bits && s.is_canonical()
    );

    let mut neg_entry_resp = zset_entry_wire;
    neg_entry_resp[entry_score_off..entry_score_off + 8].copy_from_slice(&neg_zero_bytes);
    let entry_norm = match decode_response_v2(&neg_entry_resp, limits) {
        Ok(ResponseV2 {
            payload:
                ResponsePayloadV2::Data(DataResponse::Entry(Some(EntryRecord {
                    value: DataValue::ZSet(zset),
                    ..
                }))),
            ..
        }) => zset
            .range(0, -1)
            .first()
            .is_some_and(|(_, s)| s.get().to_bits() == pos_zero_bits && s.is_canonical()),
        _ => false,
    };

    let neg_zero_normalized = zadd_norm && zincr_norm && range_norm && resp_norm && entry_norm;
    (nonfinite_rejected, neg_zero_normalized, zadd_wire)
}

fn check_truncated_and_trailing_v2() -> (bool, Vec<u8>) {
    let limits = default_v2();
    let reqs = vec![
        RequestV2 {
            request_id: 1,
            shard_id: 7,
            token: Some(IdempotencyToken {
                client_id: 11,
                seq_no: 22,
            }),
            payload: RequestPayloadV2::Data(DataCommand::Set {
                key: b"key".to_vec(),
                value: b"value".to_vec(),
                condition: SetCondition::IfVersion(1),
                ttl: TtlSpec::RelativeMs(500),
                return_prev: true,
            }),
        },
        RequestV2 {
            request_id: 2,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: Some(3) },
        },
    ];
    let resps = vec![
        ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::OptBytes(Some(b"ok".to_vec()))),
        },
        ResponseV2 {
            request_id: 2,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::InvalidArgument("bad".into())),
        },
    ];

    let mut sample_wire = Vec::new();
    let mut ok = true;

    for (idx, req) in reqs.iter().enumerate() {
        let Ok(wire) = encode_request_v2(req, limits) else {
            return (false, Vec::new());
        };
        if idx == 0 {
            sample_wire = wire.clone();
        }
        for len in 0..wire.len() {
            if decode_request_v2(&wire[..len], limits) != Err(CodecError::Truncated) {
                ok = false;
            }
        }
        let mut extra = wire.clone();
        extra.push(0x00);
        ok &= decode_request_v2(&extra, limits) == Err(CodecError::TrailingBytes);
        extra.push(0xff);
        ok &= decode_request_v2(&extra, limits) == Err(CodecError::TrailingBytes);
    }

    for resp in &resps {
        let Ok(wire) = encode_response_v2(resp, limits) else {
            return (false, Vec::new());
        };
        for len in 0..wire.len() {
            if decode_response_v2(&wire[..len], limits) != Err(CodecError::Truncated) {
                ok = false;
            }
        }
        let mut extra = wire.clone();
        extra.push(0xaa);
        ok &= decode_response_v2(&extra, limits) == Err(CodecError::TrailingBytes);
    }

    // Reserved bits, invalid response flags, and invalid UTF-8 checks.
    let mut bad_prefix_flags = sample_wire.clone();
    bad_prefix_flags[4] = 1;
    ok &= decode_prefix_versioned(&bad_prefix_flags, limits.base) == Err(CodecError::ReservedBits);

    let mut bad_req_flags = sample_wire.clone();
    bad_req_flags[FRAME_PREFIX_LEN + 10] = 0x02;
    ok &= decode_request_v2(&bad_req_flags, limits) == Err(CodecError::ReservedBits);

    let mut err_wire = encode_response_v2(&resps[1], limits).expect("encode err");
    let mut bad_resp_flags = err_wire.clone();
    bad_resp_flags[FRAME_PREFIX_LEN + 10] = 0x01;
    ok &= decode_response_v2(&bad_resp_flags, limits)
        == Err(CodecError::InvalidResponseFlags(0x0100));

    let err_len = err_wire.len();
    err_wire[err_len - 1] = 0xff;
    ok &= decode_response_v2(&err_wire, limits) == Err(CodecError::InvalidUtf8);

    let mut bad_zadd_opts = encode_request_v2(
        &RequestV2 {
            request_id: 3,
            shard_id: 1,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: vec![b'z'],
                options: ZAddOptions::default(),
                items: vec![(TotalF64::new(1.0).unwrap(), vec![b'm'])],
            }),
        },
        limits,
    )
    .expect("encode zadd");
    bad_zadd_opts[31] = 0x20;
    ok &= decode_request_v2(&bad_zadd_opts, limits) == Err(CodecError::InvalidOperationFlags(0x20));

    (ok, sample_wire)
}

fn check_truncated_and_trailing_v1() -> bool {
    let limits = CodecLimits::default();
    let reqs = vec![
        sample_v1_request(),
        Request {
            request_id: 9,
            shard_id: 1,
            body: RequestBody::Batch {
                mutations: vec![
                    Mutation::Set {
                        key: vec![1],
                        value: vec![2, 3],
                    },
                    Mutation::Delete { key: vec![4] },
                ],
            },
        },
    ];
    let resp = Response {
        request_id: 9,
        status: Status::Ok,
        body: vec![0x01, 0x02, 0x03],
    };

    for req in &reqs {
        let Ok(wire) = encode_request(req, limits) else {
            return false;
        };
        for len in 0..wire.len() {
            if decode_request(&wire[..len], limits) != Err(CodecError::Truncated) {
                return false;
            }
        }
        let mut extra = wire;
        extra.push(0x00);
        if decode_request(&extra, limits) != Err(CodecError::TrailingBytes) {
            return false;
        }
    }

    let Ok(rwire) = encode_response(&resp, limits) else {
        return false;
    };
    for len in 0..rwire.len() {
        if decode_response(&rwire[..len], limits) != Err(CodecError::Truncated) {
            return false;
        }
    }
    let mut extra = rwire;
    extra.push(0x00);
    decode_response(&extra, limits) == Err(CodecError::TrailingBytes)
}

fn run_case(version: &str, case: &str) -> CaseFacts {
    let v1_wire = encode_request(&sample_v1_request(), CodecLimits::default()).expect("encode v1");
    let v1_wire_version = decode_prefix_versioned(&v1_wire, CodecLimits::default())
        .map(|p| u64::from(p.version))
        .unwrap_or(0);
    let default_v2_wire = encode_request_v2(&sample_v2_request(), default_v2()).expect("encode v2");

    match (version, case) {
        ("v2", "rich-data-and-token") => {
            let (roundtrip_exact, token_roundtrip_exact, sample_wire) =
                check_rich_data_and_token_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&sample_wire);
            let wire_version = decode_prefix_versioned(&sample_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if roundtrip_exact && token_roundtrip_exact {
                "v2-rich-roundtrip-ok"
            } else {
                "v2-rich-roundtrip-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact,
                token_roundtrip_exact,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v1-strict", "rich-data-and-token") => {
            let roundtrip_exact = check_rich_data_v1();
            let (_, _, v2_rich_wire) = check_rich_data_and_token_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&v2_rich_wire);
            let status = if roundtrip_exact && v1_rejected_v2 {
                "v1-binary-roundtrip-ok"
            } else {
                "v1-binary-roundtrip-failed"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v2", "topology-snapshot") => {
            let (roundtrip_exact, topo_query_guarded, status_payload_checked, topo_wire) =
                check_topology_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&topo_wire);
            let wire_version = decode_prefix_versioned(&topo_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if roundtrip_exact && topo_query_guarded && status_payload_checked {
                "v2-topology-ok"
            } else {
                "v2-topology-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact,
                token_roundtrip_exact: false,
                topo_query_guarded,
                status_payload_checked,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v1-strict", "topology-snapshot") => {
            let (_, _, _, topo_wire) = check_topology_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&topo_wire);
            let topo_query_wire = encode_request_v2(
                &RequestV2 {
                    request_id: 1,
                    shard_id: 0,
                    token: None,
                    payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
                },
                default_v2(),
            )
            .expect("encode topo query");
            let v1_rej_topo_query = decode_prefix(&topo_query_wire, CodecLimits::default())
                == Err(CodecError::UnsupportedVersion(VERSION_V2))
                && decode_request(&topo_query_wire, CodecLimits::default())
                    == Err(CodecError::UnsupportedVersion(VERSION_V2));
            let v1_rejected = v1_rejected_v2 && v1_rej_topo_query;
            let status = if v1_rejected {
                "v1-rejected-topology"
            } else {
                "v1-accepted-topology"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2: v1_rejected,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v2", "redirect-and-domain-err") => {
            let (roundtrip_exact, status_payload_checked, domain_wire) =
                check_redirect_and_domain_err_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&domain_wire);
            let wire_version = decode_prefix_versioned(&domain_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if roundtrip_exact && status_payload_checked {
                "v2-redirect-domain-ok"
            } else {
                "v2-redirect-domain-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v1-strict", "redirect-and-domain-err") => {
            let (_, _, domain_wire) = check_redirect_and_domain_err_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&domain_wire);
            let redirect = RouteRedirect {
                format_version: ROUTE_REDIRECT_FORMAT_VERSION,
                route_epoch: 5,
                leader_hint: Some(2),
                endpoint_hint: Some("127.0.0.1:9002".to_string()),
            };
            let v1_redir = Response {
                request_id: 6,
                status: Status::StaleRouteOrNotOwner,
                body: redirect.encode(),
            };
            let roundtrip_exact = encode_response(&v1_redir, CodecLimits::default())
                .and_then(|w| decode_response(&w, CodecLimits::default()))
                .is_ok_and(|dec| {
                    dec == v1_redir && RouteRedirect::decode(&dec.body) == Some(redirect.clone())
                });
            let status = if roundtrip_exact && v1_rejected_v2 {
                "v1-redirect-ok-domain-rejected"
            } else {
                "v1-redirect-domain-failed"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v2", "prealloc-cap-reject") => {
            let (prealloc_rejected, u32_max_count_rejected) = check_prealloc_bounds_v2();
            let (dual_version_ok, v1_rejected_v2) =
                check_dual_version_coexistence(&default_v2_wire);
            let wire_version = decode_prefix_versioned(&default_v2_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if prealloc_rejected && u32_max_count_rejected {
                "v2-prealloc-rejected-ok"
            } else {
                "v2-prealloc-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected,
                u32_max_count_rejected,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v1-strict", "prealloc-cap-reject") => {
            let prealloc_rejected = check_prealloc_bounds_v1();
            let (dual_version_ok, v1_rejected_v2) =
                check_dual_version_coexistence(&default_v2_wire);
            let status = if prealloc_rejected && v1_rejected_v2 {
                "v1-prealloc-rejected-ok"
            } else {
                "v1-prealloc-failed"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v2", "nonfinite-zset-reject") => {
            let (nonfinite_rejected, neg_zero_normalized, zadd_wire) = check_nonfinite_zset_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&zadd_wire);
            let wire_version = decode_prefix_versioned(&zadd_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if nonfinite_rejected && neg_zero_normalized {
                "v2-nonfinite-canonical-ok"
            } else {
                "v2-nonfinite-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected,
                neg_zero_normalized,
            }
        }
        ("v1-strict", "nonfinite-zset-reject") => {
            let (_, _, zadd_wire) = check_nonfinite_zset_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&zadd_wire);
            let status = if v1_rejected_v2 {
                "v1-rejected-zset"
            } else {
                "v1-accepted-zset"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected: false,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v2", "truncated-and-trailing") => {
            let (trunc_trailing_rejected, sample_wire) = check_truncated_and_trailing_v2();
            let (dual_version_ok, v1_rejected_v2) = check_dual_version_coexistence(&sample_wire);
            let wire_version = decode_prefix_versioned(&sample_wire, CodecLimits::default())
                .map(|p| u64::from(p.version))
                .unwrap_or(0);
            let status = if trunc_trailing_rejected {
                "v2-trunc-trailing-ok"
            } else {
                "v2-trunc-trailing-failed"
            };
            CaseFacts {
                status,
                wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        ("v1-strict", "truncated-and-trailing") => {
            let trunc_trailing_rejected = check_truncated_and_trailing_v1();
            let (dual_version_ok, v1_rejected_v2) =
                check_dual_version_coexistence(&default_v2_wire);
            let status = if trunc_trailing_rejected && v1_rejected_v2 {
                "v1-trunc-trailing-ok"
            } else {
                "v1-trunc-trailing-failed"
            };
            CaseFacts {
                status,
                wire_version: v1_wire_version,
                dual_version_ok,
                v1_rejected_v2,
                roundtrip_exact: false,
                token_roundtrip_exact: false,
                topo_query_guarded: false,
                status_payload_checked: false,
                prealloc_rejected: false,
                u32_max_count_rejected: false,
                trunc_trailing_rejected,
                nonfinite_rejected: false,
                neg_zero_normalized: false,
            }
        }
        other => panic!("unexpected (version, case): {other:?}"),
    }
}

fn edn_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
    format!("\"{escaped}\"")
}

#[test]
fn nomos_protocol_v2_wire_observations() {
    let out_dir = std::env::var("NOMOS_OUTPUT").expect("NOMOS_OUTPUT must be set");
    let versions = ["v2", "v1-strict"];
    let cases = [
        "rich-data-and-token",
        "topology-snapshot",
        "redirect-and-domain-err",
        "prealloc-cap-reject",
        "nonfinite-zset-reject",
        "truncated-and-trailing",
    ];
    let mut rows = Vec::with_capacity(versions.len() * cases.len());

    for version in versions {
        for case in cases {
            let facts = run_case(version, case);
            rows.push(format!(
                "{{:version {} :case {} :status {} :wire-version {} :dual-version-ok {} :v1-rejected-v2 {} :roundtrip-exact {} :token-roundtrip-exact {} :topo-query-guarded {} :status-payload-checked {} :prealloc-rejected {} :u32-max-count-rejected {} :trunc-trailing-rejected {} :nonfinite-rejected {} :neg-zero-normalized {}}}",
                edn_str(version),
                edn_str(case),
                edn_str(facts.status),
                facts.wire_version,
                facts.dual_version_ok,
                facts.v1_rejected_v2,
                facts.roundtrip_exact,
                facts.token_roundtrip_exact,
                facts.topo_query_guarded,
                facts.status_payload_checked,
                facts.prealloc_rejected,
                facts.u32_max_count_rejected,
                facts.trunc_trailing_rejected,
                facts.nonfinite_rejected,
                facts.neg_zero_normalized,
            ));
        }
    }

    let body = format!("[\n{}\n]\n", rows.join("\n"));
    fs::write(Path::new(&out_dir).join("protocol_v2_wire.edn"), body)
        .expect("write protocol_v2_wire.edn");
}
