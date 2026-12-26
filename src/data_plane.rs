use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use crate::cluster::{RouteRedirect, ROUTE_REDIRECT_FORMAT_VERSION};
use crate::data_model::{
    BytesMetaView, DataCommand, DataError, DataModelLimits, DataResponse, DataValue,
    DeleteCondition, EntryRecord, IdempotencyToken, MutationResult, ScoreBound, SetCondition,
    ShardData, SortedSet, TotalF64, TtlSpec, ValueType, ZAddOptions,
};

pub const MAGIC: u16 = 0x484b;
pub const VERSION: u8 = 1;
pub const VERSION_V1: u8 = 1;
pub const VERSION_V2: u8 = 2;
pub const FRAME_PREFIX_LEN: usize = 12;
pub const MAX_SHARD_ID: u16 = 1023;

const REQ_FLAG_HAS_IDEMPOTENCY_TOKEN: u16 = 0x0001;
const REQ_PAYLOAD_DATA: u8 = 1;
const REQ_PAYLOAD_TOPOLOGY_QUERY: u8 = 2;
const REQ_PAYLOAD_SHARD_SCAN: u8 = 3;

const RESP_PAYLOAD_EMPTY: u8 = 0;
const RESP_PAYLOAD_DATA: u8 = 1;
const RESP_PAYLOAD_DOMAIN_ERROR: u8 = 2;
const RESP_PAYLOAD_REDIRECT: u8 = 3;
const RESP_PAYLOAD_TOPOLOGY: u8 = 4;
const RESP_PAYLOAD_SHARD_SCAN: u8 = 5;

const ZADD_FLAG_NX: u8 = 0x01;
const ZADD_FLAG_XX: u8 = 0x02;
const ZADD_FLAG_GT: u8 = 0x04;
const ZADD_FLAG_LT: u8 = 0x08;
const ZADD_FLAG_CH: u8 = 0x10;
const ZADD_FLAGS_VALID_MASK: u8 =
    ZADD_FLAG_NX | ZADD_FLAG_XX | ZADD_FLAG_GT | ZADD_FLAG_LT | ZADD_FLAG_CH;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Request = 1,
    Response = 2,
}

impl TryFrom<u8> for FrameKind {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Request),
            2 => Ok(Self::Response),
            other => Err(CodecError::InvalidFrameKind(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Operation {
    Get = 1,
    Set = 2,
    Delete = 3,
    Batch = 4,
}

impl TryFrom<u8> for Operation {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Get),
            2 => Ok(Self::Set),
            3 => Ok(Self::Delete),
            4 => Ok(Self::Batch),
            other => Err(CodecError::InvalidOperation(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum MutationKind {
    Set = 1,
    Delete = 2,
}

impl TryFrom<u8> for MutationKind {
    type Error = CodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Set),
            2 => Ok(Self::Delete),
            other => Err(CodecError::InvalidMutationKind(other)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u16)]
pub enum Status {
    Ok = 0,
    NotFound = 1,
    WrongShard = 2,
    StaleRouteOrNotOwner = 3,
    Overloaded = 4,
    ClosedOrUnavailable = 5,
    MalformedRequest = 6,
    UnsupportedVersion = 7,
    InternalError = 8,
    DuplicateInflightRequestId = 9,
    DomainError = 10,
}

impl Status {
    pub fn try_from_v1(value: u16) -> Result<Self, CodecError> {
        match value {
            0 => Ok(Self::Ok),
            1 => Ok(Self::NotFound),
            2 => Ok(Self::WrongShard),
            3 => Ok(Self::StaleRouteOrNotOwner),
            4 => Ok(Self::Overloaded),
            5 => Ok(Self::ClosedOrUnavailable),
            6 => Ok(Self::MalformedRequest),
            7 => Ok(Self::UnsupportedVersion),
            8 => Ok(Self::InternalError),
            9 => Ok(Self::DuplicateInflightRequestId),
            other => Err(CodecError::InvalidStatus(other)),
        }
    }

    pub fn try_from_v2(value: u16) -> Result<Self, CodecError> {
        match value {
            0..=9 => Self::try_from_v1(value),
            10 => Ok(Self::DomainError),
            other => Err(CodecError::InvalidStatus(other)),
        }
    }
}

impl TryFrom<u16> for Status {
    type Error = CodecError;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        Self::try_from_v2(value)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodecLimits {
    pub max_frame: usize,
    pub max_key: usize,
    pub max_value: usize,
    pub max_batch_mutations: usize,
    pub max_batch_payload: usize,
}

impl Default for CodecLimits {
    fn default() -> Self {
        Self {
            max_frame: 8 * 1024 * 1024,
            max_key: 64 * 1024,
            max_value: 4 * 1024 * 1024,
            max_batch_mutations: 1024,
            max_batch_payload: 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodecLimitsV2 {
    pub base: CodecLimits,
    pub max_command_elements: usize,
    pub max_response_elements: usize,
    pub max_topology_nodes: usize,
    pub max_topology_shards: usize,
}

impl Default for CodecLimitsV2 {
    fn default() -> Self {
        Self {
            base: CodecLimits::default(),
            max_command_elements: 10_000,
            max_response_elements: 1_000_000,
            max_topology_nodes: 1_024,
            max_topology_shards: 1_024,
        }
    }
}

impl From<CodecLimits> for CodecLimitsV2 {
    fn from(base: CodecLimits) -> Self {
        Self {
            base,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FramePrefix {
    pub kind: FrameKind,
    pub payload_len: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VersionedFramePrefix {
    pub version: u8,
    pub kind: FrameKind,
    pub payload_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Mutation {
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestBody {
    Get { key: Vec<u8> },
    Set { key: Vec<u8>, value: Vec<u8> },
    Delete { key: Vec<u8> },
    Batch { mutations: Vec<Mutation> },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    pub request_id: u64,
    pub shard_id: u16,
    pub body: RequestBody,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub request_id: u64,
    pub status: Status,
    pub body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyNodeInfo {
    pub node_id: u64,
    pub data_endpoint: String,
    pub failure_domain: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologyShardInfo {
    pub shard_id: u16,
    pub voters: [u64; 3],
    pub desired_leader: u64,
    pub leader_hint: Option<u64>,
    pub epoch: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopologySnapshot {
    pub cluster_id: [u8; 16],
    pub placement_epoch: u64,
    pub nodes: Vec<TopologyNodeInfo>,
    pub shards: Vec<TopologyShardInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanQuery {
    pub start_key: Vec<u8>,
    pub end_key: Option<Vec<u8>>,
    pub prefix: Option<Vec<u8>>,
    pub limit: u32,
    pub include_values: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanEntry {
    pub key: Vec<u8>,
    pub value_type: ValueType,
    pub version: u64,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardScanPage {
    pub entries: Vec<ShardScanEntry>,
    pub next_start_key: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RequestPayloadV2 {
    Data(DataCommand),
    TopologyQuery { min_epoch: Option<u64> },
    ShardScan(ShardScanQuery),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RequestV2 {
    pub request_id: u64,
    pub shard_id: u16,
    pub token: Option<IdempotencyToken>,
    pub payload: RequestPayloadV2,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResponsePayloadV2 {
    Empty,
    Data(DataResponse),
    DomainError(DataError),
    Redirect(RouteRedirect),
    Topology(TopologySnapshot),
    ShardScan(ShardScanPage),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResponseV2 {
    pub request_id: u64,
    pub status: Status,
    pub payload: ResponsePayloadV2,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CodecError {
    Truncated,
    TrailingBytes,
    BadMagic(u16),
    UnsupportedVersion(u8),
    InvalidFrameKind(u8),
    ReservedBits,
    FrameTooLarge {
        actual: usize,
        max: usize,
    },
    LengthOverflow,
    ZeroRequestId,
    InvalidShardId(u16),
    InvalidOperation(u8),
    InvalidMutationKind(u8),
    InvalidStatus(u16),
    InvalidOperationFlags(u8),
    InvalidResponseFlags(u16),
    InvalidMutationReserved(u8),
    KeyTooLarge {
        actual: usize,
        max: usize,
    },
    ValueTooLarge {
        actual: usize,
        max: usize,
    },
    BatchTooLarge {
        actual: usize,
        max: usize,
    },
    BatchPayloadTooLarge {
        actual: usize,
        max: usize,
    },
    DeleteHasValue,
    WrongFrameKind {
        expected: FrameKind,
        actual: FrameKind,
    },
    NonFiniteScore,
    InvalidUtf8,
    InvalidPayloadKind(u8),
    InvalidTag(u8),
    InvalidZSetInvariant,
    InvalidCollectionInvariant(&'static str),
    ElementCountTooLarge {
        actual: usize,
        max: usize,
    },
    InvalidRequestShape(&'static str),
    InvalidResponseShape(&'static str),
}

impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for CodecError {}

pub fn decode_prefix(input: &[u8], limits: CodecLimits) -> Result<FramePrefix, CodecError> {
    let versioned = decode_prefix_with_version_rule(input, limits, false)?;
    Ok(FramePrefix {
        kind: versioned.kind,
        payload_len: versioned.payload_len,
    })
}

pub fn decode_prefix_versioned(
    input: &[u8],
    limits: CodecLimits,
) -> Result<VersionedFramePrefix, CodecError> {
    decode_prefix_with_version_rule(input, limits, true)
}

fn decode_prefix_with_version_rule(
    input: &[u8],
    limits: CodecLimits,
    allow_v2: bool,
) -> Result<VersionedFramePrefix, CodecError> {
    if input.len() < FRAME_PREFIX_LEN {
        return Err(CodecError::Truncated);
    }
    let magic = u16::from_be_bytes([input[0], input[1]]);
    if magic != MAGIC {
        return Err(CodecError::BadMagic(magic));
    }
    let version = input[2];
    let version_ok = if allow_v2 {
        version == VERSION_V1 || version == VERSION_V2
    } else {
        version == VERSION
    };
    if !version_ok {
        return Err(CodecError::UnsupportedVersion(version));
    }
    let kind = FrameKind::try_from(input[3])?;
    let flags = u16::from_be_bytes([input[4], input[5]]);
    let payload_len = u32::from_be_bytes([input[6], input[7], input[8], input[9]]);
    let reserved = u16::from_be_bytes([input[10], input[11]]);
    if flags != 0 || reserved != 0 {
        return Err(CodecError::ReservedBits);
    }
    let total = FRAME_PREFIX_LEN
        .checked_add(payload_len as usize)
        .ok_or(CodecError::LengthOverflow)?;
    if total > limits.max_frame {
        return Err(CodecError::FrameTooLarge {
            actual: total,
            max: limits.max_frame,
        });
    }
    Ok(VersionedFramePrefix {
        version,
        kind,
        payload_len,
    })
}

pub fn encode_request(request: &Request, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    validate_request_header(request.request_id, request.shard_id)?;
    let mut payload = Vec::new();
    payload.extend_from_slice(&request.request_id.to_be_bytes());
    payload.extend_from_slice(&request.shard_id.to_be_bytes());
    payload.push(operation_of(&request.body) as u8);
    payload.push(0);

    match &request.body {
        RequestBody::Get { key } | RequestBody::Delete { key } => {
            validate_key(key, limits)?;
            put_len_u32(&mut payload, key.len())?;
            payload.extend_from_slice(key);
        }
        RequestBody::Set { key, value } => {
            validate_key(key, limits)?;
            validate_value(value, limits)?;
            put_len_u32(&mut payload, key.len())?;
            put_len_u32(&mut payload, value.len())?;
            payload.extend_from_slice(key);
            payload.extend_from_slice(value);
        }
        RequestBody::Batch { mutations } => {
            if mutations.len() > limits.max_batch_mutations || mutations.len() > u16::MAX as usize {
                return Err(CodecError::BatchTooLarge {
                    actual: mutations.len(),
                    max: limits.max_batch_mutations.min(u16::MAX as usize),
                });
            }
            payload.extend_from_slice(&(mutations.len() as u16).to_be_bytes());
            let mut aggregate = 0usize;
            for mutation in mutations {
                match mutation {
                    Mutation::Set { key, value } => {
                        validate_key(key, limits)?;
                        validate_value(value, limits)?;
                        aggregate = checked_aggregate(aggregate, key.len(), value.len(), limits)?;
                        payload.push(MutationKind::Set as u8);
                        payload.push(0);
                        put_len_u32(&mut payload, key.len())?;
                        put_len_u32(&mut payload, value.len())?;
                        payload.extend_from_slice(key);
                        payload.extend_from_slice(value);
                    }
                    Mutation::Delete { key } => {
                        validate_key(key, limits)?;
                        aggregate = checked_aggregate(aggregate, key.len(), 0, limits)?;
                        payload.push(MutationKind::Delete as u8);
                        payload.push(0);
                        put_len_u32(&mut payload, key.len())?;
                        payload.extend_from_slice(&0u32.to_be_bytes());
                        payload.extend_from_slice(key);
                    }
                }
            }
        }
    }
    encode_frame(FrameKind::Request, &payload, limits)
}

pub fn decode_request(frame: &[u8], limits: CodecLimits) -> Result<Request, CodecError> {
    let payload = checked_payload(frame, FrameKind::Request, limits)?;
    let mut cursor = Cursor::new(payload);
    let request_id = cursor.u64()?;
    let shard_id = cursor.u16()?;
    validate_request_header(request_id, shard_id)?;
    let op = Operation::try_from(cursor.u8()?)?;
    let op_flags = cursor.u8()?;
    if op_flags != 0 {
        return Err(CodecError::InvalidOperationFlags(op_flags));
    }

    let body = match op {
        Operation::Get => RequestBody::Get {
            key: read_key(&mut cursor, limits)?,
        },
        Operation::Delete => RequestBody::Delete {
            key: read_key(&mut cursor, limits)?,
        },
        Operation::Set => {
            let key_len = cursor.u32()? as usize;
            let value_len = cursor.u32()? as usize;
            validate_lengths(key_len, value_len, limits)?;
            let key = cursor.bytes(key_len)?.to_vec();
            let value = cursor.bytes(value_len)?.to_vec();
            RequestBody::Set { key, value }
        }
        Operation::Batch => {
            let count = cursor.u16()? as usize;
            if count > limits.max_batch_mutations {
                return Err(CodecError::BatchTooLarge {
                    actual: count,
                    max: limits.max_batch_mutations,
                });
            }
            let mut mutations = Vec::with_capacity(count.min(cursor.remaining().len()));
            let mut aggregate = 0usize;
            for _ in 0..count {
                let kind = MutationKind::try_from(cursor.u8()?)?;
                let reserved = cursor.u8()?;
                if reserved != 0 {
                    return Err(CodecError::InvalidMutationReserved(reserved));
                }
                let key_len = cursor.u32()? as usize;
                let value_len = cursor.u32()? as usize;
                validate_lengths(key_len, value_len, limits)?;
                aggregate = checked_aggregate(aggregate, key_len, value_len, limits)?;
                let key = cursor.bytes(key_len)?.to_vec();
                match kind {
                    MutationKind::Set => {
                        let value = cursor.bytes(value_len)?.to_vec();
                        mutations.push(Mutation::Set { key, value });
                    }
                    MutationKind::Delete => {
                        if value_len != 0 {
                            return Err(CodecError::DeleteHasValue);
                        }
                        mutations.push(Mutation::Delete { key });
                    }
                }
            }
            RequestBody::Batch { mutations }
        }
    };
    cursor.finish()?;
    Ok(Request {
        request_id,
        shard_id,
        body,
    })
}

pub fn encode_response(response: &Response, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    if response.request_id == 0 {
        return Err(CodecError::ZeroRequestId);
    }
    let _ = Status::try_from_v1(response.status as u16)?;
    let mut payload = Vec::with_capacity(12usize.saturating_add(response.body.len()));
    payload.extend_from_slice(&response.request_id.to_be_bytes());
    payload.extend_from_slice(&(response.status as u16).to_be_bytes());
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.extend_from_slice(&response.body);
    encode_frame(FrameKind::Response, &payload, limits)
}

pub fn decode_response(frame: &[u8], limits: CodecLimits) -> Result<Response, CodecError> {
    let payload = checked_payload(frame, FrameKind::Response, limits)?;
    let mut cursor = Cursor::new(payload);
    let request_id = cursor.u64()?;
    if request_id == 0 {
        return Err(CodecError::ZeroRequestId);
    }
    let status = Status::try_from_v1(cursor.u16()?)?;
    let flags = cursor.u16()?;
    if flags != 0 {
        return Err(CodecError::InvalidResponseFlags(flags));
    }
    let body = cursor.remaining().to_vec();
    Ok(Response {
        request_id,
        status,
        body,
    })
}

pub fn encode_request_v2(
    request: &RequestV2,
    limits: CodecLimitsV2,
) -> Result<Vec<u8>, CodecError> {
    validate_request_header(request.request_id, request.shard_id)?;
    let req_flags: u16 = if request.token.is_some() {
        REQ_FLAG_HAS_IDEMPOTENCY_TOKEN
    } else {
        0
    };
    match &request.payload {
        RequestPayloadV2::TopologyQuery { .. } => {
            if request.shard_id != 0 {
                return Err(CodecError::InvalidRequestShape(
                    "TopologyQuery requires shard_id == 0",
                ));
            }
            if request.token.is_some() {
                return Err(CodecError::InvalidRequestShape(
                    "TopologyQuery must not carry an idempotency token",
                ));
            }
        }
        RequestPayloadV2::ShardScan(query) => {
            validate_shard_scan_query(request.token, query, limits)?;
        }
        RequestPayloadV2::Data(_) => {}
    }

    let mut payload = Vec::new();
    payload.extend_from_slice(&request.request_id.to_be_bytes());
    payload.extend_from_slice(&request.shard_id.to_be_bytes());
    payload.extend_from_slice(&req_flags.to_be_bytes());
    if let Some(token) = request.token {
        payload.extend_from_slice(&token.client_id.to_be_bytes());
        payload.extend_from_slice(&token.seq_no.to_be_bytes());
    }

    match &request.payload {
        RequestPayloadV2::Data(cmd) => {
            payload.push(REQ_PAYLOAD_DATA);
            encode_data_command(&mut payload, cmd, limits)?;
        }
        RequestPayloadV2::TopologyQuery { min_epoch } => {
            payload.push(REQ_PAYLOAD_TOPOLOGY_QUERY);
            put_opt_u64(&mut payload, *min_epoch);
        }
        RequestPayloadV2::ShardScan(query) => {
            payload.push(REQ_PAYLOAD_SHARD_SCAN);
            encode_shard_scan_query(&mut payload, query, limits)?;
        }
    }

    encode_frame_with_version(VERSION_V2, FrameKind::Request, &payload, limits.base)
}

pub fn decode_request_v2(frame: &[u8], limits: CodecLimitsV2) -> Result<RequestV2, CodecError> {
    let payload = checked_payload_v2(frame, FrameKind::Request, limits.base)?;
    let mut cursor = Cursor::new(payload);
    let request_id = cursor.u64()?;
    let shard_id = cursor.u16()?;
    validate_request_header(request_id, shard_id)?;
    let req_flags = cursor.u16()?;
    if req_flags & !REQ_FLAG_HAS_IDEMPOTENCY_TOKEN != 0 {
        return Err(CodecError::ReservedBits);
    }
    let token = if req_flags & REQ_FLAG_HAS_IDEMPOTENCY_TOKEN != 0 {
        Some(IdempotencyToken {
            client_id: cursor.u64()?,
            seq_no: cursor.u64()?,
        })
    } else {
        None
    };

    let payload_kind = cursor.u8()?;
    let decoded_payload = match payload_kind {
        REQ_PAYLOAD_DATA => RequestPayloadV2::Data(decode_data_command(&mut cursor, limits)?),
        REQ_PAYLOAD_TOPOLOGY_QUERY => {
            if shard_id != 0 {
                return Err(CodecError::InvalidRequestShape(
                    "TopologyQuery requires shard_id == 0",
                ));
            }
            if token.is_some() {
                return Err(CodecError::InvalidRequestShape(
                    "TopologyQuery must not carry an idempotency token",
                ));
            }
            let min_epoch = read_opt_u64(&mut cursor)?;
            RequestPayloadV2::TopologyQuery { min_epoch }
        }
        REQ_PAYLOAD_SHARD_SCAN => {
            if token.is_some() {
                return Err(CodecError::InvalidRequestShape(
                    "ShardScan must not carry an idempotency token",
                ));
            }
            let query = decode_shard_scan_query(&mut cursor, limits)?;
            RequestPayloadV2::ShardScan(query)
        }
        other => return Err(CodecError::InvalidPayloadKind(other)),
    };
    cursor.finish()?;
    Ok(RequestV2 {
        request_id,
        shard_id,
        token,
        payload: decoded_payload,
    })
}

pub fn encode_response_v2(
    response: &ResponseV2,
    limits: CodecLimitsV2,
) -> Result<Vec<u8>, CodecError> {
    if response.request_id == 0 {
        return Err(CodecError::ZeroRequestId);
    }
    let payload_kind = payload_kind_of(&response.payload);
    validate_status_payload_kind(response.status, payload_kind)?;

    let mut payload = Vec::new();
    payload.extend_from_slice(&response.request_id.to_be_bytes());
    payload.extend_from_slice(&(response.status as u16).to_be_bytes());
    payload.extend_from_slice(&0u16.to_be_bytes());
    payload.push(payload_kind);

    match &response.payload {
        ResponsePayloadV2::Empty => {}
        ResponsePayloadV2::Data(data_resp) => {
            encode_data_response(&mut payload, data_resp, limits)?;
        }
        ResponsePayloadV2::DomainError(err) => {
            encode_data_error(&mut payload, err, limits)?;
        }
        ResponsePayloadV2::Redirect(redirect) => {
            encode_route_redirect(&mut payload, redirect, limits)?;
        }
        ResponsePayloadV2::Topology(snapshot) => {
            encode_topology_snapshot(&mut payload, snapshot, limits)?;
        }
        ResponsePayloadV2::ShardScan(page) => {
            encode_shard_scan_page(&mut payload, page, limits)?;
        }
    }

    encode_frame_with_version(VERSION_V2, FrameKind::Response, &payload, limits.base)
}

pub fn decode_response_v2(frame: &[u8], limits: CodecLimitsV2) -> Result<ResponseV2, CodecError> {
    let payload = checked_payload_v2(frame, FrameKind::Response, limits.base)?;
    let mut cursor = Cursor::new(payload);
    let request_id = cursor.u64()?;
    if request_id == 0 {
        return Err(CodecError::ZeroRequestId);
    }
    let status = Status::try_from_v2(cursor.u16()?)?;
    let resp_flags = cursor.u16()?;
    if resp_flags != 0 {
        return Err(CodecError::InvalidResponseFlags(resp_flags));
    }
    let payload_kind = cursor.u8()?;
    let decoded_payload = match payload_kind {
        RESP_PAYLOAD_EMPTY => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::Empty
        }
        RESP_PAYLOAD_DATA => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::Data(decode_data_response(&mut cursor, limits)?)
        }
        RESP_PAYLOAD_DOMAIN_ERROR => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::DomainError(decode_data_error(&mut cursor, limits)?)
        }
        RESP_PAYLOAD_REDIRECT => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::Redirect(decode_route_redirect(&mut cursor, limits)?)
        }
        RESP_PAYLOAD_TOPOLOGY => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::Topology(decode_topology_snapshot(&mut cursor, limits)?)
        }
        RESP_PAYLOAD_SHARD_SCAN => {
            validate_status_payload_kind(status, payload_kind)?;
            ResponsePayloadV2::ShardScan(decode_shard_scan_page(&mut cursor, limits)?)
        }
        other => return Err(CodecError::InvalidPayloadKind(other)),
    };
    cursor.finish()?;
    Ok(ResponseV2 {
        request_id,
        status,
        payload: decoded_payload,
    })
}

fn payload_kind_of(payload: &ResponsePayloadV2) -> u8 {
    match payload {
        ResponsePayloadV2::Empty => RESP_PAYLOAD_EMPTY,
        ResponsePayloadV2::Data(_) => RESP_PAYLOAD_DATA,
        ResponsePayloadV2::DomainError(_) => RESP_PAYLOAD_DOMAIN_ERROR,
        ResponsePayloadV2::Redirect(_) => RESP_PAYLOAD_REDIRECT,
        ResponsePayloadV2::Topology(_) => RESP_PAYLOAD_TOPOLOGY,
        ResponsePayloadV2::ShardScan(_) => RESP_PAYLOAD_SHARD_SCAN,
    }
}

fn validate_status_payload_kind(status: Status, payload_kind: u8) -> Result<(), CodecError> {
    let valid = match status {
        Status::Ok => matches!(
            payload_kind,
            RESP_PAYLOAD_DATA | RESP_PAYLOAD_TOPOLOGY | RESP_PAYLOAD_SHARD_SCAN
        ),
        Status::NotFound => matches!(payload_kind, RESP_PAYLOAD_EMPTY | RESP_PAYLOAD_DATA),
        Status::StaleRouteOrNotOwner => {
            matches!(payload_kind, RESP_PAYLOAD_REDIRECT | RESP_PAYLOAD_EMPTY)
        }
        Status::DomainError => payload_kind == RESP_PAYLOAD_DOMAIN_ERROR,
        Status::WrongShard
        | Status::Overloaded
        | Status::ClosedOrUnavailable
        | Status::MalformedRequest
        | Status::UnsupportedVersion
        | Status::InternalError
        | Status::DuplicateInflightRequestId => payload_kind == RESP_PAYLOAD_EMPTY,
    };
    if !valid {
        return Err(CodecError::InvalidResponseShape(
            "response payload_kind is incompatible with status",
        ));
    }
    Ok(())
}

fn encode_frame(
    kind: FrameKind,
    payload: &[u8],
    limits: CodecLimits,
) -> Result<Vec<u8>, CodecError> {
    encode_frame_with_version(VERSION, kind, payload, limits)
}

fn encode_frame_with_version(
    version: u8,
    kind: FrameKind,
    payload: &[u8],
    limits: CodecLimits,
) -> Result<Vec<u8>, CodecError> {
    let total = FRAME_PREFIX_LEN
        .checked_add(payload.len())
        .ok_or(CodecError::LengthOverflow)?;
    if total > limits.max_frame || payload.len() > u32::MAX as usize {
        return Err(CodecError::FrameTooLarge {
            actual: total,
            max: limits.max_frame,
        });
    }
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&MAGIC.to_be_bytes());
    out.push(version);
    out.push(kind as u8);
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(&0u16.to_be_bytes());
    out.extend_from_slice(payload);
    Ok(out)
}

fn checked_payload(
    frame: &[u8],
    expected: FrameKind,
    limits: CodecLimits,
) -> Result<&[u8], CodecError> {
    let prefix = decode_prefix(frame, limits)?;
    if prefix.kind != expected {
        return Err(CodecError::WrongFrameKind {
            expected,
            actual: prefix.kind,
        });
    }
    let expected_len = FRAME_PREFIX_LEN
        .checked_add(prefix.payload_len as usize)
        .ok_or(CodecError::LengthOverflow)?;
    if frame.len() < expected_len {
        return Err(CodecError::Truncated);
    }
    if frame.len() != expected_len {
        return Err(CodecError::TrailingBytes);
    }
    Ok(&frame[FRAME_PREFIX_LEN..])
}

fn checked_payload_v2(
    frame: &[u8],
    expected: FrameKind,
    limits: CodecLimits,
) -> Result<&[u8], CodecError> {
    let prefix = decode_prefix_versioned(frame, limits)?;
    if prefix.version != VERSION_V2 {
        return Err(CodecError::UnsupportedVersion(prefix.version));
    }
    if prefix.kind != expected {
        return Err(CodecError::WrongFrameKind {
            expected,
            actual: prefix.kind,
        });
    }
    let expected_len = FRAME_PREFIX_LEN
        .checked_add(prefix.payload_len as usize)
        .ok_or(CodecError::LengthOverflow)?;
    if frame.len() < expected_len {
        return Err(CodecError::Truncated);
    }
    if frame.len() != expected_len {
        return Err(CodecError::TrailingBytes);
    }
    Ok(&frame[FRAME_PREFIX_LEN..])
}

fn validate_request_header(request_id: u64, shard_id: u16) -> Result<(), CodecError> {
    if request_id == 0 {
        return Err(CodecError::ZeroRequestId);
    }
    if shard_id > MAX_SHARD_ID {
        return Err(CodecError::InvalidShardId(shard_id));
    }
    Ok(())
}

fn validate_key(key: &[u8], limits: CodecLimits) -> Result<(), CodecError> {
    if key.len() > limits.max_key {
        return Err(CodecError::KeyTooLarge {
            actual: key.len(),
            max: limits.max_key,
        });
    }
    Ok(())
}

fn validate_value(value: &[u8], limits: CodecLimits) -> Result<(), CodecError> {
    if value.len() > limits.max_value {
        return Err(CodecError::ValueTooLarge {
            actual: value.len(),
            max: limits.max_value,
        });
    }
    Ok(())
}

fn validate_lengths(
    key_len: usize,
    value_len: usize,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    if key_len > limits.max_key {
        return Err(CodecError::KeyTooLarge {
            actual: key_len,
            max: limits.max_key,
        });
    }
    if value_len > limits.max_value {
        return Err(CodecError::ValueTooLarge {
            actual: value_len,
            max: limits.max_value,
        });
    }
    Ok(())
}

fn validate_element_count(actual: usize, max: usize) -> Result<(), CodecError> {
    if actual > max {
        return Err(CodecError::ElementCountTooLarge { actual, max });
    }
    Ok(())
}

fn checked_aggregate(
    current: usize,
    key: usize,
    value: usize,
    limits: CodecLimits,
) -> Result<usize, CodecError> {
    let next = current
        .checked_add(key)
        .and_then(|n| n.checked_add(value))
        .ok_or(CodecError::LengthOverflow)?;
    if next > limits.max_batch_payload {
        return Err(CodecError::BatchPayloadTooLarge {
            actual: next,
            max: limits.max_batch_payload,
        });
    }
    Ok(next)
}

fn read_key(cursor: &mut Cursor<'_>, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    let len = cursor.u32()? as usize;
    if len > limits.max_key {
        return Err(CodecError::KeyTooLarge {
            actual: len,
            max: limits.max_key,
        });
    }
    Ok(cursor.bytes(len)?.to_vec())
}

fn read_value_bytes(cursor: &mut Cursor<'_>, limits: CodecLimits) -> Result<Vec<u8>, CodecError> {
    let len = cursor.u32()? as usize;
    if len > limits.max_value {
        return Err(CodecError::ValueTooLarge {
            actual: len,
            max: limits.max_value,
        });
    }
    Ok(cursor.bytes(len)?.to_vec())
}

fn read_utf8(cursor: &mut Cursor<'_>, limits: CodecLimits) -> Result<String, CodecError> {
    let bytes = read_value_bytes(cursor, limits)?;
    String::from_utf8(bytes).map_err(|_| CodecError::InvalidUtf8)
}

fn put_len_u32(out: &mut Vec<u8>, len: usize) -> Result<(), CodecError> {
    let len = u32::try_from(len).map_err(|_| CodecError::LengthOverflow)?;
    out.extend_from_slice(&len.to_be_bytes());
    Ok(())
}

fn put_key(out: &mut Vec<u8>, key: &[u8], limits: CodecLimits) -> Result<(), CodecError> {
    validate_key(key, limits)?;
    put_len_u32(out, key.len())?;
    out.extend_from_slice(key);
    Ok(())
}

fn put_value_bytes(out: &mut Vec<u8>, value: &[u8], limits: CodecLimits) -> Result<(), CodecError> {
    validate_value(value, limits)?;
    put_len_u32(out, value.len())?;
    out.extend_from_slice(value);
    Ok(())
}

fn put_utf8(out: &mut Vec<u8>, text: &str, limits: CodecLimits) -> Result<(), CodecError> {
    put_value_bytes(out, text.as_bytes(), limits)
}

fn put_bool(out: &mut Vec<u8>, value: bool) {
    out.push(u8::from(value));
}

fn read_bool(cursor: &mut Cursor<'_>) -> Result<bool, CodecError> {
    match cursor.u8()? {
        0 => Ok(false),
        1 => Ok(true),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn put_opt_u64(out: &mut Vec<u8>, value: Option<u64>) {
    match value {
        None => out.push(0),
        Some(v) => {
            out.push(1);
            out.extend_from_slice(&v.to_be_bytes());
        }
    }
}

fn read_opt_u64(cursor: &mut Cursor<'_>) -> Result<Option<u64>, CodecError> {
    match cursor.u8()? {
        0 => Ok(None),
        1 => Ok(Some(cursor.u64()?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn put_total_f64(out: &mut Vec<u8>, value: TotalF64) -> Result<(), CodecError> {
    let normalized = TotalF64::new(value.get()).map_err(|_| CodecError::NonFiniteScore)?;
    out.extend_from_slice(&normalized.get().to_bits().to_be_bytes());
    Ok(())
}

fn read_total_f64(cursor: &mut Cursor<'_>) -> Result<TotalF64, CodecError> {
    let bits = cursor.u64()?;
    let raw = f64::from_bits(bits);
    TotalF64::new(raw).map_err(|_| CodecError::NonFiniteScore)
}

fn put_finite_f64(out: &mut Vec<u8>, value: f64) -> Result<(), CodecError> {
    if !value.is_finite() {
        return Err(CodecError::NonFiniteScore);
    }
    let normalized = if value == 0.0 { 0.0_f64 } else { value };
    out.extend_from_slice(&normalized.to_bits().to_be_bytes());
    Ok(())
}

fn read_finite_f64(cursor: &mut Cursor<'_>) -> Result<f64, CodecError> {
    let bits = cursor.u64()?;
    let raw = f64::from_bits(bits);
    if !raw.is_finite() {
        return Err(CodecError::NonFiniteScore);
    }
    Ok(if raw == 0.0 { 0.0_f64 } else { raw })
}

fn encode_set_condition(
    out: &mut Vec<u8>,
    cond: &SetCondition,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    match cond {
        SetCondition::Always => out.push(0),
        SetCondition::IfAbsent => out.push(1),
        SetCondition::IfPresent => out.push(2),
        SetCondition::IfVersion(ver) => {
            out.push(3);
            out.extend_from_slice(&ver.to_be_bytes());
        }
        SetCondition::IfValueEq(val) => {
            out.push(4);
            put_value_bytes(out, val, limits)?;
        }
    }
    Ok(())
}

fn decode_set_condition(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
) -> Result<SetCondition, CodecError> {
    match cursor.u8()? {
        0 => Ok(SetCondition::Always),
        1 => Ok(SetCondition::IfAbsent),
        2 => Ok(SetCondition::IfPresent),
        3 => Ok(SetCondition::IfVersion(cursor.u64()?)),
        4 => Ok(SetCondition::IfValueEq(read_value_bytes(cursor, limits)?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_delete_condition(
    out: &mut Vec<u8>,
    cond: &DeleteCondition,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    match cond {
        DeleteCondition::Always => out.push(0),
        DeleteCondition::IfVersion(ver) => {
            out.push(1);
            out.extend_from_slice(&ver.to_be_bytes());
        }
        DeleteCondition::IfValueEq(val) => {
            out.push(2);
            put_value_bytes(out, val, limits)?;
        }
    }
    Ok(())
}

fn decode_delete_condition(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
) -> Result<DeleteCondition, CodecError> {
    match cursor.u8()? {
        0 => Ok(DeleteCondition::Always),
        1 => Ok(DeleteCondition::IfVersion(cursor.u64()?)),
        2 => Ok(DeleteCondition::IfValueEq(read_value_bytes(
            cursor, limits,
        )?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_ttl_spec(out: &mut Vec<u8>, ttl: TtlSpec) {
    match ttl {
        TtlSpec::Keep => out.push(0),
        TtlSpec::Clear => out.push(1),
        TtlSpec::RelativeMs(ms) => {
            out.push(2);
            out.extend_from_slice(&ms.to_be_bytes());
        }
        TtlSpec::AbsoluteMs(ms) => {
            out.push(3);
            out.extend_from_slice(&ms.to_be_bytes());
        }
    }
}

fn decode_ttl_spec(cursor: &mut Cursor<'_>) -> Result<TtlSpec, CodecError> {
    match cursor.u8()? {
        0 => Ok(TtlSpec::Keep),
        1 => Ok(TtlSpec::Clear),
        2 => Ok(TtlSpec::RelativeMs(cursor.u64()?)),
        3 => Ok(TtlSpec::AbsoluteMs(cursor.u64()?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_zadd_options(out: &mut Vec<u8>, options: ZAddOptions) {
    let mut bits = 0u8;
    if options.nx {
        bits |= ZADD_FLAG_NX;
    }
    if options.xx {
        bits |= ZADD_FLAG_XX;
    }
    if options.gt {
        bits |= ZADD_FLAG_GT;
    }
    if options.lt {
        bits |= ZADD_FLAG_LT;
    }
    if options.ch {
        bits |= ZADD_FLAG_CH;
    }
    out.push(bits);
}

fn decode_zadd_options(cursor: &mut Cursor<'_>) -> Result<ZAddOptions, CodecError> {
    let raw = cursor.u8()?;
    if raw & !ZADD_FLAGS_VALID_MASK != 0 {
        return Err(CodecError::InvalidOperationFlags(raw));
    }
    Ok(ZAddOptions {
        nx: raw & ZADD_FLAG_NX != 0,
        xx: raw & ZADD_FLAG_XX != 0,
        gt: raw & ZADD_FLAG_GT != 0,
        lt: raw & ZADD_FLAG_LT != 0,
        ch: raw & ZADD_FLAG_CH != 0,
    })
}

fn encode_score_bound(out: &mut Vec<u8>, bound: ScoreBound) -> Result<(), CodecError> {
    match bound {
        ScoreBound::Unbounded => out.push(0),
        ScoreBound::Inclusive(score) => {
            out.push(1);
            put_total_f64(out, score)?;
        }
        ScoreBound::Exclusive(score) => {
            out.push(2);
            put_total_f64(out, score)?;
        }
    }
    Ok(())
}

fn decode_score_bound(cursor: &mut Cursor<'_>) -> Result<ScoreBound, CodecError> {
    match cursor.u8()? {
        0 => Ok(ScoreBound::Unbounded),
        1 => Ok(ScoreBound::Inclusive(read_total_f64(cursor)?)),
        2 => Ok(ScoreBound::Exclusive(read_total_f64(cursor)?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_data_command(
    out: &mut Vec<u8>,
    cmd: &DataCommand,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    match cmd {
        DataCommand::Get { key } => {
            out.push(0x01);
            put_key(out, key, limits.base)?;
        }
        DataCommand::GetWithMeta { key } => {
            out.push(0x02);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Inspect { key } => {
            out.push(0x03);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Set {
            key,
            value,
            condition,
            ttl,
            return_prev,
        } => {
            out.push(0x04);
            encode_set_condition(out, condition, limits.base)?;
            encode_ttl_spec(out, *ttl);
            put_bool(out, *return_prev);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, value, limits.base)?;
        }
        DataCommand::GetSet { key, value } => {
            out.push(0x05);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, value, limits.base)?;
        }
        DataCommand::Append { key, suffix } => {
            out.push(0x06);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, suffix, limits.base)?;
        }
        DataCommand::StrLen { key } => {
            out.push(0x07);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Del {
            key,
            condition,
            return_prev,
        } => {
            out.push(0x08);
            encode_delete_condition(out, condition, limits.base)?;
            put_bool(out, *return_prev);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Exists { key } => {
            out.push(0x09);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Type { key } => {
            out.push(0x0A);
            put_key(out, key, limits.base)?;
        }
        DataCommand::GetInt { key } => {
            out.push(0x10);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Incr { key } => {
            out.push(0x11);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Decr { key } => {
            out.push(0x12);
            put_key(out, key, limits.base)?;
        }
        DataCommand::IncrBy { key, delta } => {
            out.push(0x13);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&delta.to_be_bytes());
        }
        DataCommand::DecrBy { key, delta } => {
            out.push(0x14);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&delta.to_be_bytes());
        }
        DataCommand::HSet { key, entries } => {
            out.push(0x20);
            put_key(out, key, limits.base)?;
            validate_element_count(entries.len(), limits.max_command_elements)?;
            put_len_u32(out, entries.len())?;
            for (field, val) in entries {
                put_value_bytes(out, field, limits.base)?;
                put_value_bytes(out, val, limits.base)?;
            }
        }
        DataCommand::HGet { key, field } => {
            out.push(0x21);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, field, limits.base)?;
        }
        DataCommand::HmGet { key, fields } => {
            out.push(0x22);
            put_key(out, key, limits.base)?;
            validate_element_count(fields.len(), limits.max_command_elements)?;
            put_len_u32(out, fields.len())?;
            for field in fields {
                put_value_bytes(out, field, limits.base)?;
            }
        }
        DataCommand::HDel { key, fields } => {
            out.push(0x23);
            put_key(out, key, limits.base)?;
            validate_element_count(fields.len(), limits.max_command_elements)?;
            put_len_u32(out, fields.len())?;
            for field in fields {
                put_value_bytes(out, field, limits.base)?;
            }
        }
        DataCommand::HGetAll { key } => {
            out.push(0x24);
            put_key(out, key, limits.base)?;
        }
        DataCommand::HLen { key } => {
            out.push(0x25);
            put_key(out, key, limits.base)?;
        }
        DataCommand::HExists { key, field } => {
            out.push(0x26);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, field, limits.base)?;
        }
        DataCommand::HIncrBy { key, field, delta } => {
            out.push(0x27);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, field, limits.base)?;
            out.extend_from_slice(&delta.to_be_bytes());
        }
        DataCommand::LPush { key, values } => {
            out.push(0x30);
            put_key(out, key, limits.base)?;
            validate_element_count(values.len(), limits.max_command_elements)?;
            put_len_u32(out, values.len())?;
            for val in values {
                put_value_bytes(out, val, limits.base)?;
            }
        }
        DataCommand::RPush { key, values } => {
            out.push(0x31);
            put_key(out, key, limits.base)?;
            validate_element_count(values.len(), limits.max_command_elements)?;
            put_len_u32(out, values.len())?;
            for val in values {
                put_value_bytes(out, val, limits.base)?;
            }
        }
        DataCommand::LPop { key, count } => {
            out.push(0x32);
            put_key(out, key, limits.base)?;
            put_len_u32(out, *count)?;
        }
        DataCommand::RPop { key, count } => {
            out.push(0x33);
            put_key(out, key, limits.base)?;
            put_len_u32(out, *count)?;
        }
        DataCommand::LIndex { key, index } => {
            out.push(0x34);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&index.to_be_bytes());
        }
        DataCommand::LRange { key, start, stop } => {
            out.push(0x35);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&start.to_be_bytes());
            out.extend_from_slice(&stop.to_be_bytes());
        }
        DataCommand::LLen { key } => {
            out.push(0x36);
            put_key(out, key, limits.base)?;
        }
        DataCommand::SAdd { key, members } => {
            out.push(0x40);
            put_key(out, key, limits.base)?;
            validate_element_count(members.len(), limits.max_command_elements)?;
            put_len_u32(out, members.len())?;
            for member in members {
                put_value_bytes(out, member, limits.base)?;
            }
        }
        DataCommand::SRem { key, members } => {
            out.push(0x41);
            put_key(out, key, limits.base)?;
            validate_element_count(members.len(), limits.max_command_elements)?;
            put_len_u32(out, members.len())?;
            for member in members {
                put_value_bytes(out, member, limits.base)?;
            }
        }
        DataCommand::SIsMember { key, member } => {
            out.push(0x42);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, member, limits.base)?;
        }
        DataCommand::SMembers { key } => {
            out.push(0x43);
            put_key(out, key, limits.base)?;
        }
        DataCommand::SCard { key } => {
            out.push(0x44);
            put_key(out, key, limits.base)?;
        }
        DataCommand::ZAdd {
            key,
            options,
            items,
        } => {
            out.push(0x50);
            put_key(out, key, limits.base)?;
            encode_zadd_options(out, *options);
            validate_element_count(items.len(), limits.max_command_elements)?;
            put_len_u32(out, items.len())?;
            for (score, member) in items {
                put_total_f64(out, *score)?;
                put_value_bytes(out, member, limits.base)?;
            }
        }
        DataCommand::ZIncrBy { key, delta, member } => {
            out.push(0x51);
            put_key(out, key, limits.base)?;
            put_finite_f64(out, *delta)?;
            put_value_bytes(out, member, limits.base)?;
        }
        DataCommand::ZRem { key, members } => {
            out.push(0x52);
            put_key(out, key, limits.base)?;
            validate_element_count(members.len(), limits.max_command_elements)?;
            put_len_u32(out, members.len())?;
            for member in members {
                put_value_bytes(out, member, limits.base)?;
            }
        }
        DataCommand::ZScore { key, member } => {
            out.push(0x53);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, member, limits.base)?;
        }
        DataCommand::ZRank { key, member } => {
            out.push(0x54);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, member, limits.base)?;
        }
        DataCommand::ZRevRank { key, member } => {
            out.push(0x55);
            put_key(out, key, limits.base)?;
            put_value_bytes(out, member, limits.base)?;
        }
        DataCommand::ZRange { key, start, stop } => {
            out.push(0x56);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&start.to_be_bytes());
            out.extend_from_slice(&stop.to_be_bytes());
        }
        DataCommand::ZRevRange { key, start, stop } => {
            out.push(0x57);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&start.to_be_bytes());
            out.extend_from_slice(&stop.to_be_bytes());
        }
        DataCommand::ZRangeByScore {
            key,
            min,
            max,
            offset,
            count,
        } => {
            out.push(0x58);
            put_key(out, key, limits.base)?;
            encode_score_bound(out, *min)?;
            encode_score_bound(out, *max)?;
            let offset_u64 = u64::try_from(*offset).map_err(|_| CodecError::LengthOverflow)?;
            out.extend_from_slice(&offset_u64.to_be_bytes());
            let count_u64 = count
                .map(|c| u64::try_from(c).map_err(|_| CodecError::LengthOverflow))
                .transpose()?;
            put_opt_u64(out, count_u64);
        }
        DataCommand::ZRevRangeByScore {
            key,
            max,
            min,
            offset,
            count,
        } => {
            out.push(0x59);
            put_key(out, key, limits.base)?;
            encode_score_bound(out, *max)?;
            encode_score_bound(out, *min)?;
            let offset_u64 = u64::try_from(*offset).map_err(|_| CodecError::LengthOverflow)?;
            out.extend_from_slice(&offset_u64.to_be_bytes());
            let count_u64 = count
                .map(|c| u64::try_from(c).map_err(|_| CodecError::LengthOverflow))
                .transpose()?;
            put_opt_u64(out, count_u64);
        }
        DataCommand::ZCard { key } => {
            out.push(0x5A);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Expire { key, seconds } => {
            out.push(0x60);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&seconds.to_be_bytes());
        }
        DataCommand::PExpire { key, milliseconds } => {
            out.push(0x61);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&milliseconds.to_be_bytes());
        }
        DataCommand::ExpireAt { key, unix_seconds } => {
            out.push(0x62);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&unix_seconds.to_be_bytes());
        }
        DataCommand::PExpireAt { key, unix_ms } => {
            out.push(0x63);
            put_key(out, key, limits.base)?;
            out.extend_from_slice(&unix_ms.to_be_bytes());
        }
        DataCommand::Persist { key } => {
            out.push(0x64);
            put_key(out, key, limits.base)?;
        }
        DataCommand::Ttl { key } => {
            out.push(0x65);
            put_key(out, key, limits.base)?;
        }
        DataCommand::PTtl { key } => {
            out.push(0x66);
            put_key(out, key, limits.base)?;
        }
    }
    Ok(())
}

fn decode_data_command(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<DataCommand, CodecError> {
    let opcode = cursor.u8()?;
    match opcode {
        0x01 => Ok(DataCommand::Get {
            key: read_key(cursor, limits.base)?,
        }),
        0x02 => Ok(DataCommand::GetWithMeta {
            key: read_key(cursor, limits.base)?,
        }),
        0x03 => Ok(DataCommand::Inspect {
            key: read_key(cursor, limits.base)?,
        }),
        0x04 => {
            let condition = decode_set_condition(cursor, limits.base)?;
            let ttl = decode_ttl_spec(cursor)?;
            let return_prev = read_bool(cursor)?;
            let key = read_key(cursor, limits.base)?;
            let value = read_value_bytes(cursor, limits.base)?;
            Ok(DataCommand::Set {
                key,
                value,
                condition,
                ttl,
                return_prev,
            })
        }
        0x05 => Ok(DataCommand::GetSet {
            key: read_key(cursor, limits.base)?,
            value: read_value_bytes(cursor, limits.base)?,
        }),
        0x06 => Ok(DataCommand::Append {
            key: read_key(cursor, limits.base)?,
            suffix: read_value_bytes(cursor, limits.base)?,
        }),
        0x07 => Ok(DataCommand::StrLen {
            key: read_key(cursor, limits.base)?,
        }),
        0x08 => {
            let condition = decode_delete_condition(cursor, limits.base)?;
            let return_prev = read_bool(cursor)?;
            let key = read_key(cursor, limits.base)?;
            Ok(DataCommand::Del {
                key,
                condition,
                return_prev,
            })
        }
        0x09 => Ok(DataCommand::Exists {
            key: read_key(cursor, limits.base)?,
        }),
        0x0A => Ok(DataCommand::Type {
            key: read_key(cursor, limits.base)?,
        }),
        0x10 => Ok(DataCommand::GetInt {
            key: read_key(cursor, limits.base)?,
        }),
        0x11 => Ok(DataCommand::Incr {
            key: read_key(cursor, limits.base)?,
        }),
        0x12 => Ok(DataCommand::Decr {
            key: read_key(cursor, limits.base)?,
        }),
        0x13 => Ok(DataCommand::IncrBy {
            key: read_key(cursor, limits.base)?,
            delta: cursor.i64()?,
        }),
        0x14 => Ok(DataCommand::DecrBy {
            key: read_key(cursor, limits.base)?,
            delta: cursor.i64()?,
        }),
        0x20 => {
            let key = read_key(cursor, limits.base)?;
            let count = cursor.u32()? as usize;
            validate_element_count(count, limits.max_command_elements)?;
            let mut entries = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let field = read_value_bytes(cursor, limits.base)?;
                let value = read_value_bytes(cursor, limits.base)?;
                entries.push((field, value));
            }
            Ok(DataCommand::HSet { key, entries })
        }
        0x21 => Ok(DataCommand::HGet {
            key: read_key(cursor, limits.base)?,
            field: read_value_bytes(cursor, limits.base)?,
        }),
        0x22 => Ok(DataCommand::HmGet {
            key: read_key(cursor, limits.base)?,
            fields: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x23 => Ok(DataCommand::HDel {
            key: read_key(cursor, limits.base)?,
            fields: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x24 => Ok(DataCommand::HGetAll {
            key: read_key(cursor, limits.base)?,
        }),
        0x25 => Ok(DataCommand::HLen {
            key: read_key(cursor, limits.base)?,
        }),
        0x26 => Ok(DataCommand::HExists {
            key: read_key(cursor, limits.base)?,
            field: read_value_bytes(cursor, limits.base)?,
        }),
        0x27 => Ok(DataCommand::HIncrBy {
            key: read_key(cursor, limits.base)?,
            field: read_value_bytes(cursor, limits.base)?,
            delta: cursor.i64()?,
        }),
        0x30 => Ok(DataCommand::LPush {
            key: read_key(cursor, limits.base)?,
            values: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x31 => Ok(DataCommand::RPush {
            key: read_key(cursor, limits.base)?,
            values: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x32 => Ok(DataCommand::LPop {
            key: read_key(cursor, limits.base)?,
            count: cursor.u32()? as usize,
        }),
        0x33 => Ok(DataCommand::RPop {
            key: read_key(cursor, limits.base)?,
            count: cursor.u32()? as usize,
        }),
        0x34 => Ok(DataCommand::LIndex {
            key: read_key(cursor, limits.base)?,
            index: cursor.i64()?,
        }),
        0x35 => Ok(DataCommand::LRange {
            key: read_key(cursor, limits.base)?,
            start: cursor.i64()?,
            stop: cursor.i64()?,
        }),
        0x36 => Ok(DataCommand::LLen {
            key: read_key(cursor, limits.base)?,
        }),
        0x40 => Ok(DataCommand::SAdd {
            key: read_key(cursor, limits.base)?,
            members: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x41 => Ok(DataCommand::SRem {
            key: read_key(cursor, limits.base)?,
            members: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x42 => Ok(DataCommand::SIsMember {
            key: read_key(cursor, limits.base)?,
            member: read_value_bytes(cursor, limits.base)?,
        }),
        0x43 => Ok(DataCommand::SMembers {
            key: read_key(cursor, limits.base)?,
        }),
        0x44 => Ok(DataCommand::SCard {
            key: read_key(cursor, limits.base)?,
        }),
        0x50 => {
            let key = read_key(cursor, limits.base)?;
            let options = decode_zadd_options(cursor)?;
            let count = cursor.u32()? as usize;
            validate_element_count(count, limits.max_command_elements)?;
            let mut items = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let score = read_total_f64(cursor)?;
                let member = read_value_bytes(cursor, limits.base)?;
                items.push((score, member));
            }
            Ok(DataCommand::ZAdd {
                key,
                options,
                items,
            })
        }
        0x51 => Ok(DataCommand::ZIncrBy {
            key: read_key(cursor, limits.base)?,
            delta: read_finite_f64(cursor)?,
            member: read_value_bytes(cursor, limits.base)?,
        }),
        0x52 => Ok(DataCommand::ZRem {
            key: read_key(cursor, limits.base)?,
            members: read_value_vec(cursor, limits.base, limits.max_command_elements)?,
        }),
        0x53 => Ok(DataCommand::ZScore {
            key: read_key(cursor, limits.base)?,
            member: read_value_bytes(cursor, limits.base)?,
        }),
        0x54 => Ok(DataCommand::ZRank {
            key: read_key(cursor, limits.base)?,
            member: read_value_bytes(cursor, limits.base)?,
        }),
        0x55 => Ok(DataCommand::ZRevRank {
            key: read_key(cursor, limits.base)?,
            member: read_value_bytes(cursor, limits.base)?,
        }),
        0x56 => Ok(DataCommand::ZRange {
            key: read_key(cursor, limits.base)?,
            start: cursor.i64()?,
            stop: cursor.i64()?,
        }),
        0x57 => Ok(DataCommand::ZRevRange {
            key: read_key(cursor, limits.base)?,
            start: cursor.i64()?,
            stop: cursor.i64()?,
        }),
        0x58 => {
            let key = read_key(cursor, limits.base)?;
            let min = decode_score_bound(cursor)?;
            let max = decode_score_bound(cursor)?;
            let offset = usize::try_from(cursor.u64()?).map_err(|_| CodecError::LengthOverflow)?;
            let count = read_opt_u64(cursor)?
                .map(|c| usize::try_from(c).map_err(|_| CodecError::LengthOverflow))
                .transpose()?;
            Ok(DataCommand::ZRangeByScore {
                key,
                min,
                max,
                offset,
                count,
            })
        }
        0x59 => {
            let key = read_key(cursor, limits.base)?;
            let max = decode_score_bound(cursor)?;
            let min = decode_score_bound(cursor)?;
            let offset = usize::try_from(cursor.u64()?).map_err(|_| CodecError::LengthOverflow)?;
            let count = read_opt_u64(cursor)?
                .map(|c| usize::try_from(c).map_err(|_| CodecError::LengthOverflow))
                .transpose()?;
            Ok(DataCommand::ZRevRangeByScore {
                key,
                max,
                min,
                offset,
                count,
            })
        }
        0x5A => Ok(DataCommand::ZCard {
            key: read_key(cursor, limits.base)?,
        }),
        0x60 => Ok(DataCommand::Expire {
            key: read_key(cursor, limits.base)?,
            seconds: cursor.i64()?,
        }),
        0x61 => Ok(DataCommand::PExpire {
            key: read_key(cursor, limits.base)?,
            milliseconds: cursor.i64()?,
        }),
        0x62 => Ok(DataCommand::ExpireAt {
            key: read_key(cursor, limits.base)?,
            unix_seconds: cursor.i64()?,
        }),
        0x63 => Ok(DataCommand::PExpireAt {
            key: read_key(cursor, limits.base)?,
            unix_ms: cursor.i64()?,
        }),
        0x64 => Ok(DataCommand::Persist {
            key: read_key(cursor, limits.base)?,
        }),
        0x65 => Ok(DataCommand::Ttl {
            key: read_key(cursor, limits.base)?,
        }),
        0x66 => Ok(DataCommand::PTtl {
            key: read_key(cursor, limits.base)?,
        }),
        other => Err(CodecError::InvalidOperation(other)),
    }
}

fn read_value_vec(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
    max_elements: usize,
) -> Result<Vec<Vec<u8>>, CodecError> {
    let count = cursor.u32()? as usize;
    validate_element_count(count, max_elements)?;
    let mut items = Vec::with_capacity(count.min(cursor.remaining().len()));
    for _ in 0..count {
        items.push(read_value_bytes(cursor, limits)?);
    }
    Ok(items)
}

fn encode_value_type(out: &mut Vec<u8>, ty: ValueType) {
    let tag = match ty {
        ValueType::Bytes => 0,
        ValueType::Int64 => 1,
        ValueType::Hash => 2,
        ValueType::List => 3,
        ValueType::Set => 4,
        ValueType::ZSet => 5,
    };
    out.push(tag);
}

fn decode_value_type(cursor: &mut Cursor<'_>) -> Result<ValueType, CodecError> {
    match cursor.u8()? {
        0 => Ok(ValueType::Bytes),
        1 => Ok(ValueType::Int64),
        2 => Ok(ValueType::Hash),
        3 => Ok(ValueType::List),
        4 => Ok(ValueType::Set),
        5 => Ok(ValueType::ZSet),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_data_value(
    out: &mut Vec<u8>,
    value: &DataValue,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    match value {
        DataValue::Bytes(bytes) => {
            out.push(0);
            put_value_bytes(out, bytes, limits.base)?;
        }
        DataValue::Int64(n) => {
            out.push(1);
            out.extend_from_slice(&n.to_be_bytes());
        }
        DataValue::Hash(map) => {
            if map.is_empty() {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::Hash must be non-empty",
                ));
            }
            validate_element_count(map.len(), limits.max_response_elements)?;
            out.push(2);
            put_len_u32(out, map.len())?;
            for (field, val) in map {
                put_value_bytes(out, field, limits.base)?;
                put_value_bytes(out, val, limits.base)?;
            }
        }
        DataValue::List(list) => {
            if list.is_empty() {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::List must be non-empty",
                ));
            }
            validate_element_count(list.len(), limits.max_response_elements)?;
            out.push(3);
            put_len_u32(out, list.len())?;
            for elem in list {
                put_value_bytes(out, elem, limits.base)?;
            }
        }
        DataValue::Set(set) => {
            if set.is_empty() {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::Set must be non-empty",
                ));
            }
            validate_element_count(set.len(), limits.max_response_elements)?;
            out.push(4);
            put_len_u32(out, set.len())?;
            for member in set {
                put_value_bytes(out, member, limits.base)?;
            }
        }
        DataValue::ZSet(zset) => {
            if zset.is_empty() {
                return Err(CodecError::InvalidZSetInvariant);
            }
            validate_element_count(zset.len(), limits.max_response_elements)?;
            out.push(5);
            put_len_u32(out, zset.len())?;
            for (member, score) in zset.range(0, -1) {
                put_value_bytes(out, &member, limits.base)?;
                put_total_f64(out, score)?;
            }
        }
    }
    Ok(())
}

fn decode_data_value(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<DataValue, CodecError> {
    match cursor.u8()? {
        0 => Ok(DataValue::Bytes(read_value_bytes(cursor, limits.base)?)),
        1 => Ok(DataValue::Int64(cursor.i64()?)),
        2 => {
            let count = cursor.u32()? as usize;
            if count == 0 {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::Hash must be non-empty",
                ));
            }
            validate_element_count(count, limits.max_response_elements)?;
            let mut map = BTreeMap::new();
            for _ in 0..count {
                let field = read_value_bytes(cursor, limits.base)?;
                let value = read_value_bytes(cursor, limits.base)?;
                if map.insert(field, value).is_some() {
                    return Err(CodecError::InvalidCollectionInvariant(
                        "duplicate field in DataValue::Hash",
                    ));
                }
            }
            Ok(DataValue::Hash(map))
        }
        3 => {
            let count = cursor.u32()? as usize;
            if count == 0 {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::List must be non-empty",
                ));
            }
            validate_element_count(count, limits.max_response_elements)?;
            let mut list = VecDeque::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                list.push_back(read_value_bytes(cursor, limits.base)?);
            }
            Ok(DataValue::List(list))
        }
        4 => {
            let count = cursor.u32()? as usize;
            if count == 0 {
                return Err(CodecError::InvalidCollectionInvariant(
                    "DataValue::Set must be non-empty",
                ));
            }
            validate_element_count(count, limits.max_response_elements)?;
            let mut set = BTreeSet::new();
            for _ in 0..count {
                let member = read_value_bytes(cursor, limits.base)?;
                if !set.insert(member) {
                    return Err(CodecError::InvalidCollectionInvariant(
                        "duplicate member in DataValue::Set",
                    ));
                }
            }
            Ok(DataValue::Set(set))
        }
        5 => {
            let count = cursor.u32()? as usize;
            if count == 0 {
                return Err(CodecError::InvalidZSetInvariant);
            }
            validate_element_count(count, limits.max_response_elements)?;
            let mut items = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let member = read_value_bytes(cursor, limits.base)?;
                let score = read_total_f64(cursor)?;
                items.push((score, member));
            }
            let zset = build_sorted_set_checked(items, count)?;
            Ok(DataValue::ZSet(zset))
        }
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn build_sorted_set_checked(
    items: Vec<(TotalF64, Vec<u8>)>,
    expected_len: usize,
) -> Result<SortedSet, CodecError> {
    let mut sd = ShardData::with_limits(DataModelLimits {
        max_key_bytes: 1,
        max_value_bytes: usize::MAX,
        max_command_elements: usize::MAX,
        max_collection_elements: usize::MAX,
        ..DataModelLimits::default()
    });
    sd.apply_command(
        0,
        None,
        DataCommand::ZAdd {
            key: vec![0],
            options: ZAddOptions::default(),
            items,
        },
    )
    .map_err(|_| CodecError::InvalidZSetInvariant)?;
    let Some(EntryRecord {
        value: DataValue::ZSet(zset),
        ..
    }) = sd.entries.remove(&[0u8][..])
    else {
        return Err(CodecError::InvalidZSetInvariant);
    };
    if zset.len() != expected_len {
        return Err(CodecError::InvalidZSetInvariant);
    }
    Ok(zset)
}

fn encode_bytes_meta_view(
    out: &mut Vec<u8>,
    meta: &BytesMetaView,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    put_value_bytes(out, &meta.value, limits)?;
    out.extend_from_slice(&meta.version.to_be_bytes());
    put_opt_u64(out, meta.expires_at_ms);
    Ok(())
}

fn decode_bytes_meta_view(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
) -> Result<BytesMetaView, CodecError> {
    let value = read_value_bytes(cursor, limits)?;
    let version = cursor.u64()?;
    let expires_at_ms = read_opt_u64(cursor)?;
    Ok(BytesMetaView {
        value,
        version,
        expires_at_ms,
    })
}

fn encode_entry_record(
    out: &mut Vec<u8>,
    entry: &EntryRecord,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    encode_data_value(out, &entry.value, limits)?;
    out.extend_from_slice(&entry.version.to_be_bytes());
    put_opt_u64(out, entry.expires_at_ms);
    Ok(())
}

fn decode_entry_record(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<EntryRecord, CodecError> {
    let value = decode_data_value(cursor, limits)?;
    let version = cursor.u64()?;
    let expires_at_ms = read_opt_u64(cursor)?;
    Ok(EntryRecord {
        value,
        version,
        expires_at_ms,
    })
}

fn encode_mutation_result(
    out: &mut Vec<u8>,
    res: &MutationResult,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    put_bool(out, res.applied);
    out.extend_from_slice(&res.version.to_be_bytes());
    match &res.prev_value {
        None => out.push(0),
        Some(val) => {
            out.push(1);
            encode_data_value(out, val, limits)?;
        }
    }
    Ok(())
}

fn decode_mutation_result(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<MutationResult, CodecError> {
    let applied = read_bool(cursor)?;
    let version = cursor.u64()?;
    let prev_value = match cursor.u8()? {
        0 => None,
        1 => Some(decode_data_value(cursor, limits)?),
        other => return Err(CodecError::InvalidTag(other)),
    };
    Ok(MutationResult {
        applied,
        version,
        prev_value,
    })
}

fn encode_data_response(
    out: &mut Vec<u8>,
    resp: &DataResponse,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    match resp {
        DataResponse::OptBytes(opt) => {
            out.push(0x01);
            match opt {
                None => out.push(0),
                Some(bytes) => {
                    out.push(1);
                    put_value_bytes(out, bytes, limits.base)?;
                }
            }
        }
        DataResponse::BytesWithMeta(opt) => {
            out.push(0x02);
            match opt {
                None => out.push(0),
                Some(meta) => {
                    out.push(1);
                    encode_bytes_meta_view(out, meta, limits.base)?;
                }
            }
        }
        DataResponse::Entry(opt) => {
            out.push(0x03);
            match opt {
                None => out.push(0),
                Some(entry) => {
                    out.push(1);
                    encode_entry_record(out, entry, limits)?;
                }
            }
        }
        DataResponse::Mutation(res) => {
            out.push(0x04);
            encode_mutation_result(out, res, limits)?;
        }
        DataResponse::PrevValue(opt) => {
            out.push(0x05);
            match opt {
                None => out.push(0),
                Some(val) => {
                    out.push(1);
                    encode_data_value(out, val, limits)?;
                }
            }
        }
        DataResponse::Uint(v) => {
            out.push(0x06);
            out.extend_from_slice(&v.to_be_bytes());
        }
        DataResponse::OptUint(opt) => {
            out.push(0x07);
            put_opt_u64(out, *opt);
        }
        DataResponse::Int(v) => {
            out.push(0x08);
            out.extend_from_slice(&v.to_be_bytes());
        }
        DataResponse::OptInt(opt) => {
            out.push(0x09);
            match opt {
                None => out.push(0),
                Some(v) => {
                    out.push(1);
                    out.extend_from_slice(&v.to_be_bytes());
                }
            }
        }
        DataResponse::Bool(v) => {
            out.push(0x0A);
            put_bool(out, *v);
        }
        DataResponse::OptType(opt) => {
            out.push(0x0B);
            match opt {
                None => out.push(0),
                Some(ty) => {
                    out.push(1);
                    encode_value_type(out, *ty);
                }
            }
        }
        DataResponse::OptBytesList(list) => {
            out.push(0x0C);
            validate_element_count(list.len(), limits.max_response_elements)?;
            put_len_u32(out, list.len())?;
            for item in list {
                match item {
                    None => out.push(0),
                    Some(bytes) => {
                        out.push(1);
                        put_value_bytes(out, bytes, limits.base)?;
                    }
                }
            }
        }
        DataResponse::BytesList(list) => {
            out.push(0x0D);
            validate_element_count(list.len(), limits.max_response_elements)?;
            put_len_u32(out, list.len())?;
            for item in list {
                put_value_bytes(out, item, limits.base)?;
            }
        }
        DataResponse::FieldValues(entries) => {
            out.push(0x0E);
            validate_element_count(entries.len(), limits.max_response_elements)?;
            put_len_u32(out, entries.len())?;
            for (field, val) in entries {
                put_value_bytes(out, field, limits.base)?;
                put_value_bytes(out, val, limits.base)?;
            }
        }
        DataResponse::Score(score) => {
            out.push(0x0F);
            put_total_f64(out, *score)?;
        }
        DataResponse::OptScore(opt) => {
            out.push(0x10);
            match opt {
                None => out.push(0),
                Some(score) => {
                    out.push(1);
                    put_total_f64(out, *score)?;
                }
            }
        }
        DataResponse::ScoredMembers(items) => {
            out.push(0x11);
            validate_element_count(items.len(), limits.max_response_elements)?;
            put_len_u32(out, items.len())?;
            for (member, score) in items {
                put_value_bytes(out, member, limits.base)?;
                put_total_f64(out, *score)?;
            }
        }
    }
    Ok(())
}

fn decode_data_response(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<DataResponse, CodecError> {
    match cursor.u8()? {
        0x01 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(read_value_bytes(cursor, limits.base)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::OptBytes(opt))
        }
        0x02 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(decode_bytes_meta_view(cursor, limits.base)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::BytesWithMeta(opt))
        }
        0x03 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(decode_entry_record(cursor, limits)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::Entry(opt))
        }
        0x04 => Ok(DataResponse::Mutation(decode_mutation_result(
            cursor, limits,
        )?)),
        0x05 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(decode_data_value(cursor, limits)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::PrevValue(opt))
        }
        0x06 => Ok(DataResponse::Uint(cursor.u64()?)),
        0x07 => Ok(DataResponse::OptUint(read_opt_u64(cursor)?)),
        0x08 => Ok(DataResponse::Int(cursor.i64()?)),
        0x09 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(cursor.i64()?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::OptInt(opt))
        }
        0x0A => Ok(DataResponse::Bool(read_bool(cursor)?)),
        0x0B => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(decode_value_type(cursor)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::OptType(opt))
        }
        0x0C => {
            let count = cursor.u32()? as usize;
            validate_element_count(count, limits.max_response_elements)?;
            let mut list = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let item = match cursor.u8()? {
                    0 => None,
                    1 => Some(read_value_bytes(cursor, limits.base)?),
                    other => return Err(CodecError::InvalidTag(other)),
                };
                list.push(item);
            }
            Ok(DataResponse::OptBytesList(list))
        }
        0x0D => Ok(DataResponse::BytesList(read_value_vec(
            cursor,
            limits.base,
            limits.max_response_elements,
        )?)),
        0x0E => {
            let count = cursor.u32()? as usize;
            validate_element_count(count, limits.max_response_elements)?;
            let mut entries = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let field = read_value_bytes(cursor, limits.base)?;
                let value = read_value_bytes(cursor, limits.base)?;
                entries.push((field, value));
            }
            Ok(DataResponse::FieldValues(entries))
        }
        0x0F => Ok(DataResponse::Score(read_total_f64(cursor)?)),
        0x10 => {
            let opt = match cursor.u8()? {
                0 => None,
                1 => Some(read_total_f64(cursor)?),
                other => return Err(CodecError::InvalidTag(other)),
            };
            Ok(DataResponse::OptScore(opt))
        }
        0x11 => {
            let count = cursor.u32()? as usize;
            validate_element_count(count, limits.max_response_elements)?;
            let mut items = Vec::with_capacity(count.min(cursor.remaining().len()));
            for _ in 0..count {
                let member = read_value_bytes(cursor, limits.base)?;
                let score = read_total_f64(cursor)?;
                items.push((member, score));
            }
            Ok(DataResponse::ScoredMembers(items))
        }
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_data_error(
    out: &mut Vec<u8>,
    err: &DataError,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    match err {
        DataError::WrongType => out.push(0x01),
        DataError::IntegerOverflow => out.push(0x02),
        DataError::LimitExceeded(msg) => {
            out.push(0x03);
            put_utf8(out, msg, limits.base)?;
        }
        DataError::InvalidArgument(msg) => {
            out.push(0x04);
            put_utf8(out, msg, limits.base)?;
        }
        DataError::IdempotencyConflict => out.push(0x05),
        DataError::IdempotencyWindowExpired => out.push(0x06),
        DataError::StructuralCorruption(msg) => {
            out.push(0x07);
            put_utf8(out, msg, limits.base)?;
        }
    }
    Ok(())
}

fn decode_data_error(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<DataError, CodecError> {
    match cursor.u8()? {
        0x01 => Ok(DataError::WrongType),
        0x02 => Ok(DataError::IntegerOverflow),
        0x03 => Ok(DataError::LimitExceeded(read_utf8(cursor, limits.base)?)),
        0x04 => Ok(DataError::InvalidArgument(read_utf8(cursor, limits.base)?)),
        0x05 => Ok(DataError::IdempotencyConflict),
        0x06 => Ok(DataError::IdempotencyWindowExpired),
        0x07 => Ok(DataError::StructuralCorruption(read_utf8(
            cursor,
            limits.base,
        )?)),
        other => Err(CodecError::InvalidTag(other)),
    }
}

fn encode_route_redirect(
    out: &mut Vec<u8>,
    redirect: &RouteRedirect,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    if redirect.format_version != ROUTE_REDIRECT_FORMAT_VERSION {
        return Err(CodecError::InvalidResponseShape(
            "unsupported RouteRedirect format_version",
        ));
    }
    out.extend_from_slice(&redirect.format_version.to_be_bytes());
    out.extend_from_slice(&redirect.route_epoch.to_be_bytes());
    put_opt_u64(out, redirect.leader_hint);
    match &redirect.endpoint_hint {
        None => out.push(0),
        Some(endpoint) => {
            out.push(1);
            put_utf8(out, endpoint, limits.base)?;
        }
    }
    Ok(())
}

fn decode_route_redirect(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<RouteRedirect, CodecError> {
    let format_version = cursor.u16()?;
    if format_version != ROUTE_REDIRECT_FORMAT_VERSION {
        return Err(CodecError::InvalidResponseShape(
            "unsupported RouteRedirect format_version",
        ));
    }
    let route_epoch = cursor.u64()?;
    let leader_hint = read_opt_u64(cursor)?;
    let endpoint_hint = match cursor.u8()? {
        0 => None,
        1 => Some(read_utf8(cursor, limits.base)?),
        other => return Err(CodecError::InvalidTag(other)),
    };
    Ok(RouteRedirect {
        format_version,
        route_epoch,
        leader_hint,
        endpoint_hint,
    })
}

fn encode_topology_snapshot(
    out: &mut Vec<u8>,
    snapshot: &TopologySnapshot,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    validate_element_count(snapshot.nodes.len(), limits.max_topology_nodes)?;
    validate_element_count(snapshot.shards.len(), limits.max_topology_shards)?;
    out.extend_from_slice(&snapshot.cluster_id);
    out.extend_from_slice(&snapshot.placement_epoch.to_be_bytes());
    put_len_u32(out, snapshot.nodes.len())?;
    for node in &snapshot.nodes {
        out.extend_from_slice(&node.node_id.to_be_bytes());
        put_utf8(out, &node.data_endpoint, limits.base)?;
        put_utf8(out, &node.failure_domain, limits.base)?;
    }
    put_len_u32(out, snapshot.shards.len())?;
    for shard in &snapshot.shards {
        if shard.shard_id > MAX_SHARD_ID {
            return Err(CodecError::InvalidShardId(shard.shard_id));
        }
        out.extend_from_slice(&shard.shard_id.to_be_bytes());
        for voter in shard.voters {
            out.extend_from_slice(&voter.to_be_bytes());
        }
        out.extend_from_slice(&shard.desired_leader.to_be_bytes());
        put_opt_u64(out, shard.leader_hint);
        out.extend_from_slice(&shard.epoch.to_be_bytes());
    }
    Ok(())
}

fn decode_topology_snapshot(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<TopologySnapshot, CodecError> {
    let cluster_bytes = cursor.bytes(16)?;
    let mut cluster_id = [0u8; 16];
    cluster_id.copy_from_slice(cluster_bytes);
    let placement_epoch = cursor.u64()?;

    let node_count = cursor.u32()? as usize;
    validate_element_count(node_count, limits.max_topology_nodes)?;
    let mut nodes = Vec::with_capacity(node_count.min(cursor.remaining().len()));
    for _ in 0..node_count {
        let node_id = cursor.u64()?;
        let data_endpoint = read_utf8(cursor, limits.base)?;
        let failure_domain = read_utf8(cursor, limits.base)?;
        nodes.push(TopologyNodeInfo {
            node_id,
            data_endpoint,
            failure_domain,
        });
    }

    let shard_count = cursor.u32()? as usize;
    validate_element_count(shard_count, limits.max_topology_shards)?;
    let mut shards = Vec::with_capacity(shard_count.min(cursor.remaining().len()));
    for _ in 0..shard_count {
        let shard_id = cursor.u16()?;
        if shard_id > MAX_SHARD_ID {
            return Err(CodecError::InvalidShardId(shard_id));
        }
        let voters = [cursor.u64()?, cursor.u64()?, cursor.u64()?];
        let desired_leader = cursor.u64()?;
        let leader_hint = read_opt_u64(cursor)?;
        let epoch = cursor.u64()?;
        shards.push(TopologyShardInfo {
            shard_id,
            voters,
            desired_leader,
            leader_hint,
            epoch,
        });
    }

    Ok(TopologySnapshot {
        cluster_id,
        placement_epoch,
        nodes,
        shards,
    })
}

fn operation_of(body: &RequestBody) -> Operation {
    match body {
        RequestBody::Get { .. } => Operation::Get,
        RequestBody::Set { .. } => Operation::Set,
        RequestBody::Delete { .. } => Operation::Delete,
        RequestBody::Batch { .. } => Operation::Batch,
    }
}

struct Cursor<'a> {
    input: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, pos: 0 }
    }

    fn bytes(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        let end = self
            .pos
            .checked_add(len)
            .ok_or(CodecError::LengthOverflow)?;
        if end > self.input.len() {
            return Err(CodecError::Truncated);
        }
        let out = &self.input[self.pos..end];
        self.pos = end;
        Ok(out)
    }

    fn u8(&mut self) -> Result<u8, CodecError> {
        Ok(self.bytes(1)?[0])
    }

    fn u16(&mut self) -> Result<u16, CodecError> {
        let b = self.bytes(2)?;
        Ok(u16::from_be_bytes([b[0], b[1]]))
    }

    fn u32(&mut self) -> Result<u32, CodecError> {
        let b = self.bytes(4)?;
        Ok(u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
    }

    fn u64(&mut self) -> Result<u64, CodecError> {
        let b = self.bytes(8)?;
        Ok(u64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn i64(&mut self) -> Result<i64, CodecError> {
        let b = self.bytes(8)?;
        Ok(i64::from_be_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }

    fn remaining(&self) -> &'a [u8] {
        &self.input[self.pos..]
    }

    fn finish(&self) -> Result<(), CodecError> {
        if self.pos == self.input.len() {
            Ok(())
        } else {
            Err(CodecError::TrailingBytes)
        }
    }
}

pub fn validate_shard_scan_query(
    token: Option<IdempotencyToken>,
    query: &ShardScanQuery,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    if token.is_some() {
        return Err(CodecError::InvalidRequestShape(
            "ShardScan must not carry an idempotency token",
        ));
    }
    if query.limit == 0 {
        return Err(CodecError::InvalidRequestShape(
            "ShardScan limit must be >= 1",
        ));
    }
    validate_element_count(query.limit as usize, limits.max_command_elements)?;
    validate_key(&query.start_key, limits.base)?;
    if let Some(end) = &query.end_key {
        validate_key(end, limits.base)?;
    }
    if let Some(prefix) = &query.prefix {
        validate_key(prefix, limits.base)?;
    }
    Ok(())
}

fn encode_opt_key(
    out: &mut Vec<u8>,
    value: &Option<Vec<u8>>,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    match value {
        None => put_bool(out, false),
        Some(key) => {
            put_bool(out, true);
            put_key(out, key, limits)?;
        }
    }
    Ok(())
}

fn read_opt_key(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
) -> Result<Option<Vec<u8>>, CodecError> {
    if read_bool(cursor)? {
        Ok(Some(read_key(cursor, limits)?))
    } else {
        Ok(None)
    }
}

fn encode_opt_value_bytes(
    out: &mut Vec<u8>,
    value: &Option<Vec<u8>>,
    limits: CodecLimits,
) -> Result<(), CodecError> {
    match value {
        None => put_bool(out, false),
        Some(bytes) => {
            put_bool(out, true);
            put_value_bytes(out, bytes, limits)?;
        }
    }
    Ok(())
}

fn read_opt_value_bytes(
    cursor: &mut Cursor<'_>,
    limits: CodecLimits,
) -> Result<Option<Vec<u8>>, CodecError> {
    if read_bool(cursor)? {
        Ok(Some(read_value_bytes(cursor, limits)?))
    } else {
        Ok(None)
    }
}

fn encode_shard_scan_query(
    out: &mut Vec<u8>,
    query: &ShardScanQuery,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    put_key(out, &query.start_key, limits.base)?;
    encode_opt_key(out, &query.end_key, limits.base)?;
    encode_opt_key(out, &query.prefix, limits.base)?;
    out.extend_from_slice(&query.limit.to_be_bytes());
    put_bool(out, query.include_values);
    Ok(())
}

fn decode_shard_scan_query(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<ShardScanQuery, CodecError> {
    let start_key = read_key(cursor, limits.base)?;
    let end_key = read_opt_key(cursor, limits.base)?;
    let prefix = read_opt_key(cursor, limits.base)?;
    let limit = cursor.u32()?;
    let include_values = read_bool(cursor)?;
    let query = ShardScanQuery {
        start_key,
        end_key,
        prefix,
        limit,
        include_values,
    };
    validate_shard_scan_query(None, &query, limits)?;
    Ok(query)
}

fn encode_shard_scan_page(
    out: &mut Vec<u8>,
    page: &ShardScanPage,
    limits: CodecLimitsV2,
) -> Result<(), CodecError> {
    validate_element_count(page.entries.len(), limits.max_response_elements)?;
    put_len_u32(out, page.entries.len())?;
    let mut prev_key: Option<&[u8]> = None;
    for entry in &page.entries {
        if let Some(prev) = prev_key {
            if entry.key.as_slice() <= prev {
                return Err(CodecError::InvalidResponseShape(
                    "ShardScan entries must be strictly ascending",
                ));
            }
        }
        put_key(out, &entry.key, limits.base)?;
        encode_value_type(out, entry.value_type);
        out.extend_from_slice(&entry.version.to_be_bytes());
        encode_opt_value_bytes(out, &entry.value, limits.base)?;
        prev_key = Some(&entry.key);
    }
    if let Some(next) = &page.next_start_key {
        validate_key(next, limits.base)?;
        if let Some(prev) = prev_key {
            if next.as_slice() <= prev {
                return Err(CodecError::InvalidResponseShape(
                    "ShardScan next_start_key must be strictly greater than last entry key",
                ));
            }
        }
    }
    encode_opt_key(out, &page.next_start_key, limits.base)?;
    Ok(())
}

fn decode_shard_scan_page(
    cursor: &mut Cursor<'_>,
    limits: CodecLimitsV2,
) -> Result<ShardScanPage, CodecError> {
    let count = cursor.u32()? as usize;
    validate_element_count(count, limits.max_response_elements)?;
    let mut entries = Vec::with_capacity(count.min(4096));
    let mut prev_key: Option<Vec<u8>> = None;
    for _ in 0..count {
        let key = read_key(cursor, limits.base)?;
        if let Some(ref prev) = prev_key {
            if key.as_slice() <= prev.as_slice() {
                return Err(CodecError::InvalidResponseShape(
                    "ShardScan entries must be strictly ascending",
                ));
            }
        }
        let value_type = decode_value_type(cursor)?;
        let version = cursor.u64()?;
        let value = read_opt_value_bytes(cursor, limits.base)?;
        prev_key = Some(key.clone());
        entries.push(ShardScanEntry {
            key,
            value_type,
            version,
            value,
        });
    }
    let next_start_key = read_opt_key(cursor, limits.base)?;
    if let (Some(ref next), Some(ref prev)) = (&next_start_key, &prev_key) {
        if next.as_slice() <= prev.as_slice() {
            return Err(CodecError::InvalidResponseShape(
                "ShardScan next_start_key must be strictly greater than last entry key",
            ));
        }
    }
    Ok(ShardScanPage {
        entries,
        next_start_key,
    })
}

/// Exclusive upper bound for raw byte prefix scan.
/// Returns `None` (`+∞`) when `prefix` is empty or consists solely of `0xFF`.
pub fn prefix_exclusive_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    if prefix.is_empty() {
        return None;
    }
    for i in (0..prefix.len()).rev() {
        if prefix[i] < 0xFF {
            let mut upper = prefix[..=i].to_vec();
            upper[i] += 1;
            return Some(upper);
        }
    }
    None
}

/// Compute effective half-open byte range `[effective_start .. effective_end)`
/// intersecting `[start_key .. end_key)` with `prefix`. Returns `None` when the
/// effective range is empty (`effective_start >= effective_end`).
pub fn compute_effective_scan_range(
    start_key: &[u8],
    end_key: Option<&[u8]>,
    prefix: Option<&[u8]>,
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    let prefix_upper = prefix.and_then(prefix_exclusive_upper_bound);
    let effective_start = match prefix {
        Some(p) if p > start_key => p.to_vec(),
        _ => start_key.to_vec(),
    };
    let effective_end = match (end_key, prefix_upper) {
        (Some(e), Some(pu)) => Some(if e <= pu.as_slice() {
            e.to_vec()
        } else {
            pu
        }),
        (Some(e), None) => Some(e.to_vec()),
        (None, Some(pu)) => Some(pu),
        (None, None) => None,
    };
    if effective_end
        .as_ref()
        .is_some_and(|e| effective_start.as_slice() >= e.as_slice())
    {
        return None;
    }
    Some((effective_start, effective_end))
}

#[inline]
pub fn max_scan_payload_bytes(limits: CodecLimitsV2) -> usize {
    limits.base.max_frame.saturating_sub(256)
}

fn encode_scan_value_bytes(value: &DataValue) -> Vec<u8> {
    match value {
        DataValue::Bytes(b) => b.clone(),
        DataValue::Int64(n) => n.to_string().into_bytes(),
        other => bincode::serialize(other).unwrap_or_default(),
    }
}

fn scan_entry_wire_bytes(key_len: usize, value_len: Option<usize>) -> usize {
    // key(4 + key_len) + value_type(1) + version(8) + opt_val(1 + optional 4 + val_len)
    4usize
        .saturating_add(key_len)
        .saturating_add(1 + 8 + 1)
        .saturating_add(value_len.map_or(0, |vl| 4usize.saturating_add(vl)))
}

fn push_scan_entry_budgeted(
    entries: &mut Vec<ShardScanEntry>,
    used_bytes: &mut usize,
    budget: usize,
    limit: usize,
    key: &[u8],
    value_type: ValueType,
    version: u64,
    value: Option<Vec<u8>>,
) -> Result<bool, CodecError> {
    if entries.len() >= limit {
        return Ok(false);
    }
    let val_len = value.as_ref().map(|v| v.len());
    let entry_bytes = scan_entry_wire_bytes(key.len(), val_len);
    let cursor_reserve = 1usize.saturating_add(4).saturating_add(key.len());
    let projected = used_bytes
        .saturating_add(entry_bytes)
        .saturating_add(cursor_reserve);
    if projected > budget {
        if entries.is_empty() {
            return Err(CodecError::ValueTooLarge {
                actual: projected,
                max: budget,
            });
        }
        return Ok(false);
    }
    *used_bytes = used_bytes.saturating_add(entry_bytes);
    entries.push(ShardScanEntry {
        key: key.to_vec(),
        value_type,
        version,
        value,
    });
    Ok(true)
}

/// Shared bounded, TTL-filtered, frame-budgeted range scan over [`ShardData`].
pub fn scan_shard_data_at(
    data: &ShardData,
    as_of_ts_ms: u64,
    query: &ShardScanQuery,
    limits: CodecLimitsV2,
) -> Result<ShardScanPage, CodecError> {
    validate_shard_scan_query(None, query, limits)?;
    let Some((effective_start, effective_end)) =
        compute_effective_scan_range(&query.start_key, query.end_key.as_deref(), query.prefix.as_deref())
    else {
        return Ok(ShardScanPage {
            entries: Vec::new(),
            next_start_key: None,
        });
    };
    let end_bound = match effective_end.as_deref() {
        Some(e) => std::ops::Bound::Excluded(e),
        None => std::ops::Bound::Unbounded,
    };
    let limit = query.limit as usize;
    let budget = max_scan_payload_bytes(limits);
    let mut entries = Vec::with_capacity(limit.min(256));
    let mut used_bytes = 4usize; // entry_count u32
    let mut next_start_key = None;

    for (key, record) in data
        .entries
        .range::<[u8], _>((std::ops::Bound::Included(effective_start.as_slice()), end_bound))
    {
        if record.is_expired(as_of_ts_ms) {
            continue;
        }
        let value = if query.include_values {
            Some(encode_scan_value_bytes(&record.value))
        } else {
            None
        };
        if !push_scan_entry_budgeted(
            &mut entries,
            &mut used_bytes,
            budget,
            limit,
            key,
            record.value.value_type(),
            record.version,
            value,
        )? {
            next_start_key = Some(key.clone());
            break;
        }
    }

    Ok(ShardScanPage {
        entries,
        next_start_key,
    })
}

/// Shared scan helper merging `EventualMemoryShard::fast_bytes` with `ShardData::entries`.
pub fn scan_fast_bytes_and_data_at(
    fast_bytes: impl Iterator<Item = (Vec<u8>, u64, Vec<u8>)>,
    data: &ShardData,
    as_of_ts_ms: u64,
    query: &ShardScanQuery,
    limits: CodecLimitsV2,
) -> Result<ShardScanPage, CodecError> {
    validate_shard_scan_query(None, query, limits)?;
    let Some((effective_start, effective_end)) =
        compute_effective_scan_range(&query.start_key, query.end_key.as_deref(), query.prefix.as_deref())
    else {
        return Ok(ShardScanPage {
            entries: Vec::new(),
            next_start_key: None,
        });
    };
    let end_bound = match effective_end.as_deref() {
        Some(e) => std::ops::Bound::Excluded(e),
        None => std::ops::Bound::Unbounded,
    };

    // Merge live entries into a temporary BTreeMap keyed strictly within [effective_start .. effective_end).
    let mut merged: BTreeMap<Vec<u8>, (ValueType, u64, Option<Vec<u8>>)> = BTreeMap::new();
    for (key, record) in data
        .entries
        .range::<[u8], _>((std::ops::Bound::Included(effective_start.as_slice()), end_bound))
    {
        if record.is_expired(as_of_ts_ms) {
            continue;
        }
        let val = query
            .include_values
            .then(|| encode_scan_value_bytes(&record.value));
        merged.insert(key.clone(), (record.value.value_type(), record.version, val));
    }
    for (key, version, bytes) in fast_bytes {
        if key.as_slice() < effective_start.as_slice() {
            continue;
        }
        if effective_end
            .as_deref()
            .is_some_and(|e| key.as_slice() >= e)
        {
            continue;
        }
        let val = query.include_values.then_some(bytes);
        merged.insert(key, (ValueType::Bytes, version, val));
    }

    let limit = query.limit as usize;
    let budget = max_scan_payload_bytes(limits);
    let mut entries = Vec::with_capacity(limit.min(256));
    let mut used_bytes = 4usize;
    let mut next_start_key = None;

    for (key, (value_type, version, value)) in merged {
        if !push_scan_entry_budgeted(
            &mut entries,
            &mut used_bytes,
            budget,
            limit,
            &key,
            value_type,
            version,
            value,
        )? {
            next_start_key = Some(key);
            break;
        }
    }

    Ok(ShardScanPage {
        entries,
        next_start_key,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_limits() -> CodecLimits {
        CodecLimits {
            max_frame: 256,
            max_key: 8,
            max_value: 16,
            max_batch_mutations: 3,
            max_batch_payload: 20,
        }
    }

    fn tiny_limits_v2() -> CodecLimitsV2 {
        CodecLimitsV2 {
            base: CodecLimits {
                max_frame: 1024,
                max_key: 16,
                max_value: 32,
                max_batch_mutations: 3,
                max_batch_payload: 20,
            },
            max_command_elements: 4,
            max_response_elements: 6,
            max_topology_nodes: 3,
            max_topology_shards: 3,
        }
    }

    #[test]
    fn get_golden_vector_is_stable() {
        let request = Request {
            request_id: 0x0102030405060708,
            shard_id: 7,
            body: RequestBody::Get {
                key: vec![0xaa, 0xbb],
            },
        };
        let encoded = encode_request(&request, tiny_limits()).unwrap();
        let expected = vec![
            0x48, 0x4b, 0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12, 0x00, 0x00, 0x01, 0x02,
            0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00, 0x07, 0x01, 0x00, 0x00, 0x00, 0x00, 0x02,
            0xaa, 0xbb,
        ];
        assert_eq!(encoded, expected);
        assert_eq!(decode_request(&encoded, tiny_limits()).unwrap(), request);
    }

    #[test]
    fn request_round_trips_all_operations_with_binary_data() {
        let cases = [
            Request {
                request_id: 1,
                shard_id: 0,
                body: RequestBody::Get { key: vec![0, 0xff] },
            },
            Request {
                request_id: 2,
                shard_id: 1023,
                body: RequestBody::Set {
                    key: vec![1, 2],
                    value: vec![0, 3, 0xff],
                },
            },
            Request {
                request_id: 3,
                shard_id: 4,
                body: RequestBody::Delete { key: vec![9] },
            },
            Request {
                request_id: 4,
                shard_id: 4,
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
        for request in cases {
            let wire = encode_request(&request, tiny_limits()).unwrap();
            assert_eq!(decode_request(&wire, tiny_limits()).unwrap(), request);
        }
    }

    #[test]
    fn response_round_trip_and_status_numbers_are_stable() {
        let response = Response {
            request_id: 9,
            status: Status::WrongShard,
            body: vec![1, 2, 3],
        };
        let wire = encode_response(&response, tiny_limits()).unwrap();
        assert_eq!(wire[3], FrameKind::Response as u8);
        assert_eq!(&wire[20..22], &(Status::WrongShard as u16).to_be_bytes());
        assert_eq!(decode_response(&wire, tiny_limits()).unwrap(), response);
    }

    #[test]
    fn prefix_rejects_bad_magic_version_reserved_and_oversize_before_payload_access() {
        let mut prefix = vec![0x48, 0x4b, 1, 1, 0, 0, 0, 0, 0, 1, 0, 0];
        prefix[0] = 0;
        assert!(matches!(
            decode_prefix(&prefix, tiny_limits()),
            Err(CodecError::BadMagic(_))
        ));
        prefix[0] = 0x48;
        prefix[2] = 2;
        assert_eq!(
            decode_prefix(&prefix, tiny_limits()),
            Err(CodecError::UnsupportedVersion(2))
        );
        prefix[2] = 1;
        prefix[4] = 1;
        assert_eq!(
            decode_prefix(&prefix, tiny_limits()),
            Err(CodecError::ReservedBits)
        );
        prefix[4] = 0;
        prefix[6..10].copy_from_slice(&1000u32.to_be_bytes());
        assert!(matches!(
            decode_prefix(&prefix, tiny_limits()),
            Err(CodecError::FrameTooLarge { .. })
        ));
    }

    #[test]
    fn truncated_and_trailing_frames_are_rejected() {
        let request = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Get { key: vec![1] },
        };
        let wire = encode_request(&request, tiny_limits()).unwrap();
        for len in 0..wire.len() {
            assert!(
                decode_request(&wire[..len], tiny_limits()).is_err(),
                "prefix len {len}"
            );
        }
        let mut extra = wire.clone();
        extra.push(0);
        assert_eq!(
            decode_request(&extra, tiny_limits()),
            Err(CodecError::TrailingBytes)
        );
    }

    #[test]
    fn request_header_and_enum_validation_is_strict() {
        let zero = Request {
            request_id: 0,
            shard_id: 1,
            body: RequestBody::Get { key: vec![1] },
        };
        assert_eq!(
            encode_request(&zero, tiny_limits()),
            Err(CodecError::ZeroRequestId)
        );
        let bad_shard = Request {
            request_id: 1,
            shard_id: 1024,
            body: RequestBody::Get { key: vec![1] },
        };
        assert_eq!(
            encode_request(&bad_shard, tiny_limits()),
            Err(CodecError::InvalidShardId(1024))
        );

        let valid = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Get { key: vec![1] },
        };
        let mut wire = encode_request(&valid, tiny_limits()).unwrap();
        wire[22] = 99;
        assert_eq!(
            decode_request(&wire, tiny_limits()),
            Err(CodecError::InvalidOperation(99))
        );
        wire[22] = 1;
        wire[23] = 1;
        assert_eq!(
            decode_request(&wire, tiny_limits()),
            Err(CodecError::InvalidOperationFlags(1))
        );
    }

    #[test]
    fn key_value_and_batch_bounds_are_enforced() {
        let long_key = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Get { key: vec![0; 9] },
        };
        assert!(matches!(
            encode_request(&long_key, tiny_limits()),
            Err(CodecError::KeyTooLarge { .. })
        ));
        let long_value = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Set {
                key: vec![1],
                value: vec![0; 17],
            },
        };
        assert!(matches!(
            encode_request(&long_value, tiny_limits()),
            Err(CodecError::ValueTooLarge { .. })
        ));
        let too_many = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Batch {
                mutations: vec![Mutation::Delete { key: vec![1] }; 4],
            },
        };
        assert!(matches!(
            encode_request(&too_many, tiny_limits()),
            Err(CodecError::BatchTooLarge { .. })
        ));
        let too_big = Request {
            request_id: 1,
            shard_id: 1,
            body: RequestBody::Batch {
                mutations: vec![Mutation::Set {
                    key: vec![1; 8],
                    value: vec![2; 13],
                }],
            },
        };
        assert!(matches!(
            encode_request(&too_big, tiny_limits()),
            Err(CodecError::BatchPayloadTooLarge { .. })
        ));
    }

    #[test]
    fn malformed_batch_delete_value_and_reserved_byte_are_rejected() {
        let request = Request {
            request_id: 5,
            shard_id: 2,
            body: RequestBody::Batch {
                mutations: vec![Mutation::Delete { key: vec![7] }],
            },
        };
        let mut wire = encode_request(&request, tiny_limits()).unwrap();
        // prefix 12 + common request 12 + count 2; mutation starts at 26.
        wire[27] = 1;
        assert_eq!(
            decode_request(&wire, tiny_limits()),
            Err(CodecError::InvalidMutationReserved(1))
        );
        wire[27] = 0;
        wire[32..36].copy_from_slice(&1u32.to_be_bytes());
        assert_eq!(
            decode_request(&wire, tiny_limits()),
            Err(CodecError::DeleteHasValue)
        );
    }

    #[test]
    fn arbitrary_short_or_corrupted_inputs_never_panic() {
        let limits = tiny_limits();
        let limits_v2 = tiny_limits_v2();
        for len in 0..128usize {
            let mut input = vec![0u8; len];
            for (i, byte) in input.iter_mut().enumerate() {
                *byte = (i as u8).wrapping_mul(37).wrapping_add(len as u8);
            }
            let _ = decode_request(&input, limits);
            let _ = decode_response(&input, limits);
            let _ = decode_prefix(&input, limits);
            let _ = decode_prefix_versioned(&input, limits);
            let _ = decode_request_v2(&input, limits_v2);
            let _ = decode_response_v2(&input, limits_v2);
        }
    }

    // ---- Compact Data Plane v2 unit tests ----

    #[test]
    fn v2_version_constants_and_v1_strict_compatibility() {
        assert_eq!(VERSION, 1);
        assert_eq!(VERSION_V1, 1);
        assert_eq!(VERSION_V2, 2);

        let v1_req = Request {
            request_id: 11,
            shard_id: 3,
            body: RequestBody::Get { key: vec![1, 2] },
        };
        let v1_wire = encode_request(&v1_req, tiny_limits()).unwrap();
        let v1_pref = decode_prefix_versioned(&v1_wire, tiny_limits()).unwrap();
        assert_eq!(
            v1_pref,
            VersionedFramePrefix {
                version: VERSION_V1,
                kind: FrameKind::Request,
                payload_len: 18,
            }
        );
        // v2 decoders reject v1 frames cleanly.
        assert_eq!(
            decode_request_v2(&v1_wire, tiny_limits_v2()),
            Err(CodecError::UnsupportedVersion(1))
        );

        let v2_req = RequestV2 {
            request_id: 11,
            shard_id: 3,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1, 2] }),
        };
        let v2_wire = encode_request_v2(&v2_req, tiny_limits_v2()).unwrap();
        // v1 prefix & request decoders reject v2 frames.
        assert_eq!(
            decode_prefix(&v2_wire, tiny_limits()),
            Err(CodecError::UnsupportedVersion(2))
        );
        assert_eq!(
            decode_request(&v2_wire, tiny_limits()),
            Err(CodecError::UnsupportedVersion(2))
        );
        let v2_pref = decode_prefix_versioned(&v2_wire, tiny_limits()).unwrap();
        assert_eq!(v2_pref.version, VERSION_V2);
        assert_eq!(v2_pref.kind, FrameKind::Request);

        // Version 3 fails on both v1 and versioned prefix parsers.
        let mut v3_wire = v2_wire;
        v3_wire[2] = 3;
        assert_eq!(
            decode_prefix_versioned(&v3_wire, tiny_limits()),
            Err(CodecError::UnsupportedVersion(3))
        );
    }

    #[test]
    fn status_v1_rejects_domain_error_while_v2_accepts_it() {
        assert_eq!(Status::DomainError as u16, 10);
        assert_eq!(Status::try_from_v1(10), Err(CodecError::InvalidStatus(10)));
        assert_eq!(Status::try_from_v2(10), Ok(Status::DomainError));
        assert_eq!(Status::try_from(10), Ok(Status::DomainError));
        assert_eq!(Status::try_from_v2(11), Err(CodecError::InvalidStatus(11)));

        let bad_v1 = Response {
            request_id: 7,
            status: Status::DomainError,
            body: Vec::new(),
        };
        assert_eq!(
            encode_response(&bad_v1, tiny_limits()),
            Err(CodecError::InvalidStatus(10))
        );

        let v2_err_resp = ResponseV2 {
            request_id: 7,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::WrongType),
        };
        let wire = encode_response_v2(&v2_err_resp, tiny_limits_v2()).unwrap();
        assert_eq!(
            decode_response(&wire, tiny_limits()),
            Err(CodecError::UnsupportedVersion(2))
        );

        // Force version=1 on a response frame with status=10 to ensure v1 decode_response rejects status 10.
        let mut forged_v1 = wire;
        forged_v1[2] = VERSION_V1;
        assert_eq!(
            decode_response(&forged_v1, tiny_limits()),
            Err(CodecError::InvalidStatus(10))
        );
    }

    #[test]
    fn v2_golden_vectors_request_and_response() {
        let req = RequestV2 {
            request_id: 0x0102_0304_0506_0708,
            shard_id: 7,
            token: Some(IdempotencyToken {
                client_id: 0x1122_3344_5566_7788,
                seq_no: 9,
            }),
            payload: RequestPayloadV2::Data(DataCommand::Get {
                key: vec![0xaa, 0xbb],
            }),
        };
        let encoded = encode_request_v2(&req, tiny_limits_v2()).unwrap();
        let expected_req = vec![
            0x48, 0x4b, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x24, 0x00, 0x00, 0x01, 0x02,
            0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x00, 0x07, 0x00, 0x01, 0x11, 0x22, 0x33, 0x44,
            0x55, 0x66, 0x77, 0x88, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, 0x01, 0x01,
            0x00, 0x00, 0x00, 0x02, 0xaa, 0xbb,
        ];
        assert_eq!(encoded, expected_req);
        assert_eq!(decode_request_v2(&encoded, tiny_limits_v2()).unwrap(), req);

        let topo_req = RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery {
                min_epoch: Some(42),
            },
        };
        let topo_wire = encode_request_v2(&topo_req, tiny_limits_v2()).unwrap();
        let expected_topo = vec![
            0x48, 0x4b, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x16, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x02, 0x01, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x2a,
        ];
        assert_eq!(topo_wire, expected_topo);
        assert_eq!(
            decode_request_v2(&topo_wire, tiny_limits_v2()).unwrap(),
            topo_req
        );

        let domain_resp = ResponseV2 {
            request_id: 7,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::WrongType),
        };
        let resp_wire = encode_response_v2(&domain_resp, tiny_limits_v2()).unwrap();
        let expected_resp = vec![
            0x48, 0x4b, 0x02, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x0e, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x0a, 0x00, 0x00, 0x02, 0x01,
        ];
        assert_eq!(resp_wire, expected_resp);
        assert_eq!(
            decode_response_v2(&resp_wire, tiny_limits_v2()).unwrap(),
            domain_resp
        );
    }

    #[test]
    fn v2_request_header_and_topology_query_shape_validation() {
        let zero = RequestV2 {
            request_id: 0,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        };
        assert_eq!(
            encode_request_v2(&zero, tiny_limits_v2()),
            Err(CodecError::ZeroRequestId)
        );

        let bad_shard = RequestV2 {
            request_id: 1,
            shard_id: 1024,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::Get { key: vec![1] }),
        };
        assert_eq!(
            encode_request_v2(&bad_shard, tiny_limits_v2()),
            Err(CodecError::InvalidShardId(1024))
        );

        let nonzero_topo = RequestV2 {
            request_id: 1,
            shard_id: 1,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        };
        assert!(matches!(
            encode_request_v2(&nonzero_topo, tiny_limits_v2()),
            Err(CodecError::InvalidRequestShape(_))
        ));

        let tokenized_topo = RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: Some(IdempotencyToken {
                client_id: 1,
                seq_no: 1,
            }),
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        };
        assert!(matches!(
            encode_request_v2(&tokenized_topo, tiny_limits_v2()),
            Err(CodecError::InvalidRequestShape(_))
        ));

        // Flip shard_id on wire for TopologyQuery
        let valid_topo = RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::TopologyQuery { min_epoch: None },
        };
        let mut wire = encode_request_v2(&valid_topo, tiny_limits_v2()).unwrap();
        wire[21] = 5;
        assert!(matches!(
            decode_request_v2(&wire, tiny_limits_v2()),
            Err(CodecError::InvalidRequestShape(_))
        ));
    }

    #[test]
    fn v2_total_f64_rejects_non_finite_and_canonicalizes_neg_zero() {
        let mut neg_zero_cmd = RequestV2 {
            request_id: 1,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: vec![1],
                options: ZAddOptions::default(),
                items: vec![(TotalF64::from_raw_unchecked(-0.0), vec![2])],
            }),
        };
        let wire = encode_request_v2(&neg_zero_cmd, tiny_limits_v2()).unwrap();
        let decoded = decode_request_v2(&wire, tiny_limits_v2()).unwrap();
        match &decoded.payload {
            RequestPayloadV2::Data(DataCommand::ZAdd { items, .. }) => {
                assert_eq!(items[0].0.get().to_bits(), 0.0_f64.to_bits());
            }
            other => panic!("unexpected payload: {other:?}"),
        }

        // Flip score bytes in wire to -0.0 and ensure decode canonicalizes to +0.0.
        let mut wire_neg = wire.clone();
        let score_offset = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1 + 1 + 4;
        wire_neg[score_offset..score_offset + 8].copy_from_slice(&(-0.0_f64).to_be_bytes());
        let decoded_neg = decode_request_v2(&wire_neg, tiny_limits_v2()).unwrap();
        match decoded_neg.payload {
            RequestPayloadV2::Data(DataCommand::ZAdd { items, .. }) => {
                assert_eq!(items[0].0.get().to_bits(), 0.0_f64.to_bits());
                assert!(items[0].0.is_canonical());
            }
            other => panic!("unexpected payload: {other:?}"),
        }

        // Non-finite floats in ZAdd, ScoreBound, ZIncrBy, and DataResponse::Score are rejected.
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let mut bad_wire = wire.clone();
            bad_wire[score_offset..score_offset + 8].copy_from_slice(&bad.to_be_bytes());
            assert_eq!(
                decode_request_v2(&bad_wire, tiny_limits_v2()),
                Err(CodecError::NonFiniteScore)
            );

            neg_zero_cmd.payload = RequestPayloadV2::Data(DataCommand::ZIncrBy {
                key: vec![1],
                delta: bad,
                member: vec![2],
            });
            assert_eq!(
                encode_request_v2(&neg_zero_cmd, tiny_limits_v2()),
                Err(CodecError::NonFiniteScore)
            );

            let bad_resp = ResponseV2 {
                request_id: 2,
                status: Status::Ok,
                payload: ResponsePayloadV2::Data(DataResponse::Score(
                    TotalF64::from_raw_unchecked(bad),
                )),
            };
            assert_eq!(
                encode_response_v2(&bad_resp, tiny_limits_v2()),
                Err(CodecError::NonFiniteScore)
            );
        }

        let zincr = RequestV2 {
            request_id: 3,
            shard_id: 0,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZIncrBy {
                key: vec![1],
                delta: 1.5,
                member: vec![2],
            }),
        };
        let mut zincr_wire = encode_request_v2(&zincr, tiny_limits_v2()).unwrap();
        let delta_offset = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1;
        zincr_wire[delta_offset..delta_offset + 8].copy_from_slice(&f64::NAN.to_be_bytes());
        assert_eq!(
            decode_request_v2(&zincr_wire, tiny_limits_v2()),
            Err(CodecError::NonFiniteScore)
        );
    }

    #[test]
    fn v2_zadd_options_reserved_bits_and_preallocation_bounds() {
        let req = RequestV2 {
            request_id: 9,
            shard_id: 2,
            token: None,
            payload: RequestPayloadV2::Data(DataCommand::ZAdd {
                key: vec![1],
                options: ZAddOptions {
                    nx: true,
                    xx: false,
                    gt: false,
                    lt: false,
                    ch: true,
                },
                items: vec![(TotalF64::new(1.0).unwrap(), vec![2])],
            }),
        };
        let mut wire = encode_request_v2(&req, tiny_limits_v2()).unwrap();
        let opts_offset = FRAME_PREFIX_LEN + 8 + 2 + 2 + 1 + 1 + 4 + 1;
        wire[opts_offset] = 0x20;
        assert_eq!(
            decode_request_v2(&wire, tiny_limits_v2()),
            Err(CodecError::InvalidOperationFlags(0x20))
        );

        // Forge u32::MAX element count inside a small frame: must fail fast with ElementCountTooLarge, no OOM.
        wire[opts_offset] = 0;
        wire[opts_offset + 1..opts_offset + 5].copy_from_slice(&u32::MAX.to_be_bytes());
        assert!(matches!(
            decode_request_v2(&wire, CodecLimitsV2::default()),
            Err(CodecError::ElementCountTooLarge { .. })
        ));
    }

    #[test]
    fn v2_datavalue_non_empty_and_zset_invariants_are_enforced() {
        let empty_hash = ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::Hash(
                BTreeMap::new(),
            )))),
        };
        assert!(matches!(
            encode_response_v2(&empty_hash, tiny_limits_v2()),
            Err(CodecError::InvalidCollectionInvariant(_))
        ));

        let empty_zset = ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(DataResponse::PrevValue(Some(DataValue::ZSet(
                SortedSet::default(),
            )))),
        };
        assert_eq!(
            encode_response_v2(&empty_zset, tiny_limits_v2()),
            Err(CodecError::InvalidZSetInvariant)
        );

        // Construct valid EntryRecord with ZSet and corrupt count to 0 / duplicate member on wire.
        let mut sd = ShardData::new();
        sd.apply_command(
            1,
            None,
            DataCommand::ZAdd {
                key: b"zk".to_vec(),
                options: ZAddOptions::default(),
                items: vec![
                    (TotalF64::new(1.0).unwrap(), b"a".to_vec()),
                    (TotalF64::new(2.0).unwrap(), b"b".to_vec()),
                ],
            },
        )
        .unwrap();
        let entry_resp = sd
            .read(&DataCommand::Inspect {
                key: b"zk".to_vec(),
            })
            .unwrap();
        let resp = ResponseV2 {
            request_id: 88,
            status: Status::Ok,
            payload: ResponsePayloadV2::Data(entry_resp),
        };
        let wire = encode_response_v2(&resp, CodecLimitsV2::default()).unwrap();
        assert_eq!(
            decode_response_v2(&wire, CodecLimitsV2::default()).unwrap(),
            resp
        );

        // Duplicate member in ZSet wire payload (change second member 'b' to 'a').
        // Tail layout: member('b', 1B) + score(8B) + version(8B) + expires_at_ms=None(1B).
        let mut dup_wire = wire.clone();
        let last_b_pos = dup_wire.len() - (1 + 8 + 8 + 1);
        assert_eq!(dup_wire[last_b_pos], b'b');
        dup_wire[last_b_pos] = b'a';
        assert_eq!(
            decode_response_v2(&dup_wire, CodecLimitsV2::default()),
            Err(CodecError::InvalidZSetInvariant)
        );
    }

    #[test]
    fn v2_status_payload_mismatch_and_invalid_utf8_are_rejected() {
        let bad_ok_empty = ResponseV2 {
            request_id: 1,
            status: Status::Ok,
            payload: ResponsePayloadV2::Empty,
        };
        assert!(matches!(
            encode_response_v2(&bad_ok_empty, tiny_limits_v2()),
            Err(CodecError::InvalidResponseShape(_))
        ));

        let bad_wrong_shard = ResponseV2 {
            request_id: 1,
            status: Status::WrongShard,
            payload: ResponsePayloadV2::Data(DataResponse::Bool(true)),
        };
        assert!(matches!(
            encode_response_v2(&bad_wrong_shard, tiny_limits_v2()),
            Err(CodecError::InvalidResponseShape(_))
        ));

        let bad_domain_err = ResponseV2 {
            request_id: 1,
            status: Status::DomainError,
            payload: ResponsePayloadV2::Empty,
        };
        assert!(matches!(
            encode_response_v2(&bad_domain_err, tiny_limits_v2()),
            Err(CodecError::InvalidResponseShape(_))
        ));

        let utf8_err = ResponseV2 {
            request_id: 4,
            status: Status::DomainError,
            payload: ResponsePayloadV2::DomainError(DataError::InvalidArgument("bad".into())),
        };
        let mut wire = encode_response_v2(&utf8_err, tiny_limits_v2()).unwrap();
        let len = wire.len();
        wire[len - 1] = 0xff;
        assert_eq!(
            decode_response_v2(&wire, tiny_limits_v2()),
            Err(CodecError::InvalidUtf8)
        );
    }

    #[test]
    fn shard_scan_wire_roundtrip_and_negative_guards() {
        let limits = CodecLimitsV2 {
            base: CodecLimits {
                max_frame: 512,
                max_key: 16,
                max_value: 64,
                max_batch_mutations: 8,
                max_batch_payload: 128,
            },
            max_command_elements: 10,
            max_response_elements: 4,
            max_topology_nodes: 16,
            max_topology_shards: 16,
        };

        let req = RequestV2 {
            request_id: 42,
            shard_id: 7,
            token: None,
            payload: RequestPayloadV2::ShardScan(ShardScanQuery {
                start_key: b"a".to_vec(),
                end_key: Some(b"z".to_vec()),
                prefix: Some(b"ab".to_vec()),
                limit: 5,
                include_values: true,
            }),
        };
        let wire = encode_request_v2(&req, limits).unwrap();
        assert_eq!(decode_request_v2(&wire, limits).unwrap(), req);

        // Reject token on ShardScan
        let mut bad = req.clone();
        bad.token = Some(IdempotencyToken {
            client_id: 1,
            seq_no: 2,
        });
        assert!(matches!(
            encode_request_v2(&bad, limits),
            Err(CodecError::InvalidRequestShape(_))
        ));
        // Reject shard_id > 1023
        let mut bad = req.clone();
        bad.shard_id = 1024;
        assert_eq!(
            encode_request_v2(&bad, limits),
            Err(CodecError::InvalidShardId(1024))
        );
        // Reject limit == 0 and limit > max_command_elements
        let mut bad = req.clone();
        if let RequestPayloadV2::ShardScan(ref mut q) = bad.payload {
            q.limit = 0;
        }
        assert!(matches!(
            encode_request_v2(&bad, limits),
            Err(CodecError::InvalidRequestShape(_))
        ));
        let mut bad = req.clone();
        if let RequestPayloadV2::ShardScan(ref mut q) = bad.payload {
            q.limit = 11;
        }
        assert!(matches!(
            encode_request_v2(&bad, limits),
            Err(CodecError::ElementCountTooLarge { .. })
        ));
        // Reject oversized prefix/key
        let mut bad = req.clone();
        if let RequestPayloadV2::ShardScan(ref mut q) = bad.payload {
            q.prefix = Some(vec![0u8; 17]);
        }
        assert!(matches!(
            encode_request_v2(&bad, limits),
            Err(CodecError::KeyTooLarge { .. })
        ));
        // Reject invalid include_values byte tag
        let mut bad_wire = wire.clone();
        let last = bad_wire.len() - 1;
        bad_wire[last] = 2;
        assert_eq!(
            decode_request_v2(&bad_wire, limits),
            Err(CodecError::InvalidTag(2))
        );

        // Response round-trip & Status::Ok exclusivity
        let resp = ResponseV2 {
            request_id: 42,
            status: Status::Ok,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: vec![
                    ShardScanEntry {
                        key: b"ab1".to_vec(),
                        value_type: ValueType::Bytes,
                        version: 1,
                        value: Some(b"v1".to_vec()),
                    },
                    ShardScanEntry {
                        key: b"ab2".to_vec(),
                        value_type: ValueType::Int64,
                        version: 2,
                        value: Some(b"99".to_vec()),
                    },
                ],
                next_start_key: Some(b"ab3".to_vec()),
            }),
        };
        let rwire = encode_response_v2(&resp, limits).unwrap();
        assert_eq!(decode_response_v2(&rwire, limits).unwrap(), resp);
        for st in [
            Status::NotFound,
            Status::DomainError,
            Status::WrongShard,
            Status::MalformedRequest,
        ] {
            let bad_r = ResponseV2 {
                request_id: 42,
                status: st,
                payload: resp.payload.clone(),
            };
            assert!(matches!(
                encode_response_v2(&bad_r, limits),
                Err(CodecError::InvalidResponseShape(_))
            ));
        }

        // Reject non-ascending keys and next_start_key <= last_key
        let bad_order = ResponseV2 {
            request_id: 42,
            status: Status::Ok,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: vec![
                    ShardScanEntry {
                        key: b"b".to_vec(),
                        value_type: ValueType::Bytes,
                        version: 1,
                        value: None,
                    },
                    ShardScanEntry {
                        key: b"a".to_vec(),
                        value_type: ValueType::Bytes,
                        version: 2,
                        value: None,
                    },
                ],
                next_start_key: None,
            }),
        };
        assert!(matches!(
            encode_response_v2(&bad_order, limits),
            Err(CodecError::InvalidResponseShape(_))
        ));
        let bad_cursor = ResponseV2 {
            request_id: 42,
            status: Status::Ok,
            payload: ResponsePayloadV2::ShardScan(ShardScanPage {
                entries: vec![ShardScanEntry {
                    key: b"m".to_vec(),
                    value_type: ValueType::Bytes,
                    version: 1,
                    value: None,
                }],
                next_start_key: Some(b"m".to_vec()),
            }),
        };
        assert!(matches!(
            encode_response_v2(&bad_cursor, limits),
            Err(CodecError::InvalidResponseShape(_))
        ));
    }

    #[test]
    fn shard_scan_prefix_ff_empty_ttl_and_frame_budget() {
        assert_eq!(prefix_exclusive_upper_bound(b""), None);
        assert_eq!(prefix_exclusive_upper_bound(&[0xFF, 0xFF]), None);
        assert_eq!(
            prefix_exclusive_upper_bound(&[0x12, 0xFF]),
            Some(vec![0x13])
        );
        assert_eq!(
            prefix_exclusive_upper_bound(&[0x01, 0x02]),
            Some(vec![0x01, 0x03])
        );
        assert_eq!(
            compute_effective_scan_range(b"z", Some(b"a"), None),
            None
        );
        assert_eq!(
            compute_effective_scan_range(b"b", Some(b"b"), None),
            None
        );
        assert_eq!(
            compute_effective_scan_range(b"a", Some(b"ab"), Some(b"ac")),
            None
        );

        let mut data = ShardData::default();
        for (k, v, exp) in [
            (vec![0xFE, 0x01], vec![b'a'; 40], None),
            (vec![0xFE, 0x02], vec![b'b'; 40], Some(100)),
            (vec![0xFF, 0xFE], vec![b'c'; 40], None),
            (vec![0xFF, 0xFF], vec![b'd'; 40], None),
        ] {
            data.entries.insert(
                k,
                EntryRecord {
                    value: DataValue::Bytes(v),
                    version: 1,
                    expires_at_ms: exp,
                },
            );
        }

        // Tight frame budget: 350 - 256 = 94 bytes payload budget -> forces 1 entry per page!
        let tight = CodecLimitsV2 {
            base: CodecLimits {
                max_frame: 350,
                max_key: 16,
                max_value: 64,
                max_batch_mutations: 8,
                max_batch_payload: 128,
            },
            max_command_elements: 100,
            max_response_elements: 100,
            max_topology_nodes: 16,
            max_topology_shards: 16,
        };
        let q1 = ShardScanQuery {
            start_key: vec![],
            end_key: None,
            prefix: None,
            limit: 10,
            include_values: true,
        };
        let p1 = scan_shard_data_at(&data, 100, &q1, tight).unwrap();
        assert_eq!(p1.entries.len(), 1);
        assert_eq!(p1.entries[0].key, vec![0xFE, 0x01]);
        // [0xFE, 0x02] expired at ts=100 == exp -> skipped!
        assert_eq!(p1.next_start_key, Some(vec![0xFF, 0xFE]));

        let q2 = ShardScanQuery {
            start_key: p1.next_start_key.unwrap(),
            ..q1.clone()
        };
        let p2 = scan_shard_data_at(&data, 100, &q2, tight).unwrap();
        assert_eq!(p2.entries.len(), 1);
        assert_eq!(p2.entries[0].key, vec![0xFF, 0xFE]);
        assert_eq!(p2.next_start_key, Some(vec![0xFF, 0xFF]));

        let q3 = ShardScanQuery {
            start_key: p2.next_start_key.unwrap(),
            ..q1
        };
        let p3 = scan_shard_data_at(&data, 100, &q3, tight).unwrap();
        assert_eq!(p3.entries.len(), 1);
        assert_eq!(p3.entries[0].key, vec![0xFF, 0xFF]);
        assert_eq!(p3.next_start_key, None);
    }
}
