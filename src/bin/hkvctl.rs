use std::fmt;
use std::io::{self, BufRead, IsTerminal, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{compiler_fence, Ordering};
use std::sync::Arc;
use std::time::Duration;

use clap::{ArgAction, Parser, Subcommand, ValueEnum};
use homekv::client::{ClientConfig, HomeKvClient, IdempotencyMode, RetryPolicy};
use homekv::data_model::{DataValue, ValueType};
use homekv::security::{
    extract_endpoint_host, set_tcp_nodelay, validate_handshake_timeout_ms, RedactedToken,
    TlsClientConfig, TlsClientConnector, TlsClientTransport, DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS,
};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tonic::transport::Channel;

#[allow(dead_code, clippy::all)]
mod homekv_v1 {
    tonic::include_proto!("homekv.v1");
}

use homekv_v1::home_kv_service_client::HomeKvServiceClient;
use homekv_v1::{
    AdminDrainRequest, AdminReloadTlsRequest, AdminShardRequest, AdminStatusRequest,
    AdminTransferLeaderRequest, GetMetricsRequest, GetMetricsResponse,
};

const DEFAULT_HOST: &str = "127.0.0.1";
const DEFAULT_PORT: u16 = 20003;
const DEFAULT_TIMEOUT_MS: u64 = 5_000;
const MAX_HTTP_RESPONSE_BYTES: usize = 4 * 1024 * 1024;
const AUTH_TOKEN_ENV: &str = "HOMEKV_AUTH_TOKEN";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, ValueEnum)]
enum IdempotencyArg {
    #[default]
    Default,
    AllWrites,
    Disabled,
}

impl From<IdempotencyArg> for IdempotencyMode {
    fn from(value: IdempotencyArg) -> Self {
        match value {
            IdempotencyArg::Default => IdempotencyMode::DefaultNonIdempotent,
            IdempotencyArg::AllWrites => IdempotencyMode::AllWrites,
            IdempotencyArg::Disabled => IdempotencyMode::Disabled,
        }
    }
}

#[derive(Clone)]
struct ClientSecurity {
    connector: Option<Arc<TlsClientConnector>>,
    server_name: Option<String>,
    auth_token: Option<RedactedToken>,
    handshake_timeout: Duration,
}

impl fmt::Debug for ClientSecurity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientSecurity")
            .field("tls_enabled", &self.connector.is_some())
            .field("server_name", &self.server_name)
            .field("auth_token", &self.auth_token.as_ref().map(|_| "<redacted>"))
            .field("handshake_timeout", &self.handshake_timeout)
            .finish()
    }
}

impl ClientSecurity {
    #[cfg(test)]
    fn plain(timeout_ms: u64) -> Self {
        Self {
            connector: None,
            server_name: None,
            auth_token: None,
            handshake_timeout: Duration::from_millis(timeout_ms.max(1)),
        }
    }

    fn uses_custom_transport(&self) -> bool {
        self.connector.is_some() || self.auth_token.is_some()
    }
}

#[derive(Clone, Debug)]
struct OutputOpts {
    hex: bool,
    json: bool,
    timeout_ms: u64,
    metrics_addr: Option<String>,
    grpc_addr: Option<String>,
    security: ClientSecurity,
}

#[derive(Parser, Debug)]
#[command(
    name = "hkvctl",
    version,
    about = "HomeKV v1.0.0 CLI & REPL over Compact Data Plane v2",
    disable_help_flag = true
)]
struct Args {
    /// Custom --help flag so -h stays reserved for --host without conflicting with clap help.
    #[arg(long = "help", action = ArgAction::Help, global = true, help = "Print help")]
    help: Option<bool>,

    /// Server host for Compact Data Plane v2.
    #[arg(short = 'h', long, global = true, default_value = DEFAULT_HOST)]
    host: String,

    /// Server port for Compact Data Plane v2.
    #[arg(short = 'p', long, global = true, default_value_t = DEFAULT_PORT)]
    port: u16,

    /// Comma-separated Compact Data Plane v2 seed endpoints (overrides --host/--port).
    #[arg(long, global = true)]
    endpoints: Option<String>,

    /// Per-request timeout in milliseconds.
    #[arg(long = "timeout-ms", global = true, default_value_t = DEFAULT_TIMEOUT_MS)]
    timeout_ms: u64,

    /// Client idempotency token policy.
    #[arg(long, value_enum, global = true, default_value_t = IdempotencyArg::Default)]
    idempotency: IdempotencyArg,

    /// Accept 0x-prefixed hex inputs and render all binary outputs as 0x<hex>.
    #[arg(long, global = true)]
    hex: bool,

    /// Emit structured JSON output.
    #[arg(long, global = true)]
    json: bool,

    /// Optional HTTP(S) observability address (<host:port>) for /healthz, /readyz, and /metrics.
    #[arg(long = "metrics-addr", global = true)]
    metrics_addr: Option<String>,

    /// Optional homekv.v1 gRPC address (<host:port>) for GetMetrics and admin RPCs (plaintext only; tonic TLS is not compiled in).
    #[arg(long = "grpc-addr", global = true)]
    grpc_addr: Option<String>,

    /// Client PEM certificate path for mutual TLS (must be paired with --tls-key and --tls-ca-cert).
    #[arg(long = "tls-cert", alias = "tls_cert", global = true)]
    tls_cert: Option<PathBuf>,

    /// Client PEM private key path for mutual TLS (must be paired with --tls-cert and --tls-ca-cert).
    #[arg(long = "tls-key", alias = "tls_key", global = true)]
    tls_key: Option<PathBuf>,

    /// PEM CA certificate bundle to verify the server TLS certificate.
    #[arg(long = "tls-ca-cert", alias = "tls_ca_cert", global = true)]
    tls_ca_cert: Option<PathBuf>,

    /// Handshake timeout in milliseconds for TLS and `"HSAU"` v1 auth preamble (`1..=60000`).
    #[arg(
        long = "tls-handshake-timeout-ms",
        alias = "tls_handshake_timeout_ms",
        global = true,
        default_value_t = DEFAULT_TLS_HANDSHAKE_TIMEOUT_MS
    )]
    tls_handshake_timeout_ms: u64,

    /// Optional TLS ServerName override for certificate hostname verification.
    #[arg(long = "tls-server-name", alias = "tls_server_name", global = true)]
    tls_server_name: Option<String>,

    /// Path to file containing a single bearer token (or set HOMEKV_AUTH_TOKEN env var; never passed on CLI argv).
    #[arg(long = "auth-token-file", alias = "auth_tokens_file", global = true)]
    auth_token_file: Option<PathBuf>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Parser, Debug)]
#[command(name = "hkvctl", no_binary_name = true, disable_help_flag = true)]
struct ReplArgs {
    #[arg(long = "help", action = ArgAction::Help, global = true, help = "Print help")]
    help: Option<bool>,

    #[arg(long, global = true)]
    hex: bool,

    #[arg(long, global = true)]
    json: bool,

    #[arg(long = "timeout-ms", global = true)]
    timeout_ms: Option<u64>,

    #[arg(long = "metrics-addr", global = true)]
    metrics_addr: Option<String>,

    #[arg(long = "grpc-addr", global = true)]
    grpc_addr: Option<String>,

    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    /// Get one or more string/binary keys.
    #[command(disable_help_flag = true)]
    Get {
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Get a key together with version and expiration metadata.
    #[command(name = "get-meta", disable_help_flag = true)]
    GetMeta { key: String },
    /// Inspect any key's full entry record (type, version, TTL, value).
    #[command(disable_help_flag = true)]
    Inspect { key: String },
    /// Set key=value pairs or positional <key> <value>.
    #[command(disable_help_flag = true)]
    Set {
        /// Only set if key does not exist.
        #[arg(long, alias = "if-absent")]
        nx: bool,
        /// Only set if key already exists.
        #[arg(long, alias = "if-present")]
        xx: bool,
        /// Only set if current version equals this value.
        #[arg(long = "if-version")]
        if_version: Option<u64>,
        /// Only set if current bytes value equals this value.
        #[arg(long = "if-value-eq")]
        if_value_eq: Option<String>,
        /// Relative TTL in milliseconds.
        #[arg(long = "ttl-ms")]
        ttl_ms: Option<u64>,
        /// Preserve any existing TTL.
        #[arg(long = "keep-ttl")]
        keep_ttl: bool,
        /// Clear any existing TTL.
        #[arg(long = "clear-ttl")]
        clear_ttl: bool,
        /// Return the previous value if one existed.
        #[arg(long = "return-prev")]
        return_prev: bool,
        /// Either one or more key=value pairs (preserving '=' inside value), or <key> <value>.
        #[arg(required = true, allow_negative_numbers = true)]
        args: Vec<String>,
    },
    /// Delete one or more keys (with optional CAS guard).
    #[command(disable_help_flag = true)]
    Del {
        /// Only delete if current version equals this value.
        #[arg(long = "if-version")]
        if_version: Option<u64>,
        /// Only delete if current bytes value equals this value.
        #[arg(long = "if-value-eq")]
        if_value_eq: Option<String>,
        /// Return the previous value if one existed.
        #[arg(long = "return-prev")]
        return_prev: bool,
        #[arg(required = true)]
        keys: Vec<String>,
    },
    /// Check whether a key exists.
    #[command(disable_help_flag = true)]
    Exists { key: String },
    /// Ordered range scan over Compact Data Plane v2 (single shard or global k-way merge).
    #[command(disable_help_flag = true)]
    Scan {
        /// Inclusive start key (defaults to empty bytes).
        #[arg(long, default_value = "")]
        start: String,
        /// Exclusive end key.
        #[arg(long)]
        end: Option<String>,
        /// Key prefix filter (raw lexicographical bytes).
        #[arg(long)]
        prefix: Option<String>,
        /// Resume cursor key (must not conflict with --start).
        #[arg(long)]
        cursor: Option<String>,
        /// Maximum entries to return (1..=10000).
        #[arg(long, default_value_t = 100)]
        limit: u32,
        /// Include entry values in the response.
        #[arg(long = "with-values")]
        with_values: bool,
        /// Restrict scan to a single logical shard (0..=1023).
        #[arg(long = "shard-id")]
        shard_id: Option<u16>,
    },
    /// Get remaining TTL in seconds (or milliseconds with --ms).
    #[command(disable_help_flag = true)]
    Ttl {
        key: String,
        #[arg(long)]
        ms: bool,
    },
    /// Set key expiration in seconds (or milliseconds with --ms).
    #[command(disable_help_flag = true)]
    Expire {
        key: String,
        #[arg(allow_negative_numbers = true)]
        ttl: i64,
        #[arg(long)]
        ms: bool,
    },
    /// Remove expiration from a key.
    #[command(disable_help_flag = true)]
    Persist { key: String },
    /// Atomically increment an Int64 counter (default delta: 1).
    #[command(disable_help_flag = true)]
    Incr {
        key: String,
        #[arg(allow_negative_numbers = true)]
        delta: Option<i64>,
    },
    /// Atomically decrement an Int64 counter (default delta: 1).
    #[command(disable_help_flag = true)]
    Decr {
        key: String,
        #[arg(allow_negative_numbers = true)]
        delta: Option<i64>,
    },
    /// Set one or more hash fields (<field=value...> or <field> <value>).
    #[command(disable_help_flag = true)]
    Hset {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        args: Vec<String>,
    },
    /// Get a hash field value.
    #[command(disable_help_flag = true)]
    Hget { key: String, field: String },
    /// Delete one or more hash fields.
    #[command(disable_help_flag = true)]
    Hdel {
        key: String,
        #[arg(required = true)]
        fields: Vec<String>,
    },
    /// Get all field/value pairs of a hash.
    #[command(disable_help_flag = true)]
    Hgetall { key: String },
    /// Get the number of fields in a hash.
    #[command(disable_help_flag = true)]
    Hlen { key: String },
    /// Increment an integer hash field by delta.
    #[command(disable_help_flag = true)]
    Hincrby {
        key: String,
        field: String,
        #[arg(allow_negative_numbers = true)]
        delta: i64,
    },
    /// Prepend values to a list.
    #[command(disable_help_flag = true)]
    Lpush {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        values: Vec<String>,
    },
    /// Append values to a list.
    #[command(disable_help_flag = true)]
    Rpush {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        values: Vec<String>,
    },
    /// Pop element(s) from the head of a list.
    #[command(disable_help_flag = true)]
    Lpop { key: String, count: Option<usize> },
    /// Pop element(s) from the tail of a list.
    #[command(disable_help_flag = true)]
    Rpop { key: String, count: Option<usize> },
    /// Get a range of elements from a list (supports negative indices).
    #[command(disable_help_flag = true)]
    Lrange {
        key: String,
        #[arg(allow_negative_numbers = true)]
        start: i64,
        #[arg(allow_negative_numbers = true)]
        stop: i64,
    },
    /// Get the length of a list.
    #[command(disable_help_flag = true)]
    Llen { key: String },
    /// Add one or more members to a set.
    #[command(disable_help_flag = true)]
    Sadd {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        members: Vec<String>,
    },
    /// Remove one or more members from a set.
    #[command(disable_help_flag = true)]
    Srem {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        members: Vec<String>,
    },
    /// List all members of a set.
    #[command(disable_help_flag = true)]
    Smembers { key: String },
    /// Check whether a member belongs to a set.
    #[command(disable_help_flag = true)]
    Sismember { key: String, member: String },
    /// Get the cardinality of a set.
    #[command(disable_help_flag = true)]
    Scard { key: String },
    /// Add one or more <score> <member> pairs to a sorted set.
    #[command(disable_help_flag = true)]
    Zadd {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        items: Vec<String>,
    },
    /// Remove one or more members from a sorted set.
    #[command(disable_help_flag = true)]
    Zrem {
        key: String,
        #[arg(required = true, allow_negative_numbers = true)]
        members: Vec<String>,
    },
    /// Get the score of a sorted set member.
    #[command(disable_help_flag = true)]
    Zscore { key: String, member: String },
    /// Get a range of scored members from a sorted set (supports negative indices).
    #[command(disable_help_flag = true)]
    Zrange {
        key: String,
        #[arg(allow_negative_numbers = true)]
        start: i64,
        #[arg(allow_negative_numbers = true)]
        stop: i64,
    },
    /// Get the cardinality of a sorted set.
    #[command(disable_help_flag = true)]
    Zcard { key: String },
    /// Increment the score of a sorted set member.
    #[command(disable_help_flag = true)]
    Zincrby {
        key: String,
        #[arg(allow_negative_numbers = true)]
        delta: f64,
        member: String,
    },
    /// Fetch and display the cluster TopologySnapshot via Compact Data Plane v2.
    #[command(disable_help_flag = true)]
    Topology,
    /// Print HomeKvClient fixed-cardinality metrics for this client session.
    #[command(name = "client-metrics", disable_help_flag = true)]
    ClientMetrics,
    /// Check HTTP GET /healthz via --metrics-addr, or Compact topology when omitted.
    #[command(disable_help_flag = true)]
    Health,
    /// Check HTTP GET /readyz via --metrics-addr.
    #[command(disable_help_flag = true)]
    Ready,
    /// Fetch HTTP GET /metrics via --metrics-addr, homekv.v1 gRPC GetMetrics via --grpc-addr, or client-metrics.
    #[command(disable_help_flag = true)]
    Metrics,
    /// Run online administration operations against /v1/admin/* (--metrics-addr) or homekv.v1 gRPC (--grpc-addr).
    #[command(disable_help_flag = true)]
    Admin {
        #[command(subcommand)]
        action: AdminCmd,
    },
    /// Start an interactive or piped REPL reusing a single HomeKvClient and IdempotencySession.
    #[command(disable_help_flag = true)]
    Repl,
}

#[derive(Subcommand, Debug)]
enum AdminCmd {
    /// Inspect server status, readiness, draining flag, TLS/auth posture, and structured counters.
    #[command(disable_help_flag = true)]
    Status,
    /// Inspect shard ownership, epoch, voters/leader hint, and metrics summary.
    #[command(disable_help_flag = true)]
    Shard {
        #[arg(long = "shard-id")]
        shard_id: u16,
    },
    /// Mark the server as draining (flips /readyz to 503; triggers actor handoff in actor mode).
    #[command(disable_help_flag = true)]
    Drain,
    /// Transfer shard primary/leader to target node.
    #[command(name = "transfer-leader", disable_help_flag = true)]
    TransferLeader {
        #[arg(long = "shard-id")]
        shard_id: u16,
        #[arg(long = "target-node-id")]
        target_node_id: u64,
    },
    /// Reload server TLS certificates from configured PEM files without dropping active connections.
    #[command(name = "reload-tls", disable_help_flag = true)]
    ReloadTls,
}

fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

fn resolve_endpoints(
    host: &str,
    port: u16,
    endpoints: Option<&str>,
) -> Result<Vec<String>, String> {
    if let Some(raw) = endpoints {
        let parsed: Vec<String> = raw
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .collect();
        if parsed.is_empty() {
            return Err("--endpoints must contain at least one non-empty address".to_string());
        }
        return Ok(parsed);
    }
    if host.trim().is_empty() {
        return Err("--host must not be empty".to_string());
    }
    Ok(vec![format_host_port(host.trim(), port)])
}

fn build_client_config(
    endpoints: Vec<String>,
    timeout_ms: u64,
    idempotency: IdempotencyMode,
) -> Result<ClientConfig, String> {
    if timeout_ms == 0 {
        return Err("--timeout-ms must be > 0".to_string());
    }
    let mut policy = RetryPolicy::default();
    policy.request_timeout_ms = timeout_ms;
    policy.per_attempt_timeout_ms = policy.per_attempt_timeout_ms.min(timeout_ms).max(1);
    let connect_timeout_ms = 1_000u64.min(timeout_ms).max(1);
    let config = ClientConfig::new(endpoints)
        .with_idempotency_mode(idempotency)
        .with_retry_policy(policy)
        .with_connect_timeout_ms(connect_timeout_ms);
    config.validate().map_err(|e| e.to_string())?;
    Ok(config)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn hex_decode(input: &str) -> Result<Vec<u8>, String> {
    if !input.len().is_multiple_of(2) {
        return Err(format!(
            "invalid hex literal '0x{input}': expected an even number of hex digits"
        ));
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    for pair in bytes.as_chunks::<2>().0 {
        let hi = hex_nibble(pair[0])
            .ok_or_else(|| format!("invalid hex character '{}' in '0x{input}'", pair[0] as char))?;
        let lo = hex_nibble(pair[1])
            .ok_or_else(|| format!("invalid hex character '{}' in '0x{input}'", pair[1] as char))?;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn decode_input_bytes(raw: &str, hex_mode: bool) -> Result<Vec<u8>, String> {
    if hex_mode {
        if let Some(hex_body) = raw.strip_prefix("0x").or_else(|| raw.strip_prefix("0X")) {
            return hex_decode(hex_body);
        }
    }
    Ok(raw.as_bytes().to_vec())
}

fn format_bytes(bytes: &[u8], hex_mode: bool) -> String {
    if hex_mode {
        return format!("0x{}", hex_encode(bytes));
    }
    match std::str::from_utf8(bytes) {
        Ok(s) => s.to_string(),
        Err(_) => format!("0x{}", hex_encode(bytes)),
    }
}

fn bytes_encoding(bytes: &[u8], hex_mode: bool) -> &'static str {
    if hex_mode || std::str::from_utf8(bytes).is_err() {
        "hex"
    } else {
        "utf8"
    }
}

fn value_type_name(vt: ValueType) -> &'static str {
    match vt {
        ValueType::Bytes => "bytes",
        ValueType::Int64 => "int64",
        ValueType::Hash => "hash",
        ValueType::List => "list",
        ValueType::Set => "set",
        ValueType::ZSet => "zset",
    }
}

fn data_value_to_json(val: &DataValue, hex_mode: bool) -> Value {
    match val {
        DataValue::Bytes(b) => json!({
            "type": "bytes",
            "encoding": bytes_encoding(b, hex_mode),
            "value": format_bytes(b, hex_mode),
        }),
        DataValue::Int64(n) => json!({
            "type": "int64",
            "value": n,
        }),
        DataValue::Hash(map) => {
            let mut entries = Map::new();
            for (k, v) in map {
                entries.insert(format_bytes(k, hex_mode), json!(format_bytes(v, hex_mode)));
            }
            json!({
                "type": "hash",
                "entries": entries,
            })
        }
        DataValue::List(items) => json!({
            "type": "list",
            "items": items.iter().map(|i| format_bytes(i, hex_mode)).collect::<Vec<_>>(),
        }),
        DataValue::Set(members) => json!({
            "type": "set",
            "members": members.iter().map(|m| format_bytes(m, hex_mode)).collect::<Vec<_>>(),
        }),
        DataValue::ZSet(zset) => {
            let items: Vec<Value> = zset
                .range(0, -1)
                .into_iter()
                .map(|(m, s)| json!({ "member": format_bytes(&m, hex_mode), "score": s.get() }))
                .collect();
            json!({
                "type": "zset",
                "items": items,
            })
        }
    }
}

fn format_data_value(val: &DataValue, hex_mode: bool) -> String {
    match val {
        DataValue::Bytes(b) => format_bytes(b, hex_mode),
        DataValue::Int64(n) => n.to_string(),
        DataValue::Hash(map) => map
            .iter()
            .map(|(k, v)| {
                format!(
                    "{}={}",
                    format_bytes(k, hex_mode),
                    format_bytes(v, hex_mode)
                )
            })
            .collect::<Vec<_>>()
            .join(", "),
        DataValue::List(items) => items
            .iter()
            .map(|i| format_bytes(i, hex_mode))
            .collect::<Vec<_>>()
            .join(", "),
        DataValue::Set(members) => members
            .iter()
            .map(|m| format_bytes(m, hex_mode))
            .collect::<Vec<_>>()
            .join(", "),
        DataValue::ZSet(zset) => zset
            .range(0, -1)
            .into_iter()
            .map(|(m, s)| format!("{}:{}", format_bytes(&m, hex_mode), s.get()))
            .collect::<Vec<_>>()
            .join(", "),
    }
}

fn parse_kv_pair(raw: &str) -> Result<(&str, &str), String> {
    let (key, value) = raw
        .split_once('=')
        .ok_or_else(|| format!("invalid key=value pair '{raw}': missing '='"))?;
    if key.is_empty() {
        return Err(format!(
            "invalid key=value pair '{raw}': key must not be empty"
        ));
    }
    Ok((key, value))
}

fn parse_pairs_args(args: &[String], kind: &str) -> Result<Vec<(String, String)>, String> {
    if args.is_empty() {
        return Err(format!(
            "{kind} requires either <key>=<value> ... or <key> <value>"
        ));
    }
    if args.len() == 2 && !args[0].contains('=') {
        if args[0].is_empty() {
            return Err(format!("{kind} key must not be empty"));
        }
        return Ok(vec![(args[0].clone(), args[1].clone())]);
    }
    let mut pairs = Vec::with_capacity(args.len());
    for raw in args {
        let (k, v) = parse_kv_pair(raw)?;
        pairs.push((k.to_string(), v.to_string()));
    }
    Ok(pairs)
}

fn tokenize_repl_line(line: &str) -> Result<Vec<String>, String> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.starts_with('#') {
        return Ok(Vec::new());
    }

    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut chars = trimmed.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            c if c.is_whitespace() => {
                if in_token {
                    tokens.push(std::mem::take(&mut current));
                    in_token = false;
                }
            }
            '\'' => {
                in_token = true;
                let mut closed = false;
                for inner in chars.by_ref() {
                    if inner == '\'' {
                        closed = true;
                        break;
                    }
                    current.push(inner);
                }
                if !closed {
                    return Err("unclosed single quote".to_string());
                }
            }
            '"' => {
                in_token = true;
                let mut closed = false;
                while let Some(inner) = chars.next() {
                    match inner {
                        '"' => {
                            closed = true;
                            break;
                        }
                        '\\' => {
                            let escaped = chars.next().ok_or_else(|| {
                                "trailing backslash inside double quotes".to_string()
                            })?;
                            current.push(unescape_char(escaped));
                        }
                        other => current.push(other),
                    }
                }
                if !closed {
                    return Err("unclosed double quote".to_string());
                }
            }
            '\\' => {
                in_token = true;
                let escaped = chars
                    .next()
                    .ok_or_else(|| "trailing backslash at end of line".to_string())?;
                current.push(unescape_char(escaped));
            }
            other => {
                in_token = true;
                current.push(other);
            }
        }
    }

    if in_token {
        tokens.push(current);
    }
    Ok(tokens)
}

fn unescape_char(ch: char) -> char {
    match ch {
        'n' => '\n',
        'r' => '\r',
        't' => '\t',
        '0' => '\0',
        other => other,
    }
}

fn zeroize_vec(buf: &mut [u8]) {
    for byte in buf.iter_mut() {
        // SAFETY: `byte` is a valid aligned mutable reference to initialized memory.
        unsafe { std::ptr::write_volatile(byte, 0) };
    }
    compiler_fence(Ordering::SeqCst);
}

fn build_client_security(
    tls_cert: Option<PathBuf>,
    tls_key: Option<PathBuf>,
    tls_ca_cert: Option<PathBuf>,
    tls_server_name: Option<String>,
    tls_handshake_timeout_ms: u64,
    auth_token_file: Option<PathBuf>,
    env_token: Option<&str>,
) -> Result<ClientSecurity, String> {
    let handshake_timeout =
        validate_handshake_timeout_ms(tls_handshake_timeout_ms).map_err(|e| e.to_string())?;
    if tls_cert.is_some() != tls_key.is_some() {
        return Err("--tls-cert and --tls-key must both be provided together".to_string());
    }
    if tls_cert.is_some() && tls_ca_cert.is_none() {
        return Err("--tls-ca-cert is required when --tls-cert/--tls-key are provided".to_string());
    }
    if tls_server_name.is_some() && tls_ca_cert.is_none() {
        return Err("--tls-ca-cert is required when --tls-server-name is provided".to_string());
    }

    let connector = if let Some(ca_path) = tls_ca_cert {
        let cfg = TlsClientConfig::new(
            Some(ca_path),
            tls_cert,
            tls_key,
            tls_server_name.clone(),
            tls_handshake_timeout_ms,
        )
        .map_err(|e| e.to_string())?;
        Some(Arc::new(
            TlsClientConnector::from_config(&cfg).map_err(|e| e.to_string())?,
        ))
    } else {
        None
    };

    let auth_token = match auth_token_file {
        Some(path) => Some(RedactedToken::from_file(&path).map_err(|e| e.to_string())?),
        None => match env_token {
            Some(raw) if !raw.is_empty() => {
                Some(RedactedToken::from_str_token(raw).map_err(|e| e.to_string())?)
            }
            _ => None,
        },
    };

    Ok(ClientSecurity {
        connector,
        server_name: tls_server_name,
        auth_token,
        handshake_timeout,
    })
}

#[cfg(test)]
fn parse_http_target(raw: &str) -> Result<String, String> {
    parse_http_target_for_tls(raw, false)
}

fn parse_http_target_for_tls(raw: &str, tls_enabled: bool) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("--metrics-addr must not be empty".to_string());
    }
    let without_scheme = if let Some(rest) = trimmed.strip_prefix("https://") {
        if !tls_enabled {
            return Err(
                "HTTPS for --metrics-addr requires --tls-ca-cert to be configured".to_string(),
            );
        }
        rest
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        if tls_enabled {
            return Err(
                "plain http:// --metrics-addr is disallowed when TLS (--tls-ca-cert) is enabled; use https:// or <host:port>"
                    .to_string(),
            );
        }
        rest
    } else {
        trimmed
    };
    let authority = without_scheme.split('/').next().unwrap_or(without_scheme);
    if authority.is_empty() {
        return Err(format!("invalid --metrics-addr '{raw}'"));
    }
    let has_port = if authority.starts_with('[') {
        authority.parse::<SocketAddr>().is_ok()
            || authority
                .rsplit_once("]:")
                .is_some_and(|(_, p)| p.parse::<u16>().is_ok())
    } else {
        authority
            .rsplit_once(':')
            .is_some_and(|(_, p)| p.parse::<u16>().is_ok())
    };
    if !has_port {
        return Err(format!(
            "invalid --metrics-addr '{raw}': expected <host:port>"
        ));
    }
    Ok(authority.to_string())
}

async fn http_request_io<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    method: &str,
    authority: &str,
    path: &str,
    body: Option<&[u8]>,
    auth_token: Option<&RedactedToken>,
) -> Result<Vec<u8>, String> {
    let mut req = Vec::with_capacity(160 + path.len() + authority.len() + body.map_or(0, <[u8]>::len));
    req.extend_from_slice(method.as_bytes());
    req.push(b' ');
    req.extend_from_slice(path.as_bytes());
    req.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    req.extend_from_slice(authority.as_bytes());
    req.extend_from_slice(b"\r\n");
    if let Some(token) = auth_token {
        req.extend_from_slice(b"Authorization: Bearer ");
        req.extend_from_slice(token.expose_secret());
        req.extend_from_slice(b"\r\n");
    }
    if let Some(payload) = body {
        req.extend_from_slice(b"Content-Type: application/json\r\nContent-Length: ");
        req.extend_from_slice(payload.len().to_string().as_bytes());
        req.extend_from_slice(b"\r\n");
    }
    req.extend_from_slice(b"Connection: close\r\n\r\n");
    if let Some(payload) = body {
        req.extend_from_slice(payload);
    }

    let write_res = stream.write_all(&req).await;
    zeroize_vec(&mut req);
    write_res.map_err(|e| format!("failed to write HTTP request to {authority}: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("failed to flush HTTP request to {authority}: {e}"))?;

    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = stream
            .read(&mut chunk)
            .await
            .map_err(|e| format!("failed to read HTTP response from {authority}: {e}"))?;
        if n == 0 {
            break;
        }
        if buf.len().saturating_add(n) > MAX_HTTP_RESPONSE_BYTES {
            return Err(format!(
                "HTTP response from {authority}{path} exceeded {MAX_HTTP_RESPONSE_BYTES} bytes"
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok(buf)
}

async fn http_request(
    method: &str,
    addr: &str,
    path: &str,
    body: Option<&[u8]>,
    timeout_ms: u64,
    security: &ClientSecurity,
) -> Result<(u16, String), String> {
    let tls_enabled = security.connector.is_some();
    let scheme = if tls_enabled { "https" } else { "http" };
    let authority = parse_http_target_for_tls(addr, tls_enabled)?;
    let timeout_dur = Duration::from_millis(timeout_ms.max(1));

    let raw_response = tokio::time::timeout(timeout_dur, async {
        let tcp = TcpStream::connect(&authority)
            .await
            .map_err(|e| format!("failed to connect to {authority}: {e}"))?;
        let _ = set_tcp_nodelay(&tcp);
        if let Some(connector) = &security.connector {
            let server_name = security
                .server_name
                .as_deref()
                .or_else(|| connector.default_server_name())
                .unwrap_or(extract_endpoint_host(&authority).map_err(|e| e.to_string())?);
            let mut tls_stream = connector
                .connect_tcp(tcp, server_name)
                .await
                .map_err(|e| format!("TLS handshake to {authority} failed: {e}"))?;
            http_request_io(
                &mut tls_stream,
                method,
                &authority,
                path,
                body,
                security.auth_token.as_ref(),
            )
            .await
        } else {
            let mut plain = tcp;
            http_request_io(
                &mut plain,
                method,
                &authority,
                path,
                body,
                security.auth_token.as_ref(),
            )
            .await
        }
    })
    .await
    .map_err(|_| {
        format!("HTTP {method} {scheme}://{authority}{path} timed out after {timeout_ms}ms")
    })??;

    parse_http_response(&raw_response)
}

async fn http_get(
    addr: &str,
    path: &str,
    timeout_ms: u64,
    security: &ClientSecurity,
) -> Result<(u16, String), String> {
    http_request("GET", addr, path, None, timeout_ms, security).await
}

fn parse_http_response(raw: &[u8]) -> Result<(u16, String), String> {
    let (header_end, delim_len) = find_header_end(raw)
        .ok_or_else(|| "malformed HTTP response: missing header terminator".to_string())?;
    let header_str = std::str::from_utf8(&raw[..header_end])
        .map_err(|e| format!("malformed HTTP response headers: {e}"))?;
    let mut lines = header_str.split(['\r', '\n']).filter(|l| !l.is_empty());
    let status_line = lines
        .next()
        .ok_or_else(|| "malformed HTTP response: missing status line".to_string())?;
    let mut parts = status_line.split_whitespace();
    let version = parts
        .next()
        .ok_or_else(|| "malformed HTTP status line".to_string())?;
    if !version.starts_with("HTTP/1.") {
        return Err(format!("unsupported HTTP version '{version}'"));
    }
    let code_str = parts
        .next()
        .ok_or_else(|| "malformed HTTP status line: missing status code".to_string())?;
    let status_code = code_str
        .parse::<u16>()
        .map_err(|e| format!("invalid HTTP status code '{code_str}': {e}"))?;

    let mut content_length: Option<usize> = None;
    for line in lines {
        if let Some((name, val)) = line.split_once(':') {
            if name.trim().eq_ignore_ascii_case("content-length") {
                let parsed = val
                    .trim()
                    .parse::<usize>()
                    .map_err(|e| format!("invalid Content-Length '{val}': {e}"))?;
                content_length = Some(parsed);
            }
        }
    }

    let raw_body = &raw[header_end + delim_len..];
    let body_slice = if let Some(expected) = content_length {
        if raw_body.len() < expected {
            return Err(format!(
                "truncated HTTP response body: expected {expected} bytes, got {}",
                raw_body.len()
            ));
        }
        &raw_body[..expected]
    } else {
        raw_body
    };
    Ok((
        status_code,
        String::from_utf8_lossy(body_slice).into_owned(),
    ))
}

fn find_header_end(buf: &[u8]) -> Option<(usize, usize)> {
    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
        return Some((pos, 4));
    }
    buf.windows(2)
        .position(|w| w == b"\n\n")
        .map(|pos| (pos, 2))
}

fn grpc_request<T>(msg: T, auth_token: Option<&RedactedToken>) -> Result<tonic::Request<T>, String> {
    let mut req = tonic::Request::new(msg);
    if let Some(tok) = auth_token {
        let tok_str = std::str::from_utf8(tok.expose_secret())
            .map_err(|_| "invalid auth token encoding".to_string())?;
        let val = format!("Bearer {tok_str}")
            .parse()
            .map_err(|_| "invalid authorization header value".to_string())?;
        req.metadata_mut().insert("authorization", val);
    }
    Ok(req)
}

async fn connect_grpc_client(
    grpc_addr: &str,
) -> Result<HomeKvServiceClient<Channel>, String> {
    let endpoint = if grpc_addr.starts_with("http://") || grpc_addr.starts_with("https://") {
        grpc_addr.to_string()
    } else {
        format!("http://{grpc_addr}")
    };
    HomeKvServiceClient::connect(endpoint)
        .await
        .map_err(|e| format!("failed to connect to gRPC server {grpc_addr}: {e}"))
}

/// Calls `homekv.v1.HomeKvService/GetMetrics` (plaintext channel; tonic TLS is not compiled in).
async fn fetch_grpc_metrics(
    grpc_addr: &str,
    timeout_ms: u64,
    auth_token: Option<&RedactedToken>,
) -> Result<GetMetricsResponse, String> {
    let timeout_dur = Duration::from_millis(timeout_ms.max(1));
    tokio::time::timeout(timeout_dur, async {
        let mut conn = connect_grpc_client(grpc_addr).await?;
        let req = grpc_request(GetMetricsRequest {}, auth_token)?;
        let resp = conn
            .get_metrics(req)
            .await
            .map_err(|e| format!("gRPC GetMetrics RPC failed: {e}"))?;
        Ok(resp.into_inner())
    })
    .await
    .map_err(|_| format!("gRPC GetMetrics RPC to {grpc_addr} timed out after {timeout_ms}ms"))?
}

fn metrics_proto_to_json(m: &GetMetricsResponse) -> Value {
    json!({
        "mode": m.mode,
        "version": m.version,
        "ready": m.ready,
        "draining": m.draining,
        "keys_count": m.keys_count,
        "logical_bytes": m.logical_bytes,
        "applied_mutations": m.applied_mutations,
        "overload_rejections": m.overload_rejections,
        "grpc_commands_total": m.grpc_commands_total,
        "dp_frames_accepted": m.dp_frames_accepted,
        "dp_frames_rejected": m.dp_frames_rejected,
        "dp_requests_completed": m.dp_requests_completed,
        "actor_wal_streams": m.actor_wal_streams,
        "actor_wal_events_appended": m.actor_wal_events_appended,
        "raft_hosted_shards": m.raft_hosted_shards,
        "raft_leader_shards": m.raft_leader_shards,
    })
}

async fn execute_admin_command(
    action: AdminCmd,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    if let Some(addr) = opts.metrics_addr.as_deref() {
        let (method, path, payload) = match action {
            AdminCmd::Status => ("GET", "/v1/admin/status".to_string(), None),
            AdminCmd::Shard { shard_id } => {
                ("GET", format!("/v1/admin/shard?shard_id={shard_id}"), None)
            }
            AdminCmd::Drain => ("POST", "/v1/admin/drain".to_string(), Some(b"{}".to_vec())),
            AdminCmd::TransferLeader {
                shard_id,
                target_node_id,
            } => {
                let body = serde_json::to_vec(&json!({
                    "shard_id": shard_id,
                    "target_node_id": target_node_id,
                }))
                .map_err(|e| e.to_string())?;
                ("POST", "/v1/admin/transfer-leader".to_string(), Some(body))
            }
            AdminCmd::ReloadTls => (
                "POST",
                "/v1/admin/reload-tls".to_string(),
                Some(b"{}".to_vec()),
            ),
        };
        let (status, body) = http_request(
            method,
            addr,
            &path,
            payload.as_deref(),
            opts.timeout_ms,
            &opts.security,
        )
        .await?;
        if opts.json {
            let parsed_body = serde_json::from_str::<Value>(&body).unwrap_or(json!(body.trim_end()));
            write_json(
                out,
                &json!({ "source": "http", "path": path, "status": status, "body": parsed_body }),
            )?;
        } else {
            write_line(out, body.trim_end())?;
        }
        if !(200..300).contains(&status) {
            return Err(format!("admin {method} {path} returned HTTP {status}"));
        }
        return Ok(());
    }

    let Some(grpc_addr) = opts.grpc_addr.as_deref() else {
        return Err("admin commands require --metrics-addr <host:port> or --grpc-addr <host:port>".to_string());
    };
    let timeout_dur = Duration::from_millis(opts.timeout_ms.max(1));
    let auth_tok = opts.security.auth_token.as_ref();
    let json_val = tokio::time::timeout(timeout_dur, async {
        let mut conn = connect_grpc_client(grpc_addr).await?;
        match action {
            AdminCmd::Status => {
                let resp = conn
                    .admin_status(grpc_request(AdminStatusRequest {}, auth_tok)?)
                    .await
                    .map_err(|e| format!("gRPC AdminStatus failed: {e}"))?
                    .into_inner();
                Ok::<_, String>(json!({
                    "source": "grpc",
                    "mode": resp.mode,
                    "version": resp.version,
                    "consistency": resp.consistency,
                    "ready": resp.ready,
                    "draining": resp.draining,
                    "uptime_ms": resp.uptime_ms,
                    "tls_enabled": resp.tls_enabled,
                    "tls_client_auth": resp.tls_client_auth,
                    "require_auth": resp.require_auth,
                    "metrics": resp.metrics.as_ref().map(metrics_proto_to_json),
                }))
            }
            AdminCmd::Shard { shard_id } => {
                let resp = conn
                    .admin_shard(grpc_request(
                        AdminShardRequest {
                            shard_id: u32::from(shard_id),
                        },
                        auth_tok,
                    )?)
                    .await
                    .map_err(|e| format!("gRPC AdminShard failed: {e}"))?
                    .into_inner();
                Ok(json!({
                    "source": "grpc",
                    "shard_id": resp.shard_id,
                    "epoch": resp.epoch,
                    "voters": resp.voters,
                    "desired_leader": resp.desired_leader,
                    "leader_hint": resp.leader_hint,
                    "mode": resp.mode,
                    "key_count": resp.key_count,
                    "logical_bytes": resp.logical_bytes,
                }))
            }
            AdminCmd::Drain => {
                let resp = conn
                    .admin_drain(grpc_request(AdminDrainRequest {}, auth_tok)?)
                    .await
                    .map_err(|e| format!("gRPC AdminDrain failed: {e}"))?
                    .into_inner();
                Ok(json!({
                    "source": "grpc",
                    "draining": resp.draining,
                    "handoff_performed": resp.handoff_performed,
                    "message": resp.message,
                }))
            }
            AdminCmd::TransferLeader {
                shard_id,
                target_node_id,
            } => {
                let resp = conn
                    .admin_transfer_leader(grpc_request(
                        AdminTransferLeaderRequest {
                            shard_id: u32::from(shard_id),
                            target_node_id,
                        },
                        auth_tok,
                    )?)
                    .await
                    .map_err(|e| format!("gRPC AdminTransferLeader failed: {e}"))?
                    .into_inner();
                Ok(json!({
                    "source": "grpc",
                    "transferred": resp.transferred,
                    "shard_id": resp.shard_id,
                    "target_node_id": resp.target_node_id,
                    "message": resp.message,
                }))
            }
            AdminCmd::ReloadTls => {
                let resp = conn
                    .admin_reload_tls(grpc_request(AdminReloadTlsRequest {}, auth_tok)?)
                    .await
                    .map_err(|e| format!("gRPC AdminReloadTls failed: {e}"))?
                    .into_inner();
                Ok(json!({
                    "source": "grpc",
                    "ok": resp.ok,
                    "reloaded": resp.reloaded,
                    "total": resp.total,
                    "failures": resp.failures,
                    "details": resp.details,
                }))
            }
        }
    })
    .await
    .map_err(|_| format!("gRPC admin RPC to {grpc_addr} timed out after {}ms", opts.timeout_ms))??;
    write_json(out, &json_val)
}

fn write_json(out: &mut impl Write, val: &Value) -> Result<(), String> {
    let encoded = serde_json::to_string(val).map_err(|e| e.to_string())?;
    writeln!(out, "{encoded}").map_err(|e| e.to_string())
}

fn write_line(out: &mut impl Write, line: &str) -> Result<(), String> {
    writeln!(out, "{line}").map_err(|e| e.to_string())
}

fn write_client_metrics(
    client: &HomeKvClient,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    let snap = client.metrics();
    if opts.json {
        let mut map = Map::new();
        map.insert("source".to_string(), json!("client"));
        map.insert("client_id".to_string(), json!(client.client_id()));
        for (name, value) in snap.series() {
            map.insert(name.to_string(), json!(value));
        }
        write_json(out, &Value::Object(map))
    } else {
        write_line(out, &format!("client_id={}", client.client_id()))?;
        for (name, value) in snap.series() {
            write_line(out, &format!("{name}={value}"))?;
        }
        Ok(())
    }
}

fn write_topology(
    topo: &homekv::data_plane::TopologySnapshot,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    if opts.json {
        let nodes: Vec<Value> = topo
            .nodes
            .iter()
            .map(|n| {
                json!({
                    "node_id": n.node_id,
                    "data_endpoint": n.data_endpoint,
                    "failure_domain": n.failure_domain,
                })
            })
            .collect();
        let shards: Vec<Value> = topo
            .shards
            .iter()
            .map(|s| {
                json!({
                    "shard_id": s.shard_id,
                    "voters": s.voters,
                    "desired_leader": s.desired_leader,
                    "leader_hint": s.leader_hint,
                    "epoch": s.epoch,
                })
            })
            .collect();
        write_json(
            out,
            &json!({
                "cluster_id": hex_encode(&topo.cluster_id),
                "placement_epoch": topo.placement_epoch,
                "nodes": nodes,
                "shard_count": topo.shards.len(),
                "shards": shards,
            }),
        )
    } else {
        write_line(
            out,
            &format!(
                "cluster_id={} placement_epoch={} nodes={} shards={}",
                hex_encode(&topo.cluster_id),
                topo.placement_epoch,
                topo.nodes.len(),
                topo.shards.len()
            ),
        )?;
        for node in &topo.nodes {
            write_line(
                out,
                &format!(
                    "node id={} endpoint={} failure_domain={}",
                    node.node_id, node.data_endpoint, node.failure_domain
                ),
            )?;
        }
        Ok(())
    }
}

async fn execute_command(
    client: &HomeKvClient,
    cmd: Cmd,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    match cmd {
        Cmd::Get { keys } => {
            let mut json_items = Vec::with_capacity(keys.len());
            for raw_key in keys {
                let key = decode_input_bytes(&raw_key, opts.hex)?;
                let key_disp = format_bytes(&key, opts.hex);
                let val = client.get_bytes(&key).await.map_err(|e| e.to_string())?;
                if opts.json {
                    match val {
                        Some(bytes) => json_items.push(json!({
                            "key": key_disp,
                            "found": true,
                            "encoding": bytes_encoding(&bytes, opts.hex),
                            "value": format_bytes(&bytes, opts.hex),
                        })),
                        None => json_items.push(json!({
                            "key": key_disp,
                            "found": false,
                            "value": Value::Null,
                        })),
                    }
                } else {
                    match val {
                        Some(bytes) => {
                            write_line(out, &format_bytes(&bytes, opts.hex))?;
                        }
                        None => write_line(out, "(nil)")?,
                    }
                }
            }
            if opts.json {
                if json_items.len() == 1 {
                    write_json(out, &json_items[0])?;
                } else {
                    write_json(out, &json!({ "results": json_items }))?;
                }
            }
            Ok(())
        }
        Cmd::GetMeta { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let key_disp = format_bytes(&key, opts.hex);
            let meta = client
                .get_with_meta(&key)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                match meta {
                    Some(view) => write_json(
                        out,
                        &json!({
                            "key": key_disp,
                            "found": true,
                            "version": view.version,
                            "expires_at_ms": view.expires_at_ms,
                            "encoding": bytes_encoding(&view.value, opts.hex),
                            "value": format_bytes(&view.value, opts.hex),
                        }),
                    ),
                    None => write_json(
                        out,
                        &json!({ "key": key_disp, "found": false, "value": Value::Null }),
                    ),
                }
            } else {
                match meta {
                    Some(view) => {
                        let exp = view
                            .expires_at_ms
                            .map(|ms| ms.to_string())
                            .unwrap_or_else(|| "none".to_string());
                        write_line(
                            out,
                            &format!(
                                "value={} version={} expires_at_ms={exp}",
                                format_bytes(&view.value, opts.hex),
                                view.version
                            ),
                        )
                    }
                    None => write_line(out, "(nil)"),
                }
            }
        }
        Cmd::Inspect { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let key_disp = format_bytes(&key, opts.hex);
            let entry = client.inspect(&key).await.map_err(|e| e.to_string())?;
            if opts.json {
                match entry {
                    Some(rec) => write_json(
                        out,
                        &json!({
                            "key": key_disp,
                            "found": true,
                            "type": value_type_name(rec.value.value_type()),
                            "version": rec.version,
                            "expires_at_ms": rec.expires_at_ms,
                            "data": data_value_to_json(&rec.value, opts.hex),
                        }),
                    ),
                    None => write_json(out, &json!({ "key": key_disp, "found": false })),
                }
            } else {
                match entry {
                    Some(rec) => {
                        let exp = rec
                            .expires_at_ms
                            .map(|ms| ms.to_string())
                            .unwrap_or_else(|| "none".to_string());
                        write_line(
                            out,
                            &format!(
                                "type={} version={} expires_at_ms={exp} value={}",
                                value_type_name(rec.value.value_type()),
                                rec.version,
                                format_data_value(&rec.value, opts.hex)
                            ),
                        )
                    }
                    None => write_line(out, "(nil)"),
                }
            }
        }
        Cmd::Set {
            nx,
            xx,
            if_version,
            if_value_eq,
            ttl_ms,
            keep_ttl,
            clear_ttl,
            return_prev,
            args,
        } => {
            let cond_count = usize::from(nx)
                + usize::from(xx)
                + usize::from(if_version.is_some())
                + usize::from(if_value_eq.is_some());
            if cond_count > 1 {
                return Err(
                    "only one of --nx, --xx, --if-version, or --if-value-eq may be specified"
                        .to_string(),
                );
            }
            let ttl_count =
                usize::from(ttl_ms.is_some()) + usize::from(keep_ttl) + usize::from(clear_ttl);
            if ttl_count > 1 {
                return Err(
                    "only one of --ttl-ms, --keep-ttl, or --clear-ttl may be specified".to_string(),
                );
            }
            let pairs = parse_pairs_args(&args, "set")?;
            let expected_prev = if_value_eq
                .as_deref()
                .map(|raw| decode_input_bytes(raw, opts.hex))
                .transpose()?;

            let mut json_items = Vec::with_capacity(pairs.len());
            for (raw_key, raw_val) in pairs {
                let key = decode_input_bytes(&raw_key, opts.hex)?;
                let value = decode_input_bytes(&raw_val, opts.hex)?;
                let key_disp = format_bytes(&key, opts.hex);
                let mut builder = client.set(&key, &value);
                if nx {
                    builder = builder.nx();
                } else if xx {
                    builder = builder.xx();
                } else if let Some(ver) = if_version {
                    builder = builder.if_version(ver);
                } else if let Some(ref expected) = expected_prev {
                    builder = builder.if_value_eq(expected.as_slice());
                }
                if let Some(ms) = ttl_ms {
                    builder = builder.ttl_ms(ms);
                } else if keep_ttl {
                    builder = builder.keep_ttl();
                } else if clear_ttl {
                    builder = builder.clear_ttl();
                }
                if return_prev {
                    builder = builder.return_prev();
                }
                let res = builder.send().await.map_err(|e| e.to_string())?;
                if opts.json {
                    let prev_json = res
                        .prev_value
                        .as_ref()
                        .map(|v| data_value_to_json(v, opts.hex))
                        .unwrap_or(Value::Null);
                    json_items.push(json!({
                        "key": key_disp,
                        "applied": res.applied,
                        "version": res.version,
                        "prev_value": prev_json,
                    }));
                } else {
                    let status = if res.applied { "OK" } else { "NOT_APPLIED" };
                    if return_prev {
                        let prev = res
                            .prev_value
                            .as_ref()
                            .map(|v| format_data_value(v, opts.hex))
                            .unwrap_or_else(|| "(nil)".to_string());
                        write_line(
                            out,
                            &format!("{status} version={} prev={prev}", res.version),
                        )?;
                    } else {
                        write_line(out, &format!("{status} version={}", res.version))?;
                    }
                }
            }
            if opts.json {
                if json_items.len() == 1 {
                    write_json(out, &json_items[0])?;
                } else {
                    write_json(out, &json!({ "results": json_items }))?;
                }
            }
            Ok(())
        }
        Cmd::Del {
            if_version,
            if_value_eq,
            return_prev,
            keys,
        } => {
            if if_version.is_some() && if_value_eq.is_some() {
                return Err(
                    "only one of --if-version or --if-value-eq may be specified".to_string()
                );
            }
            let expected_prev = if_value_eq
                .as_deref()
                .map(|raw| decode_input_bytes(raw, opts.hex))
                .transpose()?;
            let mut json_items = Vec::with_capacity(keys.len());
            for raw_key in keys {
                let key = decode_input_bytes(&raw_key, opts.hex)?;
                let key_disp = format_bytes(&key, opts.hex);
                let mut builder = client.delete_if(&key);
                if let Some(ver) = if_version {
                    builder = builder.if_version(ver);
                } else if let Some(ref expected) = expected_prev {
                    builder = builder.if_value_eq(expected.as_slice());
                }
                if return_prev {
                    builder = builder.return_prev();
                }
                let res = builder.send().await.map_err(|e| e.to_string())?;
                if opts.json {
                    let prev_json = res
                        .prev_value
                        .as_ref()
                        .map(|v| data_value_to_json(v, opts.hex))
                        .unwrap_or(Value::Null);
                    json_items.push(json!({
                        "key": key_disp,
                        "applied": res.applied,
                        "version": res.version,
                        "prev_value": prev_json,
                    }));
                } else {
                    let status = if res.applied {
                        "DELETED"
                    } else {
                        "NOT_DELETED"
                    };
                    if return_prev {
                        let prev = res
                            .prev_value
                            .as_ref()
                            .map(|v| format_data_value(v, opts.hex))
                            .unwrap_or_else(|| "(nil)".to_string());
                        write_line(
                            out,
                            &format!("{status} version={} prev={prev}", res.version),
                        )?;
                    } else {
                        write_line(out, &format!("{status} version={}", res.version))?;
                    }
                }
            }
            if opts.json {
                if json_items.len() == 1 {
                    write_json(out, &json_items[0])?;
                } else {
                    write_json(out, &json!({ "results": json_items }))?;
                }
            }
            Ok(())
        }
        Cmd::Scan {
            start,
            end,
            prefix,
            cursor,
            limit,
            with_values,
            shard_id,
        } => {
            let start_bytes = decode_input_bytes(&start, opts.hex)?;
            let cursor_bytes = match cursor {
                Some(c) => Some(decode_input_bytes(&c, opts.hex)?),
                None => None,
            };
            let start_key = match (start_bytes, cursor_bytes) {
                (s, Some(c)) if !s.is_empty() && s != c => {
                    return Err("conflicting --start and --cursor arguments".to_string());
                }
                (_, Some(c)) => c,
                (s, None) => s,
            };
            let end_key = match end {
                Some(e) => Some(decode_input_bytes(&e, opts.hex)?),
                None => None,
            };
            let prefix = match prefix {
                Some(p) => Some(decode_input_bytes(&p, opts.hex)?),
                None => None,
            };
            let query = homekv::data_plane::ShardScanQuery {
                start_key,
                end_key,
                prefix,
                limit,
                include_values: with_values,
            };
            let page = match shard_id {
                Some(sid) => client.scan_shard(sid, query).await,
                None => client.scan(query).await,
            }
            .map_err(|e| e.to_string())?;
            if opts.json {
                let entries: Vec<Value> = page
                    .entries
                    .iter()
                    .map(|e| {
                        let vt = match e.value_type {
                            ValueType::Bytes => "bytes",
                            ValueType::Int64 => "int64",
                            ValueType::Hash => "hash",
                            ValueType::List => "list",
                            ValueType::Set => "set",
                            ValueType::ZSet => "zset",
                        };
                        let mut m = Map::new();
                        m.insert("key".into(), json!(format_bytes(&e.key, opts.hex)));
                        m.insert("type".into(), json!(vt));
                        m.insert("version".into(), json!(e.version));
                        if with_values {
                            match &e.value {
                                Some(v) => {
                                    m.insert("value".into(), json!(format_bytes(v, opts.hex)));
                                }
                                None => {
                                    m.insert("value".into(), Value::Null);
                                }
                            }
                        }
                        Value::Object(m)
                    })
                    .collect();
                let next_val = match &page.next_start_key {
                    Some(k) => json!(format_bytes(k, opts.hex)),
                    None => Value::Null,
                };
                write_json(
                    out,
                    &json!({
                        "entries": entries,
                        "next_start_key": next_val,
                    }),
                )?;
            } else {
                for e in &page.entries {
                    let key_s = format_bytes(&e.key, opts.hex);
                    if with_values {
                        let val_s = e
                            .value
                            .as_deref()
                            .map(|v| format_bytes(v, opts.hex))
                            .unwrap_or_else(|| "(nil)".to_string());
                        write_line(out, &format!("{key_s}\t{val_s}"))?;
                    } else {
                        write_line(out, &key_s)?;
                    }
                }
                if let Some(next_k) = &page.next_start_key {
                    write_line(out, &format!("next_cursor={}", format_bytes(next_k, opts.hex)))?;
                }
            }
            Ok(())
        }
        Cmd::Exists { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let exists = client.exists(&key).await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "exists": exists }),
                )
            } else {
                write_line(out, if exists { "1" } else { "0" })
            }
        }
        Cmd::Ttl { key: raw_key, ms } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let ttl = if ms {
                client.pttl(&key).await.map_err(|e| e.to_string())?
            } else {
                client.ttl(&key).await.map_err(|e| e.to_string())?
            };
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "ttl": ttl,
                        "unit": if ms { "ms" } else { "s" },
                    }),
                )
            } else {
                write_line(out, &ttl.to_string())
            }
        }
        Cmd::Expire {
            key: raw_key,
            ttl,
            ms,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let updated = if ms {
                client.pexpire(&key, ttl).await.map_err(|e| e.to_string())?
            } else {
                client.expire(&key, ttl).await.map_err(|e| e.to_string())?
            };
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "updated": updated }),
                )
            } else {
                write_line(out, if updated { "1" } else { "0" })
            }
        }
        Cmd::Persist { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let persisted = client.persist(&key).await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "persisted": persisted }),
                )
            } else {
                write_line(out, if persisted { "1" } else { "0" })
            }
        }
        Cmd::Incr {
            key: raw_key,
            delta,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let handle = client.counter(&key);
            let val = match delta {
                Some(d) => handle.incr_by(d).await.map_err(|e| e.to_string())?,
                None => handle.incr().await.map_err(|e| e.to_string())?,
            };
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "value": val }),
                )
            } else {
                write_line(out, &val.to_string())
            }
        }
        Cmd::Decr {
            key: raw_key,
            delta,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let handle = client.counter(&key);
            let val = match delta {
                Some(d) => handle.decr_by(d).await.map_err(|e| e.to_string())?,
                None => handle.decr().await.map_err(|e| e.to_string())?,
            };
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "value": val }),
                )
            } else {
                write_line(out, &val.to_string())
            }
        }
        Cmd::Hset { key: raw_key, args } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let pairs = parse_pairs_args(&args, "hset")?;
            let mut encoded = Vec::with_capacity(pairs.len());
            for (f, v) in pairs {
                encoded.push((
                    decode_input_bytes(&f, opts.hex)?,
                    decode_input_bytes(&v, opts.hex)?,
                ));
            }
            let added = client
                .hash(&key)
                .set_many(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "added": added }),
                )
            } else {
                write_line(out, &added.to_string())
            }
        }
        Cmd::Hget {
            key: raw_key,
            field: raw_field,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let field = decode_input_bytes(&raw_field, opts.hex)?;
            let val = client
                .hash(&key)
                .get::<Vec<u8>>(&field)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "field": format_bytes(&field, opts.hex),
                        "found": val.is_some(),
                        "value": val.as_deref().map(|b| format_bytes(b, opts.hex)),
                    }),
                )
            } else {
                match val {
                    Some(b) => write_line(out, &format_bytes(&b, opts.hex)),
                    None => write_line(out, "(nil)"),
                }
            }
        }
        Cmd::Hdel {
            key: raw_key,
            fields,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(fields.len());
            for f in fields {
                encoded.push(decode_input_bytes(&f, opts.hex)?);
            }
            let removed = client
                .hash(&key)
                .del(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "removed": removed }),
                )
            } else {
                write_line(out, &removed.to_string())
            }
        }
        Cmd::Hgetall { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let pairs = client
                .hash(&key)
                .get_all::<Vec<u8>, Vec<u8>>()
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                let mut entries = Map::new();
                for (f, v) in pairs {
                    entries.insert(
                        format_bytes(&f, opts.hex),
                        json!(format_bytes(&v, opts.hex)),
                    );
                }
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "entries": entries }),
                )
            } else {
                for (f, v) in pairs {
                    write_line(
                        out,
                        &format!(
                            "{}={}",
                            format_bytes(&f, opts.hex),
                            format_bytes(&v, opts.hex)
                        ),
                    )?;
                }
                Ok(())
            }
        }
        Cmd::Hlen { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let len = client.hash(&key).len().await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Hincrby {
            key: raw_key,
            field: raw_field,
            delta,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let field = decode_input_bytes(&raw_field, opts.hex)?;
            let val = client
                .hash(&key)
                .incr_by(&field, delta)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "field": format_bytes(&field, opts.hex),
                        "value": val,
                    }),
                )
            } else {
                write_line(out, &val.to_string())
            }
        }
        Cmd::Lpush {
            key: raw_key,
            values,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(values.len());
            for v in values {
                encoded.push(decode_input_bytes(&v, opts.hex)?);
            }
            let len = client
                .list(&key)
                .lpush(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Rpush {
            key: raw_key,
            values,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(values.len());
            for v in values {
                encoded.push(decode_input_bytes(&v, opts.hex)?);
            }
            let len = client
                .list(&key)
                .rpush(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Lpop {
            key: raw_key,
            count,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let handle = client.list(&key);
            match count {
                Some(n) => {
                    let items = handle.lpop::<Vec<u8>>(n).await.map_err(|e| e.to_string())?;
                    write_bytes_list(&key, items, opts, out)
                }
                None => {
                    let item = handle
                        .lpop_one::<Vec<u8>>()
                        .await
                        .map_err(|e| e.to_string())?;
                    write_opt_bytes(&key, item, opts, out)
                }
            }
        }
        Cmd::Rpop {
            key: raw_key,
            count,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let handle = client.list(&key);
            match count {
                Some(n) => {
                    let items = handle.rpop::<Vec<u8>>(n).await.map_err(|e| e.to_string())?;
                    write_bytes_list(&key, items, opts, out)
                }
                None => {
                    let item = handle
                        .rpop_one::<Vec<u8>>()
                        .await
                        .map_err(|e| e.to_string())?;
                    write_opt_bytes(&key, item, opts, out)
                }
            }
        }
        Cmd::Lrange {
            key: raw_key,
            start,
            stop,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let items = client
                .list(&key)
                .range::<Vec<u8>>(start, stop)
                .await
                .map_err(|e| e.to_string())?;
            write_bytes_list(&key, items, opts, out)
        }
        Cmd::Llen { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let len = client.list(&key).len().await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Sadd {
            key: raw_key,
            members,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(members.len());
            for m in members {
                encoded.push(decode_input_bytes(&m, opts.hex)?);
            }
            let added = client
                .set_of(&key)
                .add(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "added": added }),
                )
            } else {
                write_line(out, &added.to_string())
            }
        }
        Cmd::Srem {
            key: raw_key,
            members,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(members.len());
            for m in members {
                encoded.push(decode_input_bytes(&m, opts.hex)?);
            }
            let removed = client
                .set_of(&key)
                .remove(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "removed": removed }),
                )
            } else {
                write_line(out, &removed.to_string())
            }
        }
        Cmd::Smembers { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let members = client
                .set_of(&key)
                .members::<Vec<u8>>()
                .await
                .map_err(|e| e.to_string())?;
            write_bytes_list(&key, members, opts, out)
        }
        Cmd::Sismember {
            key: raw_key,
            member: raw_member,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let member = decode_input_bytes(&raw_member, opts.hex)?;
            let present = client
                .set_of(&key)
                .is_member(&member)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "member": format_bytes(&member, opts.hex),
                        "is_member": present,
                    }),
                )
            } else {
                write_line(out, if present { "1" } else { "0" })
            }
        }
        Cmd::Scard { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let len = client.set_of(&key).len().await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Zadd {
            key: raw_key,
            items,
        } => {
            if !items.len().is_multiple_of(2) {
                return Err("zadd requires <score> <member> pairs".to_string());
            }
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(items.len() / 2);
            for pair in items.as_chunks::<2>().0 {
                let score = pair[0]
                    .parse::<f64>()
                    .map_err(|e| format!("invalid zadd score '{}': {e}", pair[0]))?;
                if !score.is_finite() {
                    return Err(format!("invalid zadd score '{}': must be finite", pair[0]));
                }
                let member = decode_input_bytes(&pair[1], opts.hex)?;
                encoded.push((score, member));
            }
            let added = client
                .zset(&key)
                .add(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "added": added }),
                )
            } else {
                write_line(out, &added.to_string())
            }
        }
        Cmd::Zrem {
            key: raw_key,
            members,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let mut encoded = Vec::with_capacity(members.len());
            for m in members {
                encoded.push(decode_input_bytes(&m, opts.hex)?);
            }
            let removed = client
                .zset(&key)
                .remove(encoded)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "removed": removed }),
                )
            } else {
                write_line(out, &removed.to_string())
            }
        }
        Cmd::Zscore {
            key: raw_key,
            member: raw_member,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let member = decode_input_bytes(&raw_member, opts.hex)?;
            let score = client
                .zset(&key)
                .score(&member)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "member": format_bytes(&member, opts.hex),
                        "score": score,
                    }),
                )
            } else {
                match score {
                    Some(s) => write_line(out, &s.to_string()),
                    None => write_line(out, "(nil)"),
                }
            }
        }
        Cmd::Zrange {
            key: raw_key,
            start,
            stop,
        } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let items = client
                .zset(&key)
                .range::<Vec<u8>>(start, stop)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                let json_items: Vec<Value> = items
                    .into_iter()
                    .map(|(m, s)| {
                        json!({
                            "member": format_bytes(&m, opts.hex),
                            "score": s,
                        })
                    })
                    .collect();
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "items": json_items }),
                )
            } else {
                for (m, s) in items {
                    write_line(out, &format!("{} {s}", format_bytes(&m, opts.hex)))?;
                }
                Ok(())
            }
        }
        Cmd::Zcard { key: raw_key } => {
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let len = client.zset(&key).len().await.map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "key": format_bytes(&key, opts.hex), "len": len }),
                )
            } else {
                write_line(out, &len.to_string())
            }
        }
        Cmd::Zincrby {
            key: raw_key,
            delta,
            member: raw_member,
        } => {
            if !delta.is_finite() {
                return Err(format!("invalid zincrby delta '{delta}': must be finite"));
            }
            let key = decode_input_bytes(&raw_key, opts.hex)?;
            let member = decode_input_bytes(&raw_member, opts.hex)?;
            let score = client
                .zset(&key)
                .incr_by(delta, &member)
                .await
                .map_err(|e| e.to_string())?;
            if opts.json {
                write_json(
                    out,
                    &json!({
                        "key": format_bytes(&key, opts.hex),
                        "member": format_bytes(&member, opts.hex),
                        "score": score,
                    }),
                )
            } else {
                write_line(out, &score.to_string())
            }
        }
        Cmd::Topology => {
            let topo = client.topology().await.map_err(|e| e.to_string())?;
            write_topology(&topo, opts, out)
        }
        Cmd::ClientMetrics => write_client_metrics(client, opts, out),
        Cmd::Health => {
            if let Some(addr) = opts.metrics_addr.as_deref() {
                let (status, body) =
                    Box::pin(http_get(addr, "/healthz", opts.timeout_ms, &opts.security)).await?;
                if opts.json {
                    write_json(
                        out,
                        &json!({ "source": "http", "path": "/healthz", "status": status, "body": body.trim_end() }),
                    )?;
                } else {
                    write_line(out, body.trim_end())?;
                }
                if !(200..300).contains(&status) {
                    return Err(format!("health check returned HTTP {status}"));
                }
                Ok(())
            } else {
                let topo = client.topology().await.map_err(|e| e.to_string())?;
                if opts.json {
                    write_json(
                        out,
                        &json!({
                            "source": "compact-v2",
                            "status": "ok",
                            "placement_epoch": topo.placement_epoch,
                            "nodes": topo.nodes.len(),
                        }),
                    )
                } else {
                    write_line(
                        out,
                        &format!(
                            "ok placement_epoch={} nodes={}",
                            topo.placement_epoch,
                            topo.nodes.len()
                        ),
                    )
                }
            }
        }
        Cmd::Ready => {
            let addr = opts
                .metrics_addr
                .as_deref()
                .ok_or_else(|| "ready requires --metrics-addr <host:port>".to_string())?;
            let (status, body) =
                Box::pin(http_get(addr, "/readyz", opts.timeout_ms, &opts.security)).await?;
            if opts.json {
                write_json(
                    out,
                    &json!({ "source": "http", "path": "/readyz", "status": status, "body": body.trim_end() }),
                )?;
            } else {
                write_line(out, body.trim_end())?;
            }
            if !(200..300).contains(&status) {
                return Err(format!("readiness check returned HTTP {status}"));
            }
            Ok(())
        }
        Cmd::Metrics => {
            if let Some(addr) = opts.metrics_addr.as_deref() {
                let (status, body) =
                    Box::pin(http_get(addr, "/metrics", opts.timeout_ms, &opts.security)).await?;
                if opts.json {
                    write_json(
                        out,
                        &json!({ "source": "http", "path": "/metrics", "status": status, "body": body }),
                    )?;
                } else {
                    write!(out, "{body}").map_err(|e| e.to_string())?;
                    if !body.ends_with('\n') {
                        writeln!(out).map_err(|e| e.to_string())?;
                    }
                }
                if !(200..300).contains(&status) {
                    return Err(format!("metrics endpoint returned HTTP {status}"));
                }
                Ok(())
            } else if let Some(grpc_addr) = opts.grpc_addr.as_deref() {
                let metrics = Box::pin(fetch_grpc_metrics(
                    grpc_addr,
                    opts.timeout_ms,
                    opts.security.auth_token.as_ref(),
                ))
                .await?;
                if opts.json {
                    let mut map = match metrics_proto_to_json(&metrics) {
                        Value::Object(m) => m,
                        _ => Map::new(),
                    };
                    map.insert("source".to_string(), json!("grpc"));
                    write_json(out, &Value::Object(map))
                } else {
                    write_line(
                        out,
                        &format!(
                            "mode={} version={} ready={} draining={} keys_count={} logical_bytes={} grpc_commands_total={}",
                            metrics.mode,
                            metrics.version,
                            metrics.ready,
                            metrics.draining,
                            metrics.keys_count,
                            metrics.logical_bytes,
                            metrics.grpc_commands_total
                        ),
                    )
                }
            } else {
                write_client_metrics(client, opts, out)
            }
        }
        Cmd::Admin { action } => Box::pin(execute_admin_command(action, opts, out)).await,
        Cmd::Repl => Err("repl cannot be nested inside an active repl session".to_string()),
    }
}

fn write_opt_bytes(
    key: &[u8],
    item: Option<Vec<u8>>,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    if opts.json {
        write_json(
            out,
            &json!({
                "key": format_bytes(key, opts.hex),
                "found": item.is_some(),
                "value": item.as_deref().map(|b| format_bytes(b, opts.hex)),
            }),
        )
    } else {
        match item {
            Some(b) => write_line(out, &format_bytes(&b, opts.hex)),
            None => write_line(out, "(nil)"),
        }
    }
}

fn write_bytes_list(
    key: &[u8],
    items: Vec<Vec<u8>>,
    opts: &OutputOpts,
    out: &mut impl Write,
) -> Result<(), String> {
    if opts.json {
        write_json(
            out,
            &json!({
                "key": format_bytes(key, opts.hex),
                "items": items.iter().map(|b| format_bytes(b, opts.hex)).collect::<Vec<_>>(),
            }),
        )
    } else {
        for item in items {
            write_line(out, &format_bytes(&item, opts.hex))?;
        }
        Ok(())
    }
}

fn write_repl_help(out: &mut impl Write) -> Result<(), String> {
    writeln!(
        out,
        "HomeKV REPL commands (reuses persistent HomeKvClient & IdempotencySession):\n\
         \x20 get <keys...> | get-meta <key> | inspect <key>\n\
         \x20 set [--nx|--xx|--if-version N|--if-value-eq V] [--ttl-ms MS|--keep-ttl|--clear-ttl] [--return-prev] <k=v... | k v>\n\
         \x20 del [--if-version N|--if-value-eq V] [--return-prev] <keys...>\n\
         \x20 exists <key> | ttl <key> [--ms] | expire <key> <ttl> [--ms] | persist <key>\n\
         \x20 incr <key> [delta] | decr <key> [delta]\n\
         \x20 hset <key> <f=v... | f v> | hget <key> <f> | hdel <key> <f...> | hgetall <key> | hlen <key> | hincrby <key> <f> <d>\n\
         \x20 lpush/rpush <key> <v...> | lpop/rpop <key> [n] | lrange <key> <start> <stop> | llen <key>\n\
         \x20 sadd/srem <key> <m...> | smembers <key> | sismember <key> <m> | scard <key>\n\
         \x20 zadd <key> <score member...> | zrem <key> <m...> | zscore <key> <m> | zrange <key> <start> <stop> | zcard <key> | zincrby <key> <d> <m>\n\
         \x20 topology | client-metrics | health | ready | metrics\n\
         \x20 admin status | shard --shard-id N | drain | transfer-leader --shard-id N --target-node-id ID | reload-tls\n\
         \x20 help | quit | exit"
    )
    .map_err(|e| e.to_string())
}

async fn run_repl_with_io<R, W, E>(
    client: &HomeKvClient,
    base_opts: &OutputOpts,
    mut reader: R,
    interactive: bool,
    out: &mut W,
    err: &mut E,
) -> Result<(), String>
where
    R: BufRead,
    W: Write,
    E: Write,
{
    let mut line = String::new();
    loop {
        if interactive {
            write!(out, "hkvctl> ").map_err(|e| e.to_string())?;
            out.flush().map_err(|e| e.to_string())?;
        }
        line.clear();
        let read = reader.read_line(&mut line).map_err(|e| e.to_string())?;
        if read == 0 {
            break;
        }
        let tokens = match tokenize_repl_line(&line) {
            Ok(t) => t,
            Err(parse_err) => {
                writeln!(err, "error: {parse_err}").map_err(|e| e.to_string())?;
                continue;
            }
        };
        if tokens.is_empty() {
            continue;
        }
        match tokens[0].as_str() {
            "quit" | "exit" => break,
            "help" if tokens.len() == 1 => {
                write_repl_help(out)?;
                continue;
            }
            _ => {}
        }
        let parsed = match ReplArgs::try_parse_from(&tokens) {
            Ok(p) => p,
            Err(clap_err) => {
                use clap::error::ErrorKind;
                match clap_err.kind() {
                    ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => {
                        write!(out, "{clap_err}").map_err(|e| e.to_string())?;
                    }
                    _ => {
                        write!(err, "{clap_err}").map_err(|e| e.to_string())?;
                    }
                }
                continue;
            }
        };
        let cmd_opts = OutputOpts {
            hex: base_opts.hex || parsed.hex,
            json: base_opts.json || parsed.json,
            timeout_ms: parsed.timeout_ms.unwrap_or(base_opts.timeout_ms),
            metrics_addr: parsed
                .metrics_addr
                .or_else(|| base_opts.metrics_addr.clone()),
            grpc_addr: parsed.grpc_addr.or_else(|| base_opts.grpc_addr.clone()),
            security: base_opts.security.clone(),
        };
        if let Err(cmd_err) = execute_command(client, parsed.cmd, &cmd_opts, out).await {
            writeln!(err, "error: {cmd_err}").map_err(|e| e.to_string())?;
        }
        out.flush().map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let args = Args::parse();
    let result = async {
        // Read HOMEKV_AUTH_TOKEN directly (not via clap `env = ...`) so secrets never appear in --help or parse errors.
        let env_token = std::env::var(AUTH_TOKEN_ENV).ok();
        let security = build_client_security(
            args.tls_cert,
            args.tls_key,
            args.tls_ca_cert,
            args.tls_server_name,
            args.tls_handshake_timeout_ms,
            args.auth_token_file,
            env_token.as_deref(),
        )?;
        let opts = OutputOpts {
            hex: args.hex,
            json: args.json,
            timeout_ms: args.timeout_ms,
            metrics_addr: args.metrics_addr,
            grpc_addr: args.grpc_addr,
            security: security.clone(),
        };
        let mut stdout = io::stdout().lock();
        let mut stderr = io::stderr().lock();
        if let Cmd::Admin { action } = args.cmd {
            return execute_admin_command(action, &opts, &mut stdout).await;
        }
        let endpoints = resolve_endpoints(&args.host, args.port, args.endpoints.as_deref())?;
        let config = build_client_config(endpoints, opts.timeout_ms, args.idempotency.into())?;
        let client = if security.uses_custom_transport() {
            let transport = TlsClientTransport::new(
                security.connector.clone(),
                security.server_name.clone(),
                security.auth_token.clone(),
                security.handshake_timeout,
            )
            .map_err(|e| e.to_string())?;
            HomeKvClient::with_transport(config, Arc::new(transport)).map_err(|e| e.to_string())?
        } else {
            HomeKvClient::connect(config)
                .await
                .map_err(|e| e.to_string())?
        };
        match args.cmd {
            Cmd::Repl => {
                let stdin = io::stdin();
                let interactive = stdin.is_terminal();
                run_repl_with_io(
                    &client,
                    &opts,
                    stdin.lock(),
                    interactive,
                    &mut stdout,
                    &mut stderr,
                )
                .await
            }
            cmd => execute_command(&client, cmd, &opts, &mut stdout).await,
        }
    }
    .await;

    if let Err(err) = result {
        eprintln!("error: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use homekv::data_plane::CodecLimitsV2;
    use homekv::data_plane_runtime::RuntimeLimits;
    use homekv::single_node::{SingleNodeConfig, SingleNodeEngine};
    use tokio::net::TcpListener;

    fn default_opts() -> OutputOpts {
        OutputOpts {
            hex: false,
            json: false,
            timeout_ms: 5_000,
            metrics_addr: None,
            grpc_addr: None,
            security: ClientSecurity::plain(5_000),
        }
    }

    async fn run_cmd_str(
        client: &HomeKvClient,
        argv: &[&str],
        opts: &OutputOpts,
    ) -> Result<String, String> {
        let parsed = ReplArgs::try_parse_from(argv).map_err(|e| e.to_string())?;
        let mut out = Vec::new();
        execute_command(client, parsed.cmd, opts, &mut out).await?;
        Ok(String::from_utf8(out).expect("CLI output must be valid UTF-8"))
    }

    #[test]
    fn clap_debug_assert_no_flag_conflicts() {
        Args::command().debug_assert();
        ReplArgs::command().debug_assert();

        let parsed = Args::try_parse_from(["hkvctl", "-h", "10.0.0.2", "-p", "20010", "get", "k"])
            .expect("-h/-p should parse host and port");
        assert_eq!(parsed.host, "10.0.0.2");
        assert_eq!(parsed.port, 20010);

        let help_err = Args::try_parse_from(["hkvctl", "--help"]).expect_err("--help renders help");
        assert_eq!(help_err.kind(), clap::error::ErrorKind::DisplayHelp);

        let sub_help =
            Args::try_parse_from(["hkvctl", "get", "--help"]).expect_err("subcmd --help renders");
        assert_eq!(sub_help.kind(), clap::error::ErrorKind::DisplayHelp);

        let neg = Args::try_parse_from(["hkvctl", "lrange", "mylist", "0", "-1", "--json"])
            .expect("negative index with trailing flag should parse");
        assert!(neg.json);
        assert!(matches!(
            neg.cmd,
            Cmd::Lrange {
                start: 0,
                stop: -1,
                ..
            }
        ));

        let zadd = Args::try_parse_from(["hkvctl", "zadd", "zs", "-2.5", "m1", "3.0", "m2"])
            .expect("negative zadd score should parse");
        assert!(matches!(zadd.cmd, Cmd::Zadd { .. }));
    }

    #[test]
    fn repl_tokenizer_handles_quotes_escapes_and_errors() {
        assert_eq!(tokenize_repl_line("   ").unwrap(), Vec::<String>::new());
        assert_eq!(
            tokenize_repl_line("  # comment line").unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            tokenize_repl_line(r#"set "my key" 'a b c' k="x\"y\nz" escaped\ val"#).unwrap(),
            vec!["set", "my key", "a b c", "k=x\"y\nz", "escaped val"]
        );
        assert_eq!(
            tokenize_repl_line("set '' \"\"").unwrap(),
            vec!["set", "", ""]
        );
        assert!(tokenize_repl_line("get 'unterminated").is_err());
        assert!(tokenize_repl_line("get \"unterminated").is_err());
        assert!(tokenize_repl_line("get trailing\\").is_err());
        assert!(tokenize_repl_line("get \"trailing\\").is_err());
    }

    #[test]
    fn split_once_kv_parser_preserves_equals_and_rejects_malformed() {
        assert_eq!(parse_kv_pair("k=a=b=c").unwrap(), ("k", "a=b=c"));
        assert_eq!(parse_kv_pair("k=").unwrap(), ("k", ""));
        assert!(parse_kv_pair("missing_equals").is_err());
        assert!(parse_kv_pair("=empty_key").is_err());

        assert_eq!(
            parse_pairs_args(&["k=a=b=c".into()], "set").unwrap(),
            vec![("k".into(), "a=b=c".into())]
        );
        assert_eq!(
            parse_pairs_args(&["mykey".into(), "myval".into()], "set").unwrap(),
            vec![("mykey".into(), "myval".into())]
        );
        assert_eq!(
            parse_pairs_args(&["mykey".into(), "a=b=c".into()], "set").unwrap(),
            vec![("mykey".into(), "a=b=c".into())]
        );
        assert_eq!(
            parse_pairs_args(&["k1=v1".into(), "k2=x=y=z".into()], "set").unwrap(),
            vec![("k1".into(), "v1".into()), ("k2".into(), "x=y=z".into())]
        );
        assert!(parse_pairs_args(&["k1=v1".into(), "bad".into()], "set").is_err());
        assert!(parse_pairs_args(&["lonely".into()], "set").is_err());
        assert!(parse_pairs_args(&[], "set").is_err());
    }

    #[test]
    fn lossless_binary_and_hex_formatting() {
        let non_utf8 = [0xff_u8, 0x00, 0xfe];
        assert_eq!(format_bytes(&non_utf8, false), "0xff00fe");
        assert_eq!(format_bytes(&non_utf8, true), "0xff00fe");
        assert_eq!(bytes_encoding(&non_utf8, false), "hex");

        assert_eq!(format_bytes(b"hello", false), "hello");
        assert_eq!(format_bytes(b"hello", true), "0x68656c6c6f");
        assert_eq!(bytes_encoding(b"hello", false), "utf8");
        assert_eq!(bytes_encoding(b"hello", true), "hex");

        assert_eq!(
            decode_input_bytes("0xFF00fe", true).unwrap(),
            vec![0xff, 0x00, 0xfe]
        );
        assert_eq!(decode_input_bytes("binkey", true).unwrap(), b"binkey");
        assert_eq!(decode_input_bytes("0xff", false).unwrap(), b"0xff");
        assert!(decode_input_bytes("0xabc", true).is_err());
        assert!(decode_input_bytes("0xzz", true).is_err());

        let val = DataValue::Bytes(non_utf8.to_vec());
        assert_eq!(format_data_value(&val, false), "0xff00fe");
        assert_eq!(data_value_to_json(&val, false)["value"], json!("0xff00fe"));
    }

    #[test]
    fn endpoint_resolution_and_http_target_validation() {
        assert_eq!(
            resolve_endpoints("127.0.0.1", 20003, None).unwrap(),
            vec!["127.0.0.1:20003"]
        );
        assert_eq!(
            resolve_endpoints("::1", 20003, None).unwrap(),
            vec!["[::1]:20003"]
        );
        assert_eq!(
            resolve_endpoints("ignored", 1, Some(" 10.0.0.1:20003 , 10.0.0.2:20003 ")).unwrap(),
            vec!["10.0.0.1:20003", "10.0.0.2:20003"]
        );
        assert!(resolve_endpoints("127.0.0.1", 20003, Some(" , ")).is_err());
        assert_eq!(
            parse_http_target("http://127.0.0.1:20004/healthz").unwrap(),
            "127.0.0.1:20004"
        );
        assert!(parse_http_target("https://127.0.0.1:20004").is_err());
        assert!(parse_http_target("127.0.0.1").is_err());
    }

    #[tokio::test]
    async fn live_tcp_v2_round_trip_and_piped_repl_session() {
        let engine = SingleNodeEngine::start(SingleNodeConfig::default());
        let handle = engine
            .start_data_plane_v2(
                "127.0.0.1:0",
                CodecLimitsV2::default(),
                RuntimeLimits::default(),
            )
            .await
            .expect("start data plane v2 listener");
        let cfg = build_client_config(
            vec![handle.endpoint()],
            5_000,
            IdempotencyMode::DefaultNonIdempotent,
        )
        .unwrap();
        let client = HomeKvClient::connect(cfg).await.expect("connect client");
        let opts = default_opts();
        let json_opts = OutputOpts {
            json: true,
            ..default_opts()
        };
        let hex_opts = OutputOpts {
            hex: true,
            ..default_opts()
        };

        // Strings, '=' preservation, positional form, CAS, TTL, and return-prev.
        assert!(run_cmd_str(&client, &["set", "eqk=a=b=c"], &opts)
            .await
            .unwrap()
            .starts_with("OK version=1"));
        assert_eq!(
            run_cmd_str(&client, &["get", "eqk"], &opts).await.unwrap(),
            "a=b=c\n"
        );
        assert!(run_cmd_str(&client, &["set", "posk", "posval"], &opts)
            .await
            .unwrap()
            .starts_with("OK version=1"));
        assert!(
            run_cmd_str(&client, &["set", "--nx", "posk", "nope"], &opts)
                .await
                .unwrap()
                .starts_with("NOT_APPLIED")
        );
        assert!(
            run_cmd_str(&client, &["set", "--xx", "missing", "nope"], &opts)
                .await
                .unwrap()
                .starts_with("NOT_APPLIED")
        );
        assert!(run_cmd_str(
            &client,
            &["set", "--if-version", "99", "posk", "nope"],
            &opts
        )
        .await
        .unwrap()
        .starts_with("NOT_APPLIED"));
        let prev = run_cmd_str(
            &client,
            &["set", "--if-version", "1", "--return-prev", "posk", "v2"],
            &opts,
        )
        .await
        .unwrap();
        assert!(prev.contains("OK version=2 prev=posval"), "got: {prev}");
        let meta_json: Value = serde_json::from_str(
            &run_cmd_str(&client, &["get-meta", "posk"], &json_opts)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(meta_json["value"], json!("v2"));
        assert_eq!(meta_json["version"], json!(2));
        let insp_json: Value = serde_json::from_str(
            &run_cmd_str(&client, &["inspect", "posk"], &json_opts)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(insp_json["type"], json!("bytes"));
        assert!(run_cmd_str(
            &client,
            &["set", "--ttl-ms", "60000", "ttlk", "alive"],
            &opts
        )
        .await
        .is_ok());
        let ttl_secs: i64 = run_cmd_str(&client, &["ttl", "ttlk"], &opts)
            .await
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(ttl_secs > 0, "expected positive ttl, got {ttl_secs}");
        run_cmd_str(&client, &["set", "--keep-ttl", "ttlk", "alive2"], &opts)
            .await
            .unwrap();
        let ttl_after: i64 = run_cmd_str(&client, &["ttl", "ttlk"], &opts)
            .await
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(ttl_after > 0, "keep-ttl should preserve expiration");
        assert_eq!(
            run_cmd_str(&client, &["persist", "ttlk"], &opts)
                .await
                .unwrap(),
            "1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["ttl", "ttlk"], &opts).await.unwrap(),
            "-1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["expire", "ttlk", "30"], &opts)
                .await
                .unwrap(),
            "1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["exists", "ttlk"], &opts)
                .await
                .unwrap(),
            "1\n"
        );
        let del_prev = run_cmd_str(
            &client,
            &["del", "--if-version", "2", "--return-prev", "posk"],
            &opts,
        )
        .await
        .unwrap();
        assert!(del_prev.contains("DELETED") && del_prev.contains("prev=v2"));
        assert_eq!(
            run_cmd_str(&client, &["exists", "posk"], &opts)
                .await
                .unwrap(),
            "0\n"
        );

        // Lossless binary round-trip with --hex and without --hex.
        run_cmd_str(&client, &["set", "binkey", "0xff00fe"], &hex_opts)
            .await
            .unwrap();
        assert_eq!(
            run_cmd_str(&client, &["get", "binkey"], &opts)
                .await
                .unwrap(),
            "0xff00fe\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["get", "binkey"], &hex_opts)
                .await
                .unwrap(),
            "0xff00fe\n"
        );

        // Counters.
        assert_eq!(
            run_cmd_str(&client, &["incr", "ctr"], &opts).await.unwrap(),
            "1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["incr", "ctr", "4"], &opts)
                .await
                .unwrap(),
            "5\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["decr", "ctr"], &opts).await.unwrap(),
            "4\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["decr", "ctr", "10"], &opts)
                .await
                .unwrap(),
            "-6\n"
        );

        // Hash.
        assert_eq!(
            run_cmd_str(&client, &["hset", "h1", "f1=a=b", "f2=v2"], &opts)
                .await
                .unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["hget", "h1", "f1"], &opts)
                .await
                .unwrap(),
            "a=b\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["hlen", "h1"], &opts).await.unwrap(),
            "2\n"
        );
        let hall: Value = serde_json::from_str(
            &run_cmd_str(&client, &["hgetall", "h1"], &json_opts)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(hall["entries"]["f1"], json!("a=b"));
        assert_eq!(
            run_cmd_str(&client, &["hdel", "h1", "f2"], &opts)
                .await
                .unwrap(),
            "1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["hincrby", "h1", "n", "7"], &opts)
                .await
                .unwrap(),
            "7\n"
        );

        // List.
        assert_eq!(
            run_cmd_str(&client, &["rpush", "l1", "b", "c"], &opts)
                .await
                .unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["lpush", "l1", "a"], &opts)
                .await
                .unwrap(),
            "3\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["lrange", "l1", "0", "-1"], &opts)
                .await
                .unwrap(),
            "a\nb\nc\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["llen", "l1"], &opts).await.unwrap(),
            "3\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["lpop", "l1"], &opts).await.unwrap(),
            "a\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["rpop", "l1"], &opts).await.unwrap(),
            "c\n"
        );

        // Set.
        assert_eq!(
            run_cmd_str(&client, &["sadd", "s1", "x", "y", "x"], &opts)
                .await
                .unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["sismember", "s1", "x"], &opts)
                .await
                .unwrap(),
            "1\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["scard", "s1"], &opts).await.unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["smembers", "s1"], &opts)
                .await
                .unwrap(),
            "x\ny\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["srem", "s1", "y"], &opts)
                .await
                .unwrap(),
            "1\n"
        );

        // ZSet.
        assert_eq!(
            run_cmd_str(&client, &["zadd", "z1", "-2.5", "m1", "10", "m2"], &opts)
                .await
                .unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["zscore", "z1", "m1"], &opts)
                .await
                .unwrap(),
            "-2.5\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["zrange", "z1", "0", "-1"], &opts)
                .await
                .unwrap(),
            "m1 -2.5\nm2 10\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["zcard", "z1"], &opts).await.unwrap(),
            "2\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["zincrby", "z1", "5", "m1"], &opts)
                .await
                .unwrap(),
            "2.5\n"
        );
        assert_eq!(
            run_cmd_str(&client, &["zrem", "z1", "m2"], &opts)
                .await
                .unwrap(),
            "1\n"
        );

        // Topology & client-metrics.
        let topo_json: Value = serde_json::from_str(
            &run_cmd_str(&client, &["topology"], &json_opts)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(topo_json["placement_epoch"], json!(1));
        assert_eq!(topo_json["nodes"].as_array().unwrap().len(), 1);
        let metrics_json: Value = serde_json::from_str(
            &run_cmd_str(&client, &["client-metrics"], &json_opts)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(metrics_json["client_id"], json!(client.client_id()));
        assert!(metrics_json["requests_succeeded"].as_u64().unwrap() > 20);
        assert!(run_cmd_str(&client, &["health"], &opts)
            .await
            .unwrap()
            .starts_with("ok "));
        assert!(run_cmd_str(&client, &["metrics"], &opts)
            .await
            .unwrap()
            .contains("requests_total="));

        // Piped REPL reusing the same HomeKvClient & IdempotencySession, surviving domain/syntax errors.
        let cid_before = client.client_id();
        let tokens_before = client.metrics().idempotency_tokens_minted;
        let script = "\
# piped script
set \"repl key\" \"hello world\"
get \"repl key\"
set eq=1=2=3
get eq
incr repl_ctr 5
incr eqk
bogus-command
get 'unclosed
incr repl_ctr 2
get repl_ctr
client-metrics --json
quit
";
        let mut repl_out = Vec::new();
        let mut repl_err = Vec::new();
        run_repl_with_io(
            &client,
            &opts,
            io::Cursor::new(script.as_bytes()),
            false,
            &mut repl_out,
            &mut repl_err,
        )
        .await
        .expect("piped repl must exit cleanly despite domain/syntax errors");

        let out_str = String::from_utf8(repl_out).unwrap();
        let err_str = String::from_utf8(repl_err).unwrap();
        assert!(out_str.contains("hello world"), "repl out: {out_str}");
        assert!(out_str.contains("1=2=3"), "repl out: {out_str}");
        assert!(out_str.contains("\n7\n"), "repl out: {out_str}");
        assert!(err_str.contains("WRONGTYPE"), "repl err: {err_str}");
        assert!(
            err_str.contains("unclosed single quote"),
            "repl err: {err_str}"
        );
        assert!(err_str.contains("bogus-command"), "repl err: {err_str}");

        let repl_metrics_line = out_str
            .lines()
            .find(|l| l.starts_with('{'))
            .expect("client-metrics --json line in repl output");
        let repl_metrics: Value = serde_json::from_str(repl_metrics_line).unwrap();
        assert_eq!(repl_metrics["client_id"], json!(cid_before));
        let tokens_after = repl_metrics["idempotency_tokens_minted"].as_u64().unwrap();
        assert!(
            tokens_after >= tokens_before + 2,
            "expected idempotency session to advance across REPL incr commands: before={tokens_before}, after={tokens_after}"
        );

        // HTTP /healthz, /readyz, /metrics check via mock TCP server.
        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_addr = http_listener.local_addr().unwrap().to_string();
        let http_task = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut sock, _) = http_listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let resp = if req.starts_with("GET /healthz ") {
                    let b = r#"{"status":"ok"}"#;
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    )
                } else if req.starts_with("GET /readyz ") {
                    let b = r#"{"status":"draining"}"#;
                    format!("HTTP/1.1 503 Service Unavailable\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}", b.len())
                } else {
                    let b = "homekv_up 1\n";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{b}",
                        b.len()
                    )
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
                sock.shutdown().await.unwrap();
            }
        });
        let http_opts = OutputOpts {
            metrics_addr: Some(http_addr),
            ..default_opts()
        };
        assert_eq!(
            run_cmd_str(&client, &["health"], &http_opts).await.unwrap(),
            "{\"status\":\"ok\"}\n"
        );
        assert!(run_cmd_str(&client, &["ready"], &http_opts)
            .await
            .unwrap_err()
            .contains("503"));
        assert_eq!(
            run_cmd_str(&client, &["metrics"], &http_opts)
                .await
                .unwrap(),
            "homekv_up 1\n"
        );
        http_task.await.unwrap();

        handle.shutdown().await;
        engine.shutdown().await.unwrap();
    }

    #[test]
    fn security_cli_flags_aliases_and_validation_fail_closed() {
        Args::command().debug_assert();
        let help = Args::command().render_help().to_string();
        assert!(help.contains("--tls-cert"));
        assert!(help.contains("--tls-ca-cert"));
        assert!(help.contains("--auth-token-file"));
        assert!(help.contains("plaintext only"));
        assert!(!help.contains("secret-value"));

        // Kebab-case canonical flags.
        let kebab = Args::try_parse_from([
            "hkvctl",
            "--tls-cert",
            "/tmp/client.pem",
            "--tls-key",
            "/tmp/client.key",
            "--tls-ca-cert",
            "/tmp/ca.pem",
            "--tls-handshake-timeout-ms",
            "2500",
            "--tls-server-name",
            "homekv.internal",
            "--auth-token-file",
            "/tmp/tok.txt",
            "get",
            "k",
        ])
        .unwrap();
        assert_eq!(kebab.tls_cert, Some(PathBuf::from("/tmp/client.pem")));
        assert_eq!(kebab.tls_key, Some(PathBuf::from("/tmp/client.key")));
        assert_eq!(kebab.tls_ca_cert, Some(PathBuf::from("/tmp/ca.pem")));
        assert_eq!(kebab.tls_handshake_timeout_ms, 2500);
        assert_eq!(kebab.tls_server_name.as_deref(), Some("homekv.internal"));
        assert_eq!(kebab.auth_token_file, Some(PathBuf::from("/tmp/tok.txt")));

        // Snake-case aliases matching homekv.rs.
        let snake = Args::try_parse_from([
            "hkvctl",
            "--tls_cert",
            "/tmp/client.pem",
            "--tls_key",
            "/tmp/client.key",
            "--tls_ca_cert",
            "/tmp/ca.pem",
            "--tls_handshake_timeout_ms",
            "1500",
            "--tls_server_name",
            "homekv.internal",
            "--auth_tokens_file",
            "/tmp/tok.txt",
            "get",
            "k",
        ])
        .unwrap();
        assert_eq!(snake.tls_cert, Some(PathBuf::from("/tmp/client.pem")));
        assert_eq!(snake.tls_handshake_timeout_ms, 1500);
        assert_eq!(snake.auth_token_file, Some(PathBuf::from("/tmp/tok.txt")));

        // Fail-closed validation checks.
        assert!(build_client_security(
            Some(PathBuf::from("/tmp/c.pem")),
            None,
            Some(PathBuf::from("/tmp/ca.pem")),
            None,
            5_000,
            None,
            None,
        )
        .is_err());
        assert!(build_client_security(
            Some(PathBuf::from("/tmp/c.pem")),
            Some(PathBuf::from("/tmp/k.pem")),
            None,
            None,
            5_000,
            None,
            None,
        )
        .is_err());
        assert!(build_client_security(
            None,
            None,
            None,
            Some("srv".into()),
            5_000,
            None,
            None,
        )
        .is_err());
        assert!(build_client_security(None, None, None, None, 0, None, None).is_err());
        assert!(build_client_security(None, None, None, None, 60_001, None, None).is_err());

        // Short invalid env token must fail closed without leaking token bytes.
        let bad_tok = "tiny-bad";
        let err = build_client_security(None, None, None, None, 5_000, None, Some(bad_tok))
            .unwrap_err();
        assert!(!err.contains(bad_tok));

        // Valid env token is redacted in Debug.
        let good_tok = "client-secret-token-0123456789";
        let sec = build_client_security(None, None, None, None, 5_000, None, Some(good_tok))
            .unwrap();
        assert!(sec.uses_custom_transport());
        assert!(!format!("{sec:?}").contains(good_tok));
        assert!(format!("{sec:?}").contains("<redacted>"));

        // HTTPS target parsing rules.
        assert_eq!(
            parse_http_target_for_tls("https://127.0.0.1:20004/metrics", true).unwrap(),
            "127.0.0.1:20004"
        );
        assert_eq!(
            parse_http_target_for_tls("127.0.0.1:20004", true).unwrap(),
            "127.0.0.1:20004"
        );
        assert!(parse_http_target_for_tls("http://127.0.0.1:20004/metrics", true).is_err());
        assert!(parse_http_target_for_tls("https://127.0.0.1:20004/metrics", false).is_err());
    }
}
