use std::sync::Arc;
use std::time::Duration;

use crate::config::{Config, Role};
use crate::rdb::EMPTY_RDB;
use crate::replication::ReplicationManager;
use crate::resp::RespValue;
use crate::storage::{now_ms, PubSubBroker, Store, StreamEntry, StreamId};

/// Shared server state accessible across all client connections and background threads.
pub struct SharedState {
    pub config: Config,
    pub store: Store,
    pub replication: ReplicationManager,
    pub pubsub: PubSubBroker,
}

impl SharedState {
    pub fn new(config: Config) -> Self {
        Self {
            config,
            store: Store::new(),
            replication: ReplicationManager::new(),
            pubsub: PubSubBroker::new(),
        }
    }
}

/// Outcome of executing a single command.
pub enum CommandOutcome {
    /// Normal single RESP response.
    Reply(RespValue),
    /// Multiple RESP frames to send sequentially (e.g., `PSYNC` -> `+FULLRESYNC` + RDB file)
    /// and promote this connection into a replica stream.
    PromoteReplica(Vec<RespValue>),
}

/// Returns `true` if the command mutates state and should be propagated to replicas by a master.
pub fn is_write_command(cmd_upper: &[u8]) -> bool {
    matches!(
        cmd_upper,
        b"SET" | b"INCR" | b"RPUSH" | b"LPUSH" | b"LPOP" | b"XADD" | b"ZADD" | b"ZREM"
    )
}

/// Execute a non-transactional, non-subscribed command against `SharedState`.
/// When `allow_propagate` is `true` and this server is a master, write commands are propagated.
pub fn execute_command(
    args: &[Vec<u8>],
    state: &Arc<SharedState>,
    allow_propagate: bool,
) -> CommandOutcome {
    if args.is_empty() {
        return CommandOutcome::Reply(RespValue::error("ERR empty command"));
    }

    let cmd = args[0].to_ascii_uppercase();
    let reply = match cmd.as_slice() {
        b"PING" => {
            if args.len() >= 2 {
                RespValue::BulkString(args[1].clone())
            } else {
                RespValue::pong()
            }
        }
        b"ECHO" => {
            if args.len() != 2 {
                RespValue::error("ERR wrong number of arguments for 'echo' command")
            } else {
                RespValue::BulkString(args[1].clone())
            }
        }
        b"SET" => handle_set(args, state),
        b"GET" => handle_get(args, state),
        b"TYPE" => handle_type(args, state),
        b"KEYS" => handle_keys(args, state),
        b"CONFIG" => handle_config(args, state),
        b"INCR" => handle_incr(args, state),
        b"INFO" => handle_info(args, state),

        // Lists
        b"RPUSH" => handle_rpush(args, state),
        b"LPUSH" => handle_lpush(args, state),
        b"LRANGE" => handle_lrange(args, state),
        b"LLEN" => handle_llen(args, state),
        b"LPOP" => handle_lpop(args, state),
        b"BLPOP" => handle_blpop(args, state),

        // Streams
        b"XADD" => handle_xadd(args, state),
        b"XRANGE" => handle_xrange(args, state),
        b"XREAD" => handle_xread(args, state),

        // Replication
        b"REPLCONF" => handle_replconf(args),
        b"PSYNC" => {
            let fullresync = RespValue::simple(format!(
                "FULLRESYNC {} 0",
                state.config.master_replid
            ));
            let rdb_frame = RespValue::RdbFile(EMPTY_RDB.to_vec());
            return CommandOutcome::PromoteReplica(vec![fullresync, rdb_frame]);
        }
        b"WAIT" => handle_wait(args, state),

        // Pub/Sub
        b"PUBLISH" => handle_publish(args, state),

        // Sorted Sets
        b"ZADD" => handle_zadd(args, state),
        b"ZRANK" => handle_zrank(args, state),
        b"ZRANGE" => handle_zrange(args, state),
        b"ZCARD" => handle_zcard(args, state),
        b"ZSCORE" => handle_zscore(args, state),
        b"ZREM" => handle_zrem(args, state),

        other => RespValue::error(format!(
            "ERR unknown command '{}'",
            String::from_utf8_lossy(other)
        )),
    };

    if allow_propagate
        && state.config.is_master()
        && is_write_command(&cmd)
        && !matches!(reply, RespValue::Error(_))
    {
        let raw = RespValue::Array(
            args.iter()
                .map(|a| RespValue::BulkString(a.clone()))
                .collect(),
        )
        .encode();
        state.replication.propagate(&raw);
    }

    CommandOutcome::Reply(reply)
}

fn handle_set(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'set' command");
    }
    let key = args[1].clone();
    let val = args[2].clone();
    let mut expires_at_ms = None;

    let mut i = 3;
    while i < args.len() {
        let opt = args[i].to_ascii_uppercase();
        match opt.as_slice() {
            b"PX" => {
                let Some(ms_bytes) = args.get(i + 1) else {
                    return RespValue::error("ERR syntax error");
                };
                let Ok(ms) = std::str::from_utf8(ms_bytes)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or(())
                else {
                    return RespValue::error("ERR value is not an integer or out of range");
                };
                expires_at_ms = Some(now_ms().saturating_add(ms));
                i += 2;
            }
            b"EX" => {
                let Some(s_bytes) = args.get(i + 1) else {
                    return RespValue::error("ERR syntax error");
                };
                let Ok(secs) = std::str::from_utf8(s_bytes)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or(())
                else {
                    return RespValue::error("ERR value is not an integer or out of range");
                };
                expires_at_ms = Some(now_ms().saturating_add(secs.saturating_mul(1000)));
                i += 2;
            }
            _ => return RespValue::error("ERR syntax error"),
        }
    }

    state.store.set(key, val, expires_at_ms);
    RespValue::ok()
}

fn handle_get(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'get' command");
    }
    match state.store.get(&args[1]) {
        Ok(Some(v)) => RespValue::BulkString(v),
        Ok(None) => RespValue::NullBulkString,
        Err(e) => RespValue::error(e),
    }
}

fn handle_type(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'type' command");
    }
    RespValue::simple(state.store.key_type(&args[1]))
}

fn handle_keys(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'keys' command");
    }
    let pattern = String::from_utf8_lossy(&args[1]);
    let keys = state.store.keys(&pattern);
    RespValue::Array(keys.into_iter().map(RespValue::BulkString).collect())
}

fn handle_config(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 || !args[1].eq_ignore_ascii_case(b"GET") {
        return RespValue::error("ERR unsupported CONFIG subcommand");
    }
    let param = String::from_utf8_lossy(&args[2]).to_ascii_lowercase();
    let mut items = Vec::new();
    match param.as_str() {
        "dir" => {
            if let Some(d) = &state.config.dir {
                items.push(RespValue::bulk_str("dir"));
                items.push(RespValue::bulk_str(d));
            }
        }
        "dbfilename" => {
            if let Some(f) = &state.config.dbfilename {
                items.push(RespValue::bulk_str("dbfilename"));
                items.push(RespValue::bulk_str(f));
            }
        }
        _ => {}
    }
    RespValue::Array(items)
}

fn handle_incr(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'incr' command");
    }
    match state.store.incr(args[1].clone()) {
        Ok(n) => RespValue::Integer(n),
        Err(e) => RespValue::error(e),
    }
}

fn handle_info(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    let _section = args.get(1);
    let role_str = match state.config.role {
        Role::Master => "master",
        Role::Slave { .. } => "slave",
    };
    let body = format!(
        "# Replication\r\nrole:{role_str}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n",
        state.config.master_replid,
        state.replication.master_offset()
    );
    RespValue::bulk_str(&body)
}

fn handle_rpush(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'rpush' command");
    }
    match state.store.rpush(args[1].clone(), args[2..].to_vec()) {
        Ok(len) => RespValue::Integer(len as i64),
        Err(e) => RespValue::error(e),
    }
}

fn handle_lpush(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'lpush' command");
    }
    match state.store.lpush(args[1].clone(), args[2..].to_vec()) {
        Ok(len) => RespValue::Integer(len as i64),
        Err(e) => RespValue::error(e),
    }
}

fn handle_lrange(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("ERR wrong number of arguments for 'lrange' command");
    }
    let Ok(start) = parse_i64(&args[2]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    let Ok(stop) = parse_i64(&args[3]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    match state.store.lrange(&args[1], start, stop) {
        Ok(items) => RespValue::Array(items.into_iter().map(RespValue::BulkString).collect()),
        Err(e) => RespValue::error(e),
    }
}

fn handle_llen(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'llen' command");
    }
    match state.store.llen(&args[1]) {
        Ok(len) => RespValue::Integer(len as i64),
        Err(e) => RespValue::error(e),
    }
}

fn handle_lpop(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 2 || args.len() > 3 {
        return RespValue::error("ERR wrong number of arguments for 'lpop' command");
    }
    let count = if args.len() == 3 {
        match parse_i64(&args[2]) {
            Ok(n) if n >= 0 => Some(n as usize),
            _ => return RespValue::error("ERR value is out of range, must be positive"),
        }
    } else {
        None
    };

    match state.store.lpop(&args[1], count) {
        Ok(items) => {
            if count.is_none() {
                items
                    .into_iter()
                    .next()
                    .map(RespValue::BulkString)
                    .unwrap_or(RespValue::NullBulkString)
            } else {
                RespValue::Array(items.into_iter().map(RespValue::BulkString).collect())
            }
        }
        Err(e) => RespValue::error(e),
    }
}

fn handle_blpop(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'blpop' command");
    }
    let timeout_secs: f64 = match std::str::from_utf8(args.last().unwrap())
        .ok()
        .and_then(|s| s.parse::<f64>().ok())
    {
        Some(v) if v >= 0.0 && !v.is_nan() => v,
        _ => return RespValue::error("ERR timeout is not a float or out of range"),
    };
    let timeout = if timeout_secs == 0.0 {
        None
    } else {
        Some(Duration::from_secs_f64(timeout_secs))
    };
    let keys = &args[1..args.len() - 1];
    match state.store.blpop(keys, timeout) {
        Ok(Some((k, v))) => RespValue::Array(vec![
            RespValue::BulkString(k),
            RespValue::BulkString(v),
        ]),
        Ok(None) => RespValue::NullArray,
        Err(e) => RespValue::error(e),
    }
}

fn handle_xadd(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 5 || (args.len() - 3) % 2 != 0 {
        return RespValue::error("ERR wrong number of arguments for 'xadd' command");
    }
    let key = args[1].clone();
    let id_spec = String::from_utf8_lossy(&args[2]).into_owned();
    let mut fields = Vec::with_capacity((args.len() - 3) / 2);
    let mut i = 3;
    while i < args.len() {
        fields.push((args[i].clone(), args[i + 1].clone()));
        i += 2;
    }
    match state.store.xadd(key, &id_spec, fields) {
        Ok(id) => RespValue::bulk_str(&id.to_string()),
        Err(e) => RespValue::error(e),
    }
}

fn handle_xrange(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("ERR wrong number of arguments for 'xrange' command");
    }
    let start_s = String::from_utf8_lossy(&args[2]);
    let end_s = String::from_utf8_lossy(&args[3]);
    let start = match StreamId::parse_range_bound(&start_s, false) {
        Ok(id) => id,
        Err(e) => return RespValue::error(e),
    };
    let end = match StreamId::parse_range_bound(&end_s, true) {
        Ok(id) => id,
        Err(e) => return RespValue::error(e),
    };
    match state.store.xrange(&args[1], start, end) {
        Ok(entries) => RespValue::Array(entries.into_iter().map(encode_stream_entry).collect()),
        Err(e) => RespValue::error(e),
    }
}

fn handle_xread(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    let mut i = 1;
    let mut block_ms = None;

    while i < args.len() {
        if args[i].eq_ignore_ascii_case(b"BLOCK") {
            let Some(ms_bytes) = args.get(i + 1) else {
                return RespValue::error("ERR syntax error");
            };
            let Ok(ms) = std::str::from_utf8(ms_bytes)
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or(())
            else {
                return RespValue::error("ERR timeout is not an integer or out of range");
            };
            block_ms = Some(ms);
            i += 2;
        } else if args[i].eq_ignore_ascii_case(b"STREAMS") {
            i += 1;
            break;
        } else {
            return RespValue::error("ERR syntax error");
        }
    }

    let remaining = &args[i..];
    if remaining.is_empty() || remaining.len() % 2 != 0 {
        return RespValue::error("ERR Unbalanced XREAD list of streams: for each stream key an ID must be specified");
    }
    let half = remaining.len() / 2;
    let mut queries = Vec::with_capacity(half);
    for idx in 0..half {
        let key = remaining[idx].clone();
        let id_str = String::from_utf8_lossy(&remaining[half + idx]).into_owned();
        queries.push((key, id_str));
    }

    match state.store.xread(&queries, block_ms) {
        Ok(Some(results)) => RespValue::Array(
            results
                .into_iter()
                .map(|(k, entries)| {
                    RespValue::Array(vec![
                        RespValue::BulkString(k),
                        RespValue::Array(entries.into_iter().map(encode_stream_entry).collect()),
                    ])
                })
                .collect(),
        ),
        Ok(None) => RespValue::NullArray,
        Err(e) => RespValue::error(e),
    }
}

fn encode_stream_entry(entry: StreamEntry) -> RespValue {
    let mut flat_fields = Vec::with_capacity(entry.fields.len() * 2);
    for (k, v) in entry.fields {
        flat_fields.push(RespValue::BulkString(k));
        flat_fields.push(RespValue::BulkString(v));
    }
    RespValue::Array(vec![
        RespValue::bulk_str(&entry.id.to_string()),
        RespValue::Array(flat_fields),
    ])
}

fn handle_replconf(args: &[Vec<u8>]) -> RespValue {
    if args.len() >= 2 && args[1].eq_ignore_ascii_case(b"GETACK") {
        return RespValue::command(&[b"REPLCONF", b"ACK", b"0"]);
    }
    RespValue::ok()
}

fn handle_wait(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("ERR wrong number of arguments for 'wait' command");
    }
    let Ok(num_replicas) = parse_i64(&args[1]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    let Ok(timeout_ms) = parse_i64(&args[2]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    let count = state
        .replication
        .wait_for_replicas(num_replicas.max(0) as usize, timeout_ms.max(0) as u64);
    RespValue::Integer(count as i64)
}

fn handle_publish(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("ERR wrong number of arguments for 'publish' command");
    }
    let delivered = state.pubsub.publish(&args[1], &args[2]);
    RespValue::Integer(delivered as i64)
}

fn handle_zadd(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 4 || (args.len() - 2) % 2 != 0 {
        return RespValue::error("ERR wrong number of arguments for 'zadd' command");
    }
    let mut items = Vec::with_capacity((args.len() - 2) / 2);
    let mut i = 2;
    while i < args.len() {
        let Ok(score) = parse_f64(&args[i]) else {
            return RespValue::error("ERR value is not a valid float");
        };
        items.push((score, args[i + 1].clone()));
        i += 2;
    }
    match state.store.zadd(args[1].clone(), items) {
        Ok(added) => RespValue::Integer(added as i64),
        Err(e) => RespValue::error(e),
    }
}

fn handle_zrank(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("ERR wrong number of arguments for 'zrank' command");
    }
    match state.store.zrank(&args[1], &args[2]) {
        Ok(Some(rank)) => RespValue::Integer(rank as i64),
        Ok(None) => RespValue::NullBulkString,
        Err(e) => RespValue::error(e),
    }
}

fn handle_zrange(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 4 {
        return RespValue::error("ERR wrong number of arguments for 'zrange' command");
    }
    let Ok(start) = parse_i64(&args[2]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    let Ok(stop) = parse_i64(&args[3]) else {
        return RespValue::error("ERR value is not an integer or out of range");
    };
    match state.store.zrange(&args[1], start, stop) {
        Ok(members) => RespValue::Array(members.into_iter().map(RespValue::BulkString).collect()),
        Err(e) => RespValue::error(e),
    }
}

fn handle_zcard(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 2 {
        return RespValue::error("ERR wrong number of arguments for 'zcard' command");
    }
    match state.store.zcard(&args[1]) {
        Ok(n) => RespValue::Integer(n as i64),
        Err(e) => RespValue::error(e),
    }
}

fn handle_zscore(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() != 3 {
        return RespValue::error("ERR wrong number of arguments for 'zscore' command");
    }
    match state.store.zscore(&args[1], &args[2]) {
        Ok(Some(score)) => RespValue::bulk_str(&score.to_string()),
        Ok(None) => RespValue::NullBulkString,
        Err(e) => RespValue::error(e),
    }
}

fn handle_zrem(args: &[Vec<u8>], state: &SharedState) -> RespValue {
    if args.len() < 3 {
        return RespValue::error("ERR wrong number of arguments for 'zrem' command");
    }
    match state.store.zrem(&args[1], &args[2..]) {
        Ok(n) => RespValue::Integer(n as i64),
        Err(e) => RespValue::error(e),
    }
}

fn parse_i64(bytes: &[u8]) -> Result<i64, ()> {
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<i64>()
        .map_err(|_| ())
}

fn parse_f64(bytes: &[u8]) -> Result<f64, ()> {
    std::str::from_utf8(bytes)
        .map_err(|_| ())?
        .parse::<f64>()
        .map_err(|_| ())
}
