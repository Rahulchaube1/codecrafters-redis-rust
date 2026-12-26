use std::collections::{HashMap, HashSet};
use std::io::{self, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::mpsc::{self, Sender};
use std::sync::{Arc, Mutex};
use std::thread;

use crate::aof;
use crate::command::{execute_command, CommandOutcome, SharedState};
use crate::config::{Config, Role};
use crate::rdb;
use crate::replication;
use crate::resp::{self, RespValue};

/// Bind the server, initialize AOF or load RDB snapshot, start replica sync if configured,
/// and return `(TcpListener, SocketAddr, Arc<SharedState>)`.
pub fn bind_server(config: Config) -> io::Result<(TcpListener, SocketAddr, Arc<SharedState>)> {
    let addr = format!("{}:{}", config.host, config.port);
    let listener = TcpListener::bind(&addr)?;
    let local_addr = listener.local_addr()?;

    let mut cfg = config;
    cfg.port = local_addr.port();

    let (aof_writer, replay_files) = match aof::AofWriter::init(&cfg) {
        Ok(res) => res,
        Err(e) => {
            eprintln!("warning: AOF init failed: {e}");
            (aof::AofWriter::disabled(), Vec::new())
        }
    };

    let state = Arc::new(SharedState::new_with_aof(cfg.clone(), aof_writer));

    if !replay_files.is_empty() {
        for path in replay_files {
            match aof::read_aof_commands(&path) {
                Ok(commands) => {
                    for args in commands {
                        let _ = execute_command(&args, &state, false);
                    }
                }
                Err(e) => eprintln!("warning: AOF replay failed for {}: {e}", path.display()),
            }
        }
    } else if let Some(rdb_path) = cfg.rdb_path() {
        if let Err(e) = rdb::load_rdb_file(&rdb_path, &state.store) {
            eprintln!("warning: failed to load RDB {}: {e}", rdb_path.display());
        }
    }

    if let Role::Slave {
        master_host,
        master_port,
    } = cfg.role
    {
        replication::spawn_replica_handshake(
            master_host,
            master_port,
            local_addr.port(),
            Arc::clone(&state),
        );
    }

    Ok((listener, local_addr, state))
}

/// Run the accept loop forever (one OS thread per client connection).
pub fn run_accept_loop(listener: TcpListener, state: Arc<SharedState>) -> io::Result<()> {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let state = Arc::clone(&state);
                thread::spawn(move || handle_client(stream, state));
            }
            Err(e) => {
                eprintln!("accept error: {e}");
            }
        }
    }
    Ok(())
}

fn write_resp(writer: &Arc<Mutex<TcpStream>>, value: &RespValue) -> io::Result<()> {
    let bytes = value.encode();
    let mut guard = writer.lock().unwrap();
    guard.write_all(&bytes)?;
    guard.flush()
}

fn handle_client(stream: TcpStream, state: Arc<SharedState>) {
    let _ = stream.set_nodelay(true);
    let Ok(write_stream) = stream.try_clone() else {
        return;
    };
    let writer = Arc::new(Mutex::new(write_stream));
    let mut reader = BufReader::new(stream);

    // Per-connection authentication state
    let mut authenticated_user: Option<String> = if state.acl.default_user_is_nopass() {
        Some("default".to_string())
    } else {
        None
    };

    // Per-connection transaction & optimistic locking state
    let mut in_tx = false;
    let mut tx_queue: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut watched_keys: HashMap<Vec<u8>, u64> = HashMap::new();

    // Per-connection Pub/Sub state
    let mut pubsub_client_id: Option<u64> = None;
    let mut pubsub_tx: Option<Sender<RespValue>> = None;
    let mut subscribed_channels: HashSet<Vec<u8>> = HashSet::new();

    while let Ok(Some((frame, _))) = resp::read_frame(&mut reader) {
        let args = match frame.into_command_args() {
            Ok(a) if !a.is_empty() => a,
            Ok(_) => continue,
            Err(e) => {
                let _ = write_resp(&writer, &RespValue::error(format!("ERR {e}")));
                continue;
            }
        };

        let cmd = args[0].to_ascii_uppercase();

        // ------------------------------------------------------------------
        // Authentication (AUTH & NOAUTH gating)
        // ------------------------------------------------------------------
        if cmd == b"AUTH" {
            let reply = match args.len() {
                2 => {
                    if state.acl.authenticate("default", &args[1]) {
                        authenticated_user = Some("default".to_string());
                        RespValue::ok()
                    } else {
                        RespValue::error(
                            "WRONGPASS invalid username-password pair or user is disabled.",
                        )
                    }
                }
                3 => {
                    let user = String::from_utf8_lossy(&args[1]).into_owned();
                    if state.acl.authenticate(&user, &args[2]) {
                        authenticated_user = Some(user);
                        RespValue::ok()
                    } else {
                        RespValue::error(
                            "WRONGPASS invalid username-password pair or user is disabled.",
                        )
                    }
                }
                _ => RespValue::error("ERR wrong number of arguments for 'auth' command"),
            };
            if write_resp(&writer, &reply).is_err() {
                break;
            }
            continue;
        }

        if authenticated_user.is_none() {
            if write_resp(&writer, &RespValue::error("NOAUTH Authentication required.")).is_err() {
                break;
            }
            continue;
        }

        if cmd == b"ACL"
            && args.len() == 2
            && args[1].eq_ignore_ascii_case(b"WHOAMI")
            && !in_tx
            && subscribed_channels.is_empty()
        {
            let who = authenticated_user.as_deref().unwrap_or("default");
            if write_resp(&writer, &RespValue::bulk_str(who)).is_err() {
                break;
            }
            continue;
        }

        // ------------------------------------------------------------------
        // Subscribed mode (Pub/Sub)
        // ------------------------------------------------------------------
        if !subscribed_channels.is_empty() || cmd == b"SUBSCRIBE" || cmd == b"UNSUBSCRIBE" {
            match cmd.as_slice() {
                b"SUBSCRIBE" => {
                    if args.len() < 2 {
                        let _ = write_resp(
                            &writer,
                            &RespValue::error("ERR wrong number of arguments for 'subscribe' command"),
                        );
                        continue;
                    }
                    let (cid, tx) = ensure_pubsub_channel(
                        &state,
                        &writer,
                        &mut pubsub_client_id,
                        &mut pubsub_tx,
                    );
                    for ch in &args[1..] {
                        subscribed_channels.insert(ch.clone());
                        state.pubsub.subscribe(cid, ch.clone(), tx.clone());
                        let reply = RespValue::Array(vec![
                            RespValue::bulk_str("subscribe"),
                            RespValue::BulkString(ch.clone()),
                            RespValue::Integer(subscribed_channels.len() as i64),
                        ]);
                        if write_resp(&writer, &reply).is_err() {
                            break;
                        }
                    }
                    continue;
                }
                b"UNSUBSCRIBE" => {
                    let targets: Vec<Vec<u8>> = if args.len() == 1 {
                        subscribed_channels.iter().cloned().collect()
                    } else {
                        args[1..].to_vec()
                    };
                    if targets.is_empty() {
                        let reply = RespValue::Array(vec![
                            RespValue::bulk_str("unsubscribe"),
                            RespValue::NullBulkString,
                            RespValue::Integer(0),
                        ]);
                        let _ = write_resp(&writer, &reply);
                        continue;
                    }
                    for ch in targets {
                        subscribed_channels.remove(&ch);
                        if let Some(cid) = pubsub_client_id {
                            state.pubsub.unsubscribe(cid, &ch);
                        }
                        let reply = RespValue::Array(vec![
                            RespValue::bulk_str("unsubscribe"),
                            RespValue::BulkString(ch),
                            RespValue::Integer(subscribed_channels.len() as i64),
                        ]);
                        if write_resp(&writer, &reply).is_err() {
                            break;
                        }
                    }
                    continue;
                }
                b"PING" if !subscribed_channels.is_empty() => {
                    let payload = args.get(1).cloned().unwrap_or_default();
                    let reply = RespValue::Array(vec![
                        RespValue::bulk_str("pong"),
                        RespValue::BulkString(payload),
                    ]);
                    if write_resp(&writer, &reply).is_err() {
                        break;
                    }
                    continue;
                }
                b"QUIT" if !subscribed_channels.is_empty() => {
                    let _ = write_resp(&writer, &RespValue::ok());
                    break;
                }
                b"RESET" if !subscribed_channels.is_empty() => {
                    if let Some(cid) = pubsub_client_id {
                        state.pubsub.unsubscribe_all(cid);
                    }
                    subscribed_channels.clear();
                    let _ = write_resp(&writer, &RespValue::simple("RESET"));
                    continue;
                }
                other if !subscribed_channels.is_empty() => {
                    let name = String::from_utf8_lossy(other).to_ascii_lowercase();
                    let err = format!(
                        "ERR Can't execute '{name}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context"
                    );
                    if write_resp(&writer, &RespValue::error(err)).is_err() {
                        break;
                    }
                    continue;
                }
                _ => {}
            }
        }

        // ------------------------------------------------------------------
        // Transaction & Optimistic Locking (WATCH / UNWATCH / MULTI / EXEC / DISCARD)
        // ------------------------------------------------------------------
        match cmd.as_slice() {
            b"WATCH" => {
                if in_tx {
                    let _ = write_resp(
                        &writer,
                        &RespValue::error("ERR WATCH inside MULTI is not allowed"),
                    );
                } else if args.len() < 2 {
                    let _ = write_resp(
                        &writer,
                        &RespValue::error("ERR wrong number of arguments for 'watch' command"),
                    );
                } else {
                    for key in &args[1..] {
                        watched_keys
                            .entry(key.clone())
                            .or_insert_with(|| state.store.key_version(key));
                    }
                    let _ = write_resp(&writer, &RespValue::ok());
                }
                continue;
            }
            b"UNWATCH" if !in_tx => {
                watched_keys.clear();
                let _ = write_resp(&writer, &RespValue::ok());
                continue;
            }
            b"MULTI" => {
                if in_tx {
                    let _ = write_resp(
                        &writer,
                        &RespValue::error("ERR MULTI calls can not be nested"),
                    );
                } else {
                    in_tx = true;
                    tx_queue.clear();
                    let _ = write_resp(&writer, &RespValue::ok());
                }
                continue;
            }
            b"DISCARD" => {
                if !in_tx {
                    let _ = write_resp(&writer, &RespValue::error("ERR DISCARD without MULTI"));
                } else {
                    in_tx = false;
                    tx_queue.clear();
                    watched_keys.clear();
                    let _ = write_resp(&writer, &RespValue::ok());
                }
                continue;
            }
            b"EXEC" => {
                if !in_tx {
                    let _ = write_resp(&writer, &RespValue::error("ERR EXEC without MULTI"));
                    continue;
                }
                in_tx = false;
                let queued = std::mem::take(&mut tx_queue);
                let watched = std::mem::take(&mut watched_keys);

                let is_dirty = watched
                    .iter()
                    .any(|(k, &ver)| state.store.key_version(k) != ver);
                if is_dirty {
                    if write_resp(&writer, &RespValue::NullArray).is_err() {
                        break;
                    }
                    continue;
                }

                let mut results = Vec::with_capacity(queued.len());
                for q_args in queued {
                    match execute_command(&q_args, &state, true) {
                        CommandOutcome::Reply(val) => results.push(val),
                        CommandOutcome::PromoteReplica(_) => {
                            results.push(RespValue::error("ERR PSYNC not allowed in MULTI"));
                        }
                    }
                }
                if write_resp(&writer, &RespValue::Array(results)).is_err() {
                    break;
                }
                continue;
            }
            _ if in_tx => {
                tx_queue.push(args);
                if write_resp(&writer, &RespValue::simple("QUEUED")).is_err() {
                    break;
                }
                continue;
            }
            _ => {}
        }

        // ------------------------------------------------------------------
        // Standard command execution
        // ------------------------------------------------------------------
        match execute_command(&args, &state, true) {
            CommandOutcome::Reply(reply) => {
                if write_resp(&writer, &reply).is_err() {
                    break;
                }
            }
            CommandOutcome::PromoteReplica(frames) => {
                for f in frames {
                    if write_resp(&writer, &f).is_err() {
                        return;
                    }
                }
                // Promote this TCP connection into a registered replica stream.
                let Ok(repl_stream) = writer.lock().unwrap().try_clone() else {
                    return;
                };
                let replica_id = state.replication.register_replica(repl_stream);
                run_replica_ack_loop(&mut reader, replica_id, &state);
                state.replication.unregister_replica(replica_id);
                return;
            }
        }
    }

    // Cleanup Pub/Sub subscriptions on disconnect.
    if let Some(cid) = pubsub_client_id {
        state.pubsub.unsubscribe_all(cid);
    }
}

fn ensure_pubsub_channel(
    state: &Arc<SharedState>,
    writer: &Arc<Mutex<TcpStream>>,
    client_id: &mut Option<u64>,
    tx_slot: &mut Option<Sender<RespValue>>,
) -> (u64, Sender<RespValue>) {
    if let (Some(cid), Some(tx)) = (*client_id, tx_slot.as_ref()) {
        return (cid, tx.clone());
    }
    let cid = state.pubsub.alloc_client_id();
    let (tx, rx) = mpsc::channel::<RespValue>();
    let writer_clone = Arc::clone(writer);
    thread::spawn(move || {
        while let Ok(msg) = rx.recv() {
            if write_resp(&writer_clone, &msg).is_err() {
                break;
            }
        }
    });
    *client_id = Some(cid);
    *tx_slot = Some(tx.clone());
    (cid, tx)
}

/// Read `REPLCONF ACK <offset>` responses from a promoted replica connection.
fn run_replica_ack_loop(
    reader: &mut BufReader<TcpStream>,
    replica_id: u64,
    state: &Arc<SharedState>,
) {
    while let Ok(Some((frame, _))) = resp::read_frame(reader) {
        let Ok(args) = frame.into_command_args() else {
            continue;
        };
        if args.len() >= 3
            && args[0].eq_ignore_ascii_case(b"REPLCONF")
            && args[1].eq_ignore_ascii_case(b"ACK")
        {
            if let Ok(offset) = std::str::from_utf8(&args[2])
                .ok()
                .and_then(|s| s.parse::<usize>().ok())
                .ok_or(())
            {
                state.replication.record_ack(replica_id, offset);
            }
        }
    }
}
