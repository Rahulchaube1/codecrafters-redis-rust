use std::io::{BufReader, Write};
use std::net::TcpStream;
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use crate::command::{execute_command, SharedState};
use crate::rdb;
use crate::resp::{self, RespValue};

struct ReplicaEntry {
    id: u64,
    stream: TcpStream,
    ack_offset: usize,
}

#[derive(Default)]
struct ReplInner {
    next_id: u64,
    master_offset: usize,
    replicas: Vec<ReplicaEntry>,
}

/// Manages master-side replication: connected replicas, command propagation, and `WAIT`.
#[derive(Default)]
pub struct ReplicationManager {
    inner: Mutex<ReplInner>,
    cvar: Condvar,
}

impl ReplicationManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn master_offset(&self) -> usize {
        self.inner.lock().unwrap().master_offset
    }

    /// Register a newly promoted replica stream (after `PSYNC` + empty RDB have been sent).
    pub fn register_replica(&self, stream: TcpStream) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        inner.next_id += 1;
        let id = inner.next_id;
        inner.replicas.push(ReplicaEntry {
            id,
            stream,
            ack_offset: 0,
        });
        id
    }

    pub fn unregister_replica(&self, replica_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.replicas.retain(|r| r.id != replica_id);
        self.cvar.notify_all();
    }

    /// Propagate a raw RESP-encoded write command to all connected replicas.
    pub fn propagate(&self, raw_cmd: &[u8]) {
        let mut inner = self.inner.lock().unwrap();
        if inner.replicas.is_empty() {
            inner.master_offset += raw_cmd.len();
            return;
        }
        inner.master_offset += raw_cmd.len();
        inner.replicas.retain_mut(|replica| {
            replica.stream.write_all(raw_cmd).is_ok() && replica.stream.flush().is_ok()
        });
    }

    /// Record a `REPLCONF ACK <offset>` response from a replica.
    pub fn record_ack(&self, replica_id: u64, offset: usize) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(replica) = inner.replicas.iter_mut().find(|r| r.id == replica_id) {
            replica.ack_offset = offset;
        }
        self.cvar.notify_all();
    }

    /// Wait until at least `num_replicas` have acknowledged all writes up to `master_offset`,
    /// or until `timeout_ms` elapses. Returns the count of caught-up replicas.
    pub fn wait_for_replicas(&self, num_replicas: usize, timeout_ms: u64) -> usize {
        let mut inner = self.inner.lock().unwrap();

        // If no writes have been propagated yet, all connected replicas are already caught up.
        if inner.master_offset == 0 {
            return inner.replicas.len();
        }

        let target_offset = inner.master_offset;
        let already_synced = inner
            .replicas
            .iter()
            .filter(|r| r.ack_offset >= target_offset)
            .count();
        if already_synced >= num_replicas {
            return already_synced;
        }

        // Ask all connected replicas for their current processed byte offset.
        let getack = RespValue::command(&[b"REPLCONF", b"GETACK", b"*"]).encode();
        inner.replicas.retain_mut(|replica| {
            replica.stream.write_all(&getack).is_ok() && replica.stream.flush().is_ok()
        });
        // Account for GETACK bytes in future target offsets (replicas add GETACK length after replying).
        inner.master_offset += getack.len();

        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            let synced = inner
                .replicas
                .iter()
                .filter(|r| r.ack_offset >= target_offset)
                .count();
            if synced >= num_replicas {
                return synced;
            }
            let now = Instant::now();
            if now >= deadline {
                return synced;
            }
            let (guard, wait_res) = self.cvar.wait_timeout(inner, deadline - now).unwrap();
            inner = guard;
            if wait_res.timed_out() {
                return inner
                    .replicas
                    .iter()
                    .filter(|r| r.ack_offset >= target_offset)
                    .count();
            }
        }
    }
}

/// Spawn a background thread that connects to the master, performs the replication handshake,
/// loads the RDB snapshot, and continuously applies propagated commands.
pub fn spawn_replica_handshake(
    master_host: String,
    master_port: u16,
    listening_port: u16,
    state: Arc<SharedState>,
) {
    thread::spawn(move || {
        let addr = format!("{master_host}:{master_port}");
        let stream = match TcpStream::connect(&addr) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("replica: failed to connect to master {addr}: {e}");
                return;
            }
        };
        let _ = stream.set_nodelay(true);
        let mut writer = match stream.try_clone() {
            Ok(w) => w,
            Err(e) => {
                eprintln!("replica: failed to clone master stream: {e}");
                return;
            }
        };
        let mut reader = BufReader::new(stream);

        // 1. PING
        if send_and_read(&mut writer, &mut reader, &[b"PING"]).is_err() {
            return;
        }
        // 2. REPLCONF listening-port <port>
        let port_str = listening_port.to_string();
        if send_and_read(
            &mut writer,
            &mut reader,
            &[b"REPLCONF", b"listening-port", port_str.as_bytes()],
        )
        .is_err()
        {
            return;
        }
        // 3. REPLCONF capa psync2
        if send_and_read(
            &mut writer,
            &mut reader,
            &[b"REPLCONF", b"capa", b"psync2"],
        )
        .is_err()
        {
            return;
        }
        // 4. PSYNC ? -1
        if send_and_read(&mut writer, &mut reader, &[b"PSYNC", b"?", b"-1"]).is_err() {
            return;
        }
        // 5. Read RDB snapshot (no trailing CRLF)
        if let Ok(rdb_bytes) = resp::read_rdb_payload(&mut reader) {
            let _ = rdb::parse_rdb(&rdb_bytes, &state.store);
        } else {
            return;
        }

        // 6. Process propagated commands from master and track exact byte offset.
        let mut offset: usize = 0;
        while let Ok(Some((frame, bytes_consumed))) = resp::read_frame(&mut reader) {
            let Ok(args) = frame.into_command_args() else {
                offset += bytes_consumed;
                continue;
            };
            if args.is_empty() {
                offset += bytes_consumed;
                continue;
            }

            let cmd = args[0].to_ascii_uppercase();
            if cmd == b"REPLCONF"
                && args.len() >= 2
                && args[1].eq_ignore_ascii_case(b"GETACK")
            {
                let ack = RespValue::command(&[
                    b"REPLCONF",
                    b"ACK",
                    offset.to_string().as_bytes(),
                ])
                .encode();
                if writer.write_all(&ack).is_err() || writer.flush().is_err() {
                    break;
                }
            } else {
                // Apply propagated write command silently (never reply to master).
                let _ = execute_command(&args, &state, false);
            }

            offset += bytes_consumed;
        }
    });
}

fn send_and_read(
    writer: &mut TcpStream,
    reader: &mut BufReader<TcpStream>,
    parts: &[&[u8]],
) -> Result<RespValue, String> {
    let payload = RespValue::command(parts).encode();
    writer
        .write_all(&payload)
        .and_then(|_| writer.flush())
        .map_err(|e| e.to_string())?;
    match resp::read_frame(reader) {
        Ok(Some((val, _))) => Ok(val),
        Ok(None) => Err("master closed connection during handshake".to_string()),
        Err(e) => Err(e.to_string()),
    }
}
