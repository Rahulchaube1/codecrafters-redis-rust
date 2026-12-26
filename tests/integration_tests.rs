use std::io::{BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::thread;
use std::time::Duration;

use codecrafters_redis::config::{Config, Role};
use codecrafters_redis::resp::{self, RespValue};
use codecrafters_redis::server;

fn spawn_test_server(config: Config) -> SocketAddr {
    let (listener, addr, state) = server::bind_server(config).expect("bind failed");
    thread::spawn(move || {
        let _ = server::run_accept_loop(listener, state);
    });
    addr
}

struct TestClient {
    writer: TcpStream,
    reader: BufReader<TcpStream>,
}

impl TestClient {
    fn connect(addr: SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).expect("connect failed");
        stream.set_nodelay(true).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        let writer = stream.try_clone().unwrap();
        Self {
            writer,
            reader: BufReader::new(stream),
        }
    }

    fn send(&mut self, args: &[&str]) -> RespValue {
        let parts: Vec<&[u8]> = args.iter().map(|s| s.as_bytes()).collect();
        let payload = RespValue::command(&parts).encode();
        self.writer.write_all(&payload).unwrap();
        self.writer.flush().unwrap();
        self.read_one()
    }

    fn read_one(&mut self) -> RespValue {
        resp::read_frame(&mut self.reader)
            .expect("read error")
            .expect("unexpected EOF")
            .0
    }
}

#[test]
fn core_ping_echo_set_get_expiry_and_concurrency() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c1 = TestClient::connect(addr);
    let mut c2 = TestClient::connect(addr);

    assert_eq!(c1.send(&["PING"]), RespValue::pong());
    assert_eq!(c2.send(&["ECHO", "hello world"]), RespValue::bulk_str("hello world"));

    assert_eq!(c1.send(&["SET", "greeting", "hi"]), RespValue::ok());
    assert_eq!(c2.send(&["GET", "greeting"]), RespValue::bulk_str("hi"));
    assert_eq!(c2.send(&["TYPE", "greeting"]), RespValue::simple("string"));
    assert_eq!(c2.send(&["TYPE", "missing"]), RespValue::simple("none"));

    // Expiry with PX
    assert_eq!(c1.send(&["SET", "ephemeral", "soon", "px", "80"]), RespValue::ok());
    assert_eq!(c1.send(&["GET", "ephemeral"]), RespValue::bulk_str("soon"));
    thread::sleep(Duration::from_millis(120));
    assert_eq!(c1.send(&["GET", "ephemeral"]), RespValue::NullBulkString);
}

#[test]
fn rdb_persistence_and_config_get() {
    let dir = std::env::temp_dir().join(format!("redis_rdb_test_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let dbfile = "dump.rdb";
    let path = dir.join(dbfile);

    // Construct a minimal RDB with 2 keys (one live, one expired).
    let mut rdb = Vec::new();
    rdb.extend_from_slice(b"REDIS0011");
    rdb.push(0xFE);
    rdb.push(0x00);
    rdb.push(0xFB);
    rdb.push(0x02);
    rdb.push(0x01);
    // Live key: "mango" -> "yellow"
    rdb.push(0x00);
    rdb.push(5);
    rdb.extend_from_slice(b"mango");
    rdb.push(6);
    rdb.extend_from_slice(b"yellow");
    // Expired key: "stale" -> "gone" (epoch 1000ms)
    rdb.push(0xFC);
    rdb.extend_from_slice(&1000u64.to_le_bytes());
    rdb.push(0x00);
    rdb.push(5);
    rdb.extend_from_slice(b"stale");
    rdb.push(4);
    rdb.extend_from_slice(b"gone");
    rdb.push(0xFF);
    std::fs::write(&path, &rdb).unwrap();

    let mut cfg = Config::default();
    cfg.port = 0;
    cfg.dir = dir.to_string_lossy().into_owned();
    cfg.dbfilename = Some(dbfile.to_string());
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    assert_eq!(
        c.send(&["CONFIG", "GET", "dir"]),
        RespValue::Array(vec![
            RespValue::bulk_str("dir"),
            RespValue::bulk_str(&dir.to_string_lossy()),
        ])
    );
    assert_eq!(c.send(&["GET", "mango"]), RespValue::bulk_str("yellow"));
    assert_eq!(c.send(&["GET", "stale"]), RespValue::NullBulkString);
    assert_eq!(
        c.send(&["KEYS", "*"]),
        RespValue::Array(vec![RespValue::bulk_str("mango")])
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn lists_and_blocking_blpop() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    assert_eq!(c.send(&["RPUSH", "mylist", "b", "c"]), RespValue::Integer(2));
    assert_eq!(c.send(&["LPUSH", "mylist", "a"]), RespValue::Integer(3));
    assert_eq!(c.send(&["LLEN", "mylist"]), RespValue::Integer(3));
    assert_eq!(
        c.send(&["LRANGE", "mylist", "0", "-1"]),
        RespValue::Array(vec![
            RespValue::bulk_str("a"),
            RespValue::bulk_str("b"),
            RespValue::bulk_str("c"),
        ])
    );
    assert_eq!(c.send(&["LPOP", "mylist"]), RespValue::bulk_str("a"));
    assert_eq!(
        c.send(&["LPOP", "mylist", "2"]),
        RespValue::Array(vec![RespValue::bulk_str("b"), RespValue::bulk_str("c")])
    );

    // BLPOP timeout returns null array
    assert_eq!(c.send(&["BLPOP", "empty_q", "0.05"]), RespValue::NullArray);

    // BLPOP wakes up when another client pushes
    let handle = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        let mut pusher = TestClient::connect(addr);
        pusher.send(&["RPUSH", "jobs", "task-42"]);
    });
    assert_eq!(
        c.send(&["BLPOP", "jobs", "1"]),
        RespValue::Array(vec![
            RespValue::bulk_str("jobs"),
            RespValue::bulk_str("task-42"),
        ])
    );
    handle.join().unwrap();
}

#[test]
fn streams_xadd_xrange_and_xread_block() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    assert_eq!(
        c.send(&["XADD", "s1", "0-1", "temp", "20"]),
        RespValue::bulk_str("0-1")
    );
    assert_eq!(c.send(&["TYPE", "s1"]), RespValue::simple("stream"));
    assert_eq!(
        c.send(&["XADD", "s1", "0-*", "temp", "21"]),
        RespValue::bulk_str("0-2")
    );
    assert!(matches!(
        c.send(&["XADD", "s1", "0-0", "k", "v"]),
        RespValue::Error(_)
    ));
    assert!(matches!(
        c.send(&["XADD", "s1", "0-1", "k", "v"]),
        RespValue::Error(_)
    ));

    // XRANGE
    let range = c.send(&["XRANGE", "s1", "-", "+"]);
    match range {
        RespValue::Array(entries) => assert_eq!(entries.len(), 2),
        other => panic!("expected array, got {other:?}"),
    }

    // XREAD BLOCK with `$` wakes up on new XADD
    let handle = thread::spawn(move || {
        thread::sleep(Duration::from_millis(40));
        let mut writer = TestClient::connect(addr);
        writer.send(&["XADD", "s1", "1-0", "temp", "25"]);
    });
    let res = c.send(&["XREAD", "BLOCK", "1000", "STREAMS", "s1", "$"]);
    assert_eq!(
        res,
        RespValue::Array(vec![RespValue::Array(vec![
            RespValue::bulk_str("s1"),
            RespValue::Array(vec![RespValue::Array(vec![
                RespValue::bulk_str("1-0"),
                RespValue::Array(vec![
                    RespValue::bulk_str("temp"),
                    RespValue::bulk_str("25"),
                ]),
            ])]),
        ])])
    );
    handle.join().unwrap();
}

#[test]
fn transactions_multi_exec_discard_and_incr() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    assert!(matches!(c.send(&["EXEC"]), RespValue::Error(_)));
    assert!(matches!(c.send(&["DISCARD"]), RespValue::Error(_)));

    assert_eq!(c.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c.send(&["INCR", "counter"]), RespValue::simple("QUEUED"));
    assert_eq!(c.send(&["INCR", "counter"]), RespValue::simple("QUEUED"));
    assert_eq!(c.send(&["GET", "counter"]), RespValue::simple("QUEUED"));
    assert_eq!(
        c.send(&["EXEC"]),
        RespValue::Array(vec![
            RespValue::Integer(1),
            RespValue::Integer(2),
            RespValue::bulk_str("2"),
        ])
    );

    assert_eq!(c.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c.send(&["SET", "aborted", "1"]), RespValue::simple("QUEUED"));
    assert_eq!(c.send(&["DISCARD"]), RespValue::ok());
    assert_eq!(c.send(&["GET", "aborted"]), RespValue::NullBulkString);
}

#[test]
fn replication_handshake_propagation_and_wait() {
    let mut master_cfg = Config::default();
    master_cfg.port = 0;
    let master_addr = spawn_test_server(master_cfg);

    let mut replica_cfg = Config::default();
    replica_cfg.port = 0;
    replica_cfg.role = Role::Slave {
        master_host: "127.0.0.1".to_string(),
        master_port: master_addr.port(),
    };
    let replica_addr = spawn_test_server(replica_cfg);

    // Give replica handshake a brief moment to complete.
    thread::sleep(Duration::from_millis(80));

    let mut master_client = TestClient::connect(master_addr);
    let mut replica_client = TestClient::connect(replica_addr);

    // WAIT before any writes returns number of connected replicas (1).
    assert_eq!(master_client.send(&["WAIT", "1", "500"]), RespValue::Integer(1));

    // Write on master and wait for replica ACK.
    assert_eq!(master_client.send(&["SET", "replicated", "yes"]), RespValue::ok());
    assert_eq!(master_client.send(&["WAIT", "1", "500"]), RespValue::Integer(1));

    // Verify propagated value on replica.
    assert_eq!(
        replica_client.send(&["GET", "replicated"]),
        RespValue::bulk_str("yes")
    );
}

#[test]
fn pubsub_subscribe_publish_and_mode_gating() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut sub = TestClient::connect(addr);
    let mut pub_c = TestClient::connect(addr);

    assert_eq!(
        sub.send(&["SUBSCRIBE", "news"]),
        RespValue::Array(vec![
            RespValue::bulk_str("subscribe"),
            RespValue::bulk_str("news"),
            RespValue::Integer(1),
        ])
    );

    // Subscribed-mode PING returns ["pong", ""]
    assert_eq!(
        sub.send(&["PING"]),
        RespValue::Array(vec![RespValue::bulk_str("pong"), RespValue::bulk_str("")])
    );

    // Disallowed command returns error
    assert!(matches!(sub.send(&["GET", "x"]), RespValue::Error(_)));

    // Publish delivers to subscriber
    assert_eq!(pub_c.send(&["PUBLISH", "news", "hello"]), RespValue::Integer(1));
    assert_eq!(
        sub.read_one(),
        RespValue::Array(vec![
            RespValue::bulk_str("message"),
            RespValue::bulk_str("news"),
            RespValue::bulk_str("hello"),
        ])
    );

    // Unsubscribe exits subscribed mode
    assert_eq!(
        sub.send(&["UNSUBSCRIBE", "news"]),
        RespValue::Array(vec![
            RespValue::bulk_str("unsubscribe"),
            RespValue::bulk_str("news"),
            RespValue::Integer(0),
        ])
    );
    assert_eq!(sub.send(&["PING"]), RespValue::pong());
}

#[test]
fn sorted_sets_full_operations() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    assert_eq!(c.send(&["ZADD", "lb", "100", "alice"]), RespValue::Integer(1));
    assert_eq!(c.send(&["ZADD", "lb", "100", "bob"]), RespValue::Integer(1));
    assert_eq!(c.send(&["ZADD", "lb", "50", "charlie"]), RespValue::Integer(1));
    // Updating existing member returns 0
    assert_eq!(c.send(&["ZADD", "lb", "150", "charlie"]), RespValue::Integer(0));

    assert_eq!(c.send(&["ZCARD", "lb"]), RespValue::Integer(3));
    assert_eq!(c.send(&["ZRANK", "lb", "alice"]), RespValue::Integer(0));
    assert_eq!(c.send(&["ZRANK", "lb", "bob"]), RespValue::Integer(1));
    assert_eq!(c.send(&["ZRANK", "lb", "charlie"]), RespValue::Integer(2));
    assert_eq!(c.send(&["ZSCORE", "lb", "charlie"]), RespValue::bulk_str("150"));
    assert_eq!(
        c.send(&["ZRANGE", "lb", "0", "-1"]),
        RespValue::Array(vec![
            RespValue::bulk_str("alice"),
            RespValue::bulk_str("bob"),
            RespValue::bulk_str("charlie"),
        ])
    );
    assert_eq!(c.send(&["ZREM", "lb", "bob"]), RespValue::Integer(1));
    assert_eq!(c.send(&["ZCARD", "lb"]), RespValue::Integer(2));
}

#[test]
fn geospatial_full_operations() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);
    // Reject invalid coordinates
    assert!(matches!(
        c.send(&["GEOADD", "places", "200", "48", "bad"]),
        RespValue::Error(_)
    ));

    // Add Munich and Paris
    assert_eq!(
        c.send(&["GEOADD", "places", "11.5030378", "48.164271", "Munich"]),
        RespValue::Integer(1)
    );
    assert_eq!(
        c.send(&["GEOADD", "places", "2.2944692", "48.8584625", "Paris"]),
        RespValue::Integer(1)
    );

    // Underlying ZSCORE stores the exact 52-bit geohash
    assert_eq!(
        c.send(&["ZSCORE", "places", "Paris"]),
        RespValue::bulk_str("3663832614298053")
    );

    // GEOPOS returns [lon, lat] for existing members and NullArray for missing
    match c.send(&["GEOPOS", "places", "Paris", "Unknown"]) {
        RespValue::Array(items) => {
            assert_eq!(items.len(), 2);
            assert!(matches!(items[0], RespValue::Array(_)));
            assert_eq!(items[1], RespValue::NullArray);
        }
        other => panic!("expected array, got {other:?}"),
    }

    // GEODIST in km (~684 km)
    match c.send(&["GEODIST", "places", "Munich", "Paris", "km"]) {
        RespValue::BulkString(b) => {
            let km: f64 = String::from_utf8(b).unwrap().parse().unwrap();
            assert!((km - 684.0).abs() < 5.0, "unexpected distance: {km}");
        }
        other => panic!("expected bulk string, got {other:?}"),
    }

    // GEOSEARCH within 100 km of Paris finds only Paris
    assert_eq!(
        c.send(&[
            "GEOSEARCH",
            "places",
            "FROMLONLAT",
            "2.3",
            "48.85",
            "BYRADIUS",
            "100",
            "km"
        ]),
        RespValue::Array(vec![RespValue::bulk_str("Paris")])
    );
}

#[test]
fn acl_and_auth_enforcement() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut admin = TestClient::connect(addr);
    assert_eq!(admin.send(&["ACL", "WHOAMI"]), RespValue::bulk_str("default"));

    // Initially default user has nopass flag
    assert_eq!(
        admin.send(&["ACL", "GETUSER", "default"]),
        RespValue::Array(vec![
            RespValue::bulk_str("flags"),
            RespValue::Array(vec![RespValue::bulk_str("nopass")]),
            RespValue::bulk_str("passwords"),
            RespValue::Array(vec![]),
        ])
    );

    // Set password on default user
    assert_eq!(
        admin.send(&["ACL", "SETUSER", "default", ">topsecret"]),
        RespValue::ok()
    );

    // New connection must authenticate before running commands
    let mut c2 = TestClient::connect(addr);
    assert_eq!(
        c2.send(&["PING"]),
        RespValue::error("NOAUTH Authentication required.")
    );
    assert!(matches!(
        c2.send(&["AUTH", "default", "wrong"]),
        RespValue::Error(_)
    ));
    assert_eq!(c2.send(&["AUTH", "default", "topsecret"]), RespValue::ok());
    assert_eq!(c2.send(&["PING"]), RespValue::pong());
    assert_eq!(c2.send(&["ACL", "WHOAMI"]), RespValue::bulk_str("default"));
}

#[test]
fn optimistic_locking_watch_unwatch_and_exec() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c1 = TestClient::connect(addr);
    let mut c2 = TestClient::connect(addr);

    // 1. Basic WATCH + EXEC succeeds when untouched
    assert_eq!(c1.send(&["SET", "k1", "10"]), RespValue::ok());
    assert_eq!(c1.send(&["WATCH", "k1"]), RespValue::ok());
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    // WATCH inside MULTI is rejected
    assert_eq!(
        c1.send(&["WATCH", "k1"]),
        RespValue::error("ERR WATCH inside MULTI is not allowed")
    );
    assert_eq!(c1.send(&["SET", "k1", "20"]), RespValue::simple("QUEUED"));
    assert_eq!(
        c1.send(&["EXEC"]),
        RespValue::Array(vec![RespValue::ok()])
    );
    assert_eq!(c1.send(&["GET", "k1"]), RespValue::bulk_str("20"));

    // 2. Concurrent modification aborts EXEC with NullArray (*-1) and clears watch
    assert_eq!(c1.send(&["WATCH", "k1", "missing_key"]), RespValue::ok());
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c1.send(&["SET", "k1", "30"]), RespValue::simple("QUEUED"));
    // Another client modifies missing_key
    assert_eq!(c2.send(&["SET", "missing_key", "created"]), RespValue::ok());
    assert_eq!(c1.send(&["EXEC"]), RespValue::NullArray);
    // Original value unchanged
    assert_eq!(c1.send(&["GET", "k1"]), RespValue::bulk_str("20"));

    // 3. Unwatched automatically after EXEC
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c1.send(&["SET", "k1", "40"]), RespValue::simple("QUEUED"));
    assert_eq!(c2.send(&["SET", "k1", "35"]), RespValue::ok());
    assert_eq!(
        c1.send(&["EXEC"]),
        RespValue::Array(vec![RespValue::ok()])
    );
    assert_eq!(c1.send(&["GET", "k1"]), RespValue::bulk_str("40"));

    // 4. UNWATCH clears watches before MULTI
    assert_eq!(c1.send(&["WATCH", "k1"]), RespValue::ok());
    assert_eq!(c2.send(&["SET", "k1", "50"]), RespValue::ok());
    assert_eq!(c1.send(&["UNWATCH"]), RespValue::ok());
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c1.send(&["SET", "k1", "60"]), RespValue::simple("QUEUED"));
    assert_eq!(
        c1.send(&["EXEC"]),
        RespValue::Array(vec![RespValue::ok()])
    );
    assert_eq!(c1.send(&["GET", "k1"]), RespValue::bulk_str("60"));

    // 5. DISCARD clears watches
    assert_eq!(c1.send(&["WATCH", "k1"]), RespValue::ok());
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c1.send(&["DISCARD"]), RespValue::ok());
    assert_eq!(c2.send(&["SET", "k1", "70"]), RespValue::ok());
    assert_eq!(c1.send(&["MULTI"]), RespValue::ok());
    assert_eq!(c1.send(&["SET", "k1", "80"]), RespValue::simple("QUEUED"));
    assert_eq!(
        c1.send(&["EXEC"]),
        RespValue::Array(vec![RespValue::ok()])
    );
    assert_eq!(c1.send(&["GET", "k1"]), RespValue::bulk_str("80"));
}

#[test]
fn aof_persistence_full_lifecycle() {
    let dir = std::env::temp_dir().join(format!("redis_aof_test_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    // 1. Default AOF options via CONFIG GET
    let mut default_cfg = Config::default();
    default_cfg.port = 0;
    let addr0 = spawn_test_server(default_cfg);
    let mut c0 = TestClient::connect(addr0);
    match c0.send(&["CONFIG", "GET", "dir"]) {
        RespValue::Array(items) => assert_eq!(items.len(), 2),
        other => panic!("expected 2-element array for dir, got {other:?}"),
    }
    assert_eq!(
        c0.send(&["CONFIG", "GET", "appendonly"]),
        RespValue::Array(vec![
            RespValue::bulk_str("appendonly"),
            RespValue::bulk_str("no"),
        ])
    );
    assert_eq!(
        c0.send(&["CONFIG", "GET", "appenddirname"]),
        RespValue::Array(vec![
            RespValue::bulk_str("appenddirname"),
            RespValue::bulk_str("appendonlydir"),
        ])
    );
    assert_eq!(
        c0.send(&["CONFIG", "GET", "appendfilename"]),
        RespValue::Array(vec![
            RespValue::bulk_str("appendfilename"),
            RespValue::bulk_str("appendonly.aof"),
        ])
    );

    // 2. Enable AOF, write commands, filter read commands
    let mut cfg1 = Config::default();
    cfg1.port = 0;
    cfg1.dir = dir.to_string_lossy().into_owned();
    cfg1.appendonly = "yes".to_string();
    let addr1 = spawn_test_server(cfg1);
    let mut c1 = TestClient::connect(addr1);

    assert_eq!(c1.send(&["SET", "aof_k1", "v1"]), RespValue::ok());
    assert_eq!(c1.send(&["GET", "aof_k1"]), RespValue::bulk_str("v1"));
    assert_eq!(c1.send(&["PING"]), RespValue::pong());
    assert_eq!(c1.send(&["SET", "aof_k2", "v2"]), RespValue::ok());
    assert_eq!(c1.send(&["RPUSH", "aof_list", "x", "y"]), RespValue::Integer(2));

    let aof_dir = dir.join("appendonlydir");
    let manifest = std::fs::read_to_string(aof_dir.join("appendonly.aof.manifest")).unwrap();
    assert_eq!(manifest, "file appendonly.aof.1.incr.aof seq 1 type i\n");
    let aof_content = std::fs::read_to_string(aof_dir.join("appendonly.aof.1.incr.aof")).unwrap();
    assert!(aof_content.contains("aof_k1"));
    assert!(aof_content.contains("aof_k2"));
    assert!(!aof_content.contains("GET"));
    assert!(!aof_content.contains("PING"));

    // 3. Restart a fresh server on the same dir and verify replay!
    let mut cfg2 = Config::default();
    cfg2.port = 0;
    cfg2.dir = dir.to_string_lossy().into_owned();
    cfg2.appendonly = "yes".to_string();
    let addr2 = spawn_test_server(cfg2);
    let mut c2 = TestClient::connect(addr2);

    assert_eq!(c2.send(&["GET", "aof_k1"]), RespValue::bulk_str("v1"));
    assert_eq!(c2.send(&["GET", "aof_k2"]), RespValue::bulk_str("v2"));
    assert_eq!(
        c2.send(&["LRANGE", "aof_list", "0", "-1"]),
        RespValue::Array(vec![RespValue::bulk_str("x"), RespValue::bulk_str("y")])
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bitmaps_full_operations() {
    let mut cfg = Config::default();
    cfg.port = 0;
    let addr = spawn_test_server(cfg);

    let mut c = TestClient::connect(addr);

    // SETBIT / GETBIT / STRLEN / grow bitmap
    assert_eq!(c.send(&["STRLEN", "bm"]), RespValue::Integer(0));
    assert_eq!(c.send(&["SETBIT", "bm", "7", "1"]), RespValue::Integer(0));
    assert_eq!(c.send(&["STRLEN", "bm"]), RespValue::Integer(1));
    assert_eq!(c.send(&["SETBIT", "bm", "10", "1"]), RespValue::Integer(0));
    assert_eq!(c.send(&["STRLEN", "bm"]), RespValue::Integer(2));
    assert_eq!(c.send(&["GETBIT", "bm", "7"]), RespValue::Integer(1));
    assert_eq!(c.send(&["GETBIT", "bm", "0"]), RespValue::Integer(0));
    assert_eq!(c.send(&["GETBIT", "bm", "100"]), RespValue::Integer(0));
    assert_eq!(c.send(&["SETBIT", "bm", "7", "0"]), RespValue::Integer(1));
    assert_eq!(c.send(&["GETBIT", "bm", "7"]), RespValue::Integer(0));

    // Read a string as bits ('a' = 0x61 = 01100001)
    assert_eq!(c.send(&["SET", "letter", "a"]), RespValue::ok());
    assert_eq!(c.send(&["GETBIT", "letter", "0"]), RespValue::Integer(0));
    assert_eq!(c.send(&["GETBIT", "letter", "1"]), RespValue::Integer(1));
    assert_eq!(c.send(&["GETBIT", "letter", "2"]), RespValue::Integer(1));
    assert_eq!(c.send(&["GETBIT", "letter", "7"]), RespValue::Integer(1));
    assert_eq!(c.send(&["BITCOUNT", "letter"]), RespValue::Integer(3));

    // Read bits as a string: build 'A' (0x41 = 01000001 -> bits 1 and 7)
    assert_eq!(c.send(&["SETBIT", "cap_a", "1", "1"]), RespValue::Integer(0));
    assert_eq!(c.send(&["SETBIT", "cap_a", "7", "1"]), RespValue::Integer(0));
    assert_eq!(c.send(&["GET", "cap_a"]), RespValue::bulk_str("A"));

    // BITOP AND & OR including different lengths
    // 'a' (0x61) & 'A' (0x41) = 0x41 ('A'); 'a' | 'A' = 0x61 ('a')
    assert_eq!(c.send(&["SET", "s1", "ab"]), RespValue::ok());
    assert_eq!(c.send(&["SET", "s2", "A"]), RespValue::ok());
    assert_eq!(
        c.send(&["BITOP", "AND", "and_res", "s1", "s2"]),
        RespValue::Integer(2)
    );
    assert_eq!(
        c.send(&["GET", "and_res"]),
        RespValue::BulkString(vec![b'A', 0x00])
    );
    assert_eq!(
        c.send(&["BITOP", "OR", "or_res", "s1", "s2"]),
        RespValue::Integer(2)
    );
    assert_eq!(c.send(&["GET", "or_res"]), RespValue::bulk_str("ab"));
}
