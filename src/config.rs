use std::env;
use std::path::PathBuf;

/// Server role in a Redis replication topology.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Role {
    Master,
    Slave {
        master_host: String,
        master_port: u16,
    },
}

/// Runtime server configuration parsed from CLI flags.
#[derive(Debug, Clone)]
pub struct Config {
    pub host: String,
    pub port: u16,
    pub dir: String,
    pub dbfilename: Option<String>,
    pub appendonly: String,
    pub appenddirname: String,
    pub appendfilename: String,
    pub appendfsync: String,
    pub role: Role,
    pub master_replid: String,
}

impl Default for Config {
    fn default() -> Self {
        let cwd = env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".to_string());
        Self {
            host: "127.0.0.1".to_string(),
            port: 6379,
            dir: cwd,
            dbfilename: None,
            appendonly: "no".to_string(),
            appenddirname: "appendonlydir".to_string(),
            appendfilename: "appendonly.aof".to_string(),
            appendfsync: "everysec".to_string(),
            role: Role::Master,
            master_replid: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
        }
    }
}

impl Config {
    /// Parse CLI arguments (`--port`, `--replicaof`, `--dir`, `--dbfilename`, `--appendonly`,
    /// `--appenddirname`, `--appendfilename`, `--appendfsync`).
    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<Self, String> {
        let mut cfg = Self::default();
        let mut iter = args.into_iter().skip(1);

        while let Some(arg) = iter.next() {
            match arg.as_str() {
                "--port" => {
                    let val = iter.next().ok_or("missing value for --port")?;
                    cfg.port = val
                        .parse::<u16>()
                        .map_err(|_| format!("invalid --port value: {val}"))?;
                }
                "--dir" => {
                    let val = iter.next().ok_or("missing value for --dir")?;
                    cfg.dir = val;
                }
                "--dbfilename" => {
                    let val = iter.next().ok_or("missing value for --dbfilename")?;
                    cfg.dbfilename = Some(val);
                }
                "--appendonly" => {
                    let val = iter.next().ok_or("missing value for --appendonly")?;
                    cfg.appendonly = val;
                }
                "--appenddirname" => {
                    let val = iter.next().ok_or("missing value for --appenddirname")?;
                    cfg.appenddirname = val;
                }
                "--appendfilename" => {
                    let val = iter.next().ok_or("missing value for --appendfilename")?;
                    cfg.appendfilename = val;
                }
                "--appendfsync" => {
                    let val = iter.next().ok_or("missing value for --appendfsync")?;
                    cfg.appendfsync = val;
                }
                "--replicaof" => {
                    let val = iter.next().ok_or("missing value for --replicaof")?;
                    let mut parts = val.split_whitespace();
                    let host = parts
                        .next()
                        .ok_or("invalid --replicaof: expected '<host> <port>'")?
                        .to_string();
                    let port_str = match parts.next() {
                        Some(p) => p.to_string(),
                        None => iter
                            .next()
                            .ok_or("invalid --replicaof: missing master port")?,
                    };
                    let port = port_str
                        .parse::<u16>()
                        .map_err(|_| format!("invalid master port: {port_str}"))?;
                    cfg.role = Role::Slave {
                        master_host: host,
                        master_port: port,
                    };
                }
                other => {
                    return Err(format!("unknown argument: {other}"));
                }
            }
        }

        Ok(cfg)
    }

    pub fn is_master(&self) -> bool {
        matches!(self.role, Role::Master)
    }

    pub fn appendonly_enabled(&self) -> bool {
        self.appendonly.eq_ignore_ascii_case("yes")
    }

    pub fn rdb_path(&self) -> Option<PathBuf> {
        self.dbfilename.as_ref().map(|f| {
            let mut p = PathBuf::from(&self.dir);
            p.push(f);
            p
        })
    }
}
