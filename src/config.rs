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
    pub dir: Option<String>,
    pub dbfilename: Option<String>,
    pub role: Role,
    pub master_replid: String,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 6379,
            dir: None,
            dbfilename: None,
            role: Role::Master,
            master_replid: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
        }
    }
}

impl Config {
    /// Parse CLI arguments (`--port`, `--replicaof`, `--dir`, `--dbfilename`).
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
                    cfg.dir = Some(val);
                }
                "--dbfilename" => {
                    let val = iter.next().ok_or("missing value for --dbfilename")?;
                    cfg.dbfilename = Some(val);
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

    pub fn rdb_path(&self) -> Option<PathBuf> {
        match (&self.dir, &self.dbfilename) {
            (Some(d), Some(f)) => {
                let mut p = PathBuf::from(d);
                p.push(f);
                Some(p)
            }
            _ => None,
        }
    }
}
