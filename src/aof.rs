use std::fs::{self, File, OpenOptions};
use std::io::{BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use crate::config::Config;
use crate::resp;

/// Thread-safe Redis 7 multi-part Append-Only File (AOF) writer.
pub struct AofWriter {
    file: Mutex<Option<File>>,
}

impl Default for AofWriter {
    fn default() -> Self {
        Self {
            file: Mutex::new(None),
        }
    }
}

impl AofWriter {
    pub fn disabled() -> Self {
        Self::default()
    }

    /// Initialize AOF directory, manifest, and incremental AOF file when `appendonly == "yes"`.
    /// Returns the ordered list of existing AOF file paths to replay on startup.
    pub fn init(config: &Config) -> Result<(Self, Vec<PathBuf>), String> {
        if !config.appendonly_enabled() {
            return Ok((Self::disabled(), Vec::new()));
        }

        let aof_dir = Path::new(&config.dir).join(&config.appenddirname);
        fs::create_dir_all(&aof_dir)
            .map_err(|e| format!("failed to create AOF directory {}: {e}", aof_dir.display()))?;

        let manifest_path = aof_dir.join(format!("{}.manifest", config.appendfilename));
        let default_incr_name = format!("{}.1.incr.aof", config.appendfilename);

        let mut replay_files = Vec::new();
        let active_incr_name = if manifest_path.exists() {
            let content = fs::read_to_string(&manifest_path)
                .map_err(|e| format!("failed to read AOF manifest: {e}"))?;
            let mut last_incr = None;
            for line in content.lines() {
                let parts: Vec<&str> = line.split_whitespace().collect();
                // Format: file <filename> seq <seq> type <i|b>
                if parts.len() >= 6 && parts[0] == "file" {
                    let fname = parts[1];
                    let fpath = aof_dir.join(fname);
                    if fpath.exists() {
                        replay_files.push(fpath);
                    }
                    if parts[5] == "i" {
                        last_incr = Some(fname.to_string());
                    }
                }
            }
            last_incr.unwrap_or_else(|| default_incr_name.clone())
        } else {
            // Create the initial manifest and incremental AOF file.
            let manifest_line = format!("file {default_incr_name} seq 1 type i\n");
            fs::write(&manifest_path, manifest_line)
                .map_err(|e| format!("failed to write AOF manifest: {e}"))?;
            default_incr_name
        };

        let active_path = aof_dir.join(&active_incr_name);
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&active_path)
            .map_err(|e| format!("failed to open AOF file {}: {e}", active_path.display()))?;

        Ok((
            Self {
                file: Mutex::new(Some(file)),
            },
            replay_files,
        ))
    }

    /// Append a RESP-encoded write command to the active AOF file.
    pub fn append(&self, raw_cmd: &[u8]) {
        let mut guard = self.file.lock().unwrap();
        if let Some(file) = guard.as_mut() {
            if file.write_all(raw_cmd).is_ok() {
                let _ = file.flush();
            }
        }
    }
}

/// Read all RESP commands from an AOF file in order.
pub fn read_aof_commands(path: &Path) -> Result<Vec<Vec<Vec<u8>>>, String> {
    let file = File::open(path)
        .map_err(|e| format!("failed to open AOF file {} for replay: {e}", path.display()))?;
    let mut reader = BufReader::new(file);
    let mut commands = Vec::new();
    while let Some((frame, _)) = resp::read_frame(&mut reader)
        .map_err(|e| format!("failed to parse AOF file {}: {e}", path.display()))?
    {
        if let Ok(args) = frame.into_command_args() {
            if !args.is_empty() {
                commands.push(args);
            }
        }
    }
    Ok(commands)
}
