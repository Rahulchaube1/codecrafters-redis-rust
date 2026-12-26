use std::io::{self, BufRead, Write};

/// A RESP2 protocol value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespValue {
    SimpleString(String),
    Error(String),
    Integer(i64),
    BulkString(Vec<u8>),
    NullBulkString,
    Array(Vec<RespValue>),
    NullArray,
    /// Raw RDB payload sent after `+FULLRESYNC`: `$<len>\r\n<bytes>` (no trailing CRLF).
    RdbFile(Vec<u8>),
}

impl RespValue {
    pub fn ok() -> Self {
        RespValue::SimpleString("OK".to_string())
    }

    pub fn pong() -> Self {
        RespValue::SimpleString("PONG".to_string())
    }

    pub fn simple(s: impl Into<String>) -> Self {
        RespValue::SimpleString(s.into())
    }

    pub fn error(s: impl Into<String>) -> Self {
        RespValue::Error(s.into())
    }

    pub fn bulk(b: impl Into<Vec<u8>>) -> Self {
        RespValue::BulkString(b.into())
    }

    pub fn bulk_str(s: &str) -> Self {
        RespValue::BulkString(s.as_bytes().to_vec())
    }

    /// Encode this RESP value into a freshly allocated byte buffer.
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_to(&mut out).expect("writing to Vec cannot fail");
        out
    }

    /// Write this RESP value directly to any `Write` sink.
    pub fn write_to<W: Write>(&self, w: &mut W) -> io::Result<()> {
        match self {
            RespValue::SimpleString(s) => {
                w.write_all(b"+")?;
                w.write_all(s.as_bytes())?;
                w.write_all(b"\r\n")?;
            }
            RespValue::Error(e) => {
                w.write_all(b"-")?;
                w.write_all(e.as_bytes())?;
                w.write_all(b"\r\n")?;
            }
            RespValue::Integer(n) => {
                write!(w, ":{n}\r\n")?;
            }
            RespValue::BulkString(bytes) => {
                write!(w, "${}\r\n", bytes.len())?;
                w.write_all(bytes)?;
                w.write_all(b"\r\n")?;
            }
            RespValue::NullBulkString => {
                w.write_all(b"$-1\r\n")?;
            }
            RespValue::Array(items) => {
                write!(w, "*{}\r\n", items.len())?;
                for item in items {
                    item.write_to(w)?;
                }
            }
            RespValue::NullArray => {
                w.write_all(b"*-1\r\n")?;
            }
            RespValue::RdbFile(bytes) => {
                write!(w, "${}\r\n", bytes.len())?;
                w.write_all(bytes)?;
            }
        }
        Ok(())
    }

    /// Extract a command as a vector of raw byte arguments.
    pub fn into_command_args(self) -> Result<Vec<Vec<u8>>, String> {
        match self {
            RespValue::Array(items) => {
                let mut args = Vec::with_capacity(items.len());
                for item in items {
                    match item {
                        RespValue::BulkString(b) => args.push(b),
                        RespValue::SimpleString(s) => args.push(s.into_bytes()),
                        RespValue::Integer(n) => args.push(n.to_string().into_bytes()),
                        other => {
                            return Err(format!("unexpected command argument type: {other:?}"));
                        }
                    }
                }
                Ok(args)
            }
            other => Err(format!("expected RESP array for command, got {other:?}")),
        }
    }

    /// Build a RESP Array of BulkStrings from string slices (useful for replication & tests).
    pub fn command(parts: &[&[u8]]) -> Self {
        RespValue::Array(
            parts
                .iter()
                .map(|p| RespValue::BulkString(p.to_vec()))
                .collect(),
        )
    }
}

/// Read a single CRLF-terminated line, returning `(line_without_crlf, total_bytes_read)`.
/// Returns `Ok(None)` on clean EOF before reading any bytes.
fn read_crlf_line<R: BufRead>(reader: &mut R) -> io::Result<Option<(Vec<u8>, usize)>> {
    let mut buf = Vec::new();
    let n = reader.read_until(b'\n', &mut buf)?;
    if n == 0 {
        return Ok(None);
    }
    if buf.ends_with(b"\r\n") {
        buf.truncate(buf.len() - 2);
    } else if buf.ends_with(b"\n") {
        buf.truncate(buf.len() - 1);
    }
    Ok(Some((buf, n)))
}

/// Parse one complete RESP2 frame from a buffered reader, returning `(value, wire_bytes_consumed)`.
/// Returns `Ok(None)` on clean EOF before any byte of the frame is read.
pub fn read_frame<R: BufRead>(reader: &mut R) -> io::Result<Option<(RespValue, usize)>> {
    let Some((line, line_bytes)) = read_crlf_line(reader)? else {
        return Ok(None);
    };
    if line.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty RESP line",
        ));
    }

    let prefix = line[0];
    let rest = &line[1..];

    match prefix {
        b'+' => {
            let s = String::from_utf8_lossy(rest).into_owned();
            Ok(Some((RespValue::SimpleString(s), line_bytes)))
        }
        b'-' => {
            let s = String::from_utf8_lossy(rest).into_owned();
            Ok(Some((RespValue::Error(s), line_bytes)))
        }
        b':' => {
            let s = std::str::from_utf8(rest)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let n = s
                .parse::<i64>()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            Ok(Some((RespValue::Integer(n), line_bytes)))
        }
        b'$' => {
            let s = std::str::from_utf8(rest)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let len = s
                .parse::<isize>()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if len < 0 {
                return Ok(Some((RespValue::NullBulkString, line_bytes)));
            }
            let len = len as usize;
            let mut data = vec![0u8; len];
            reader.read_exact(&mut data)?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf)?;
            if crlf != *b"\r\n" {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "expected CRLF after bulk string",
                ));
            }
            Ok(Some((RespValue::BulkString(data), line_bytes + len + 2)))
        }
        b'*' => {
            let s = std::str::from_utf8(rest)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            let count = s
                .parse::<isize>()
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
            if count < 0 {
                return Ok(Some((RespValue::NullArray, line_bytes)));
            }
            let count = count as usize;
            let mut items = Vec::with_capacity(count);
            let mut total_bytes = line_bytes;
            for _ in 0..count {
                let Some((item, item_bytes)) = read_frame(reader)? else {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF while reading RESP array element",
                    ));
                };
                items.push(item);
                total_bytes += item_bytes;
            }
            Ok(Some((RespValue::Array(items), total_bytes)))
        }
        _ => {
            // Inline command fallback (e.g., `PING\r\n` from netcat/telnet).
            let full = String::from_utf8_lossy(&line);
            let parts: Vec<RespValue> = full
                .split_whitespace()
                .map(|tok| RespValue::BulkString(tok.as_bytes().to_vec()))
                .collect();
            Ok(Some((RespValue::Array(parts), line_bytes)))
        }
    }
}

/// Read an RDB file transfer (`$<length>\r\n<binary contents>` with NO trailing CRLF).
pub fn read_rdb_payload<R: BufRead>(reader: &mut R) -> io::Result<Vec<u8>> {
    let Some((line, _)) = read_crlf_line(reader)? else {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "unexpected EOF waiting for RDB header",
        ));
    };
    if line.first() != Some(&b'$') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("expected '$' for RDB payload, got {:?}", line),
        ));
    }
    let len_str = std::str::from_utf8(&line[1..])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let len = len_str
        .parse::<usize>()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut data = vec![0u8; len];
    reader.read_exact(&mut data)?;
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn roundtrip_array_and_exact_byte_count() {
        let cmd = RespValue::command(&[b"SET", b"foo", b"bar", b"PX", b"100"]);
        let wire = cmd.encode();
        let mut cursor = Cursor::new(wire.clone());
        let (parsed, n) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(parsed, cmd);
        assert_eq!(n, wire.len());
    }

    #[test]
    fn handles_null_bulk_and_null_array() {
        let mut cursor = Cursor::new(b"$-1\r\n*-1\r\n".to_vec());
        let (v1, n1) = read_frame(&mut cursor).unwrap().unwrap();
        let (v2, n2) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(v1, RespValue::NullBulkString);
        assert_eq!(n1, 5);
        assert_eq!(v2, RespValue::NullArray);
        assert_eq!(n2, 5);
        assert!(read_frame(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn reads_rdb_payload_without_consuming_next_command() {
        let mut wire = Vec::new();
        RespValue::RdbFile(vec![0x52, 0x45, 0x44, 0x49, 0x53]).write_to(&mut wire).unwrap();
        RespValue::command(&[b"PING"]).write_to(&mut wire).unwrap();

        let mut cursor = Cursor::new(wire);
        let rdb = read_rdb_payload(&mut cursor).unwrap();
        assert_eq!(rdb, b"REDIS");
        let (next, _) = read_frame(&mut cursor).unwrap().unwrap();
        assert_eq!(next, RespValue::command(&[b"PING"]));
    }
}
