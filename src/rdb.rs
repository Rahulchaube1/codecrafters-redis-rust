use std::fs;
use std::path::Path;

use crate::storage::Store;

/// Canonical empty RDB file (hex-decoded from Redis 7.2 empty snapshot).
pub const EMPTY_RDB: &[u8] = &[
    0x52, 0x45, 0x44, 0x49, 0x53, 0x30, 0x30, 0x31, 0x31, 0xfa, 0x09, 0x72, 0x65, 0x64, 0x69, 0x73,
    0x2d, 0x76, 0x65, 0x72, 0x05, 0x37, 0x2e, 0x32, 0x2e, 0x30, 0xfa, 0x0a, 0x72, 0x65, 0x64, 0x69,
    0x73, 0x2d, 0x62, 0x69, 0x74, 0x73, 0xc0, 0x40, 0xfa, 0x05, 0x63, 0x74, 0x69, 0x6d, 0x65, 0xc2,
    0x6d, 0x08, 0xbc, 0x65, 0xfa, 0x08, 0x75, 0x73, 0x65, 0x64, 0x2d, 0x6d, 0x65, 0x6d, 0xc2, 0xb0,
    0xc4, 0x10, 0x00, 0xfa, 0x08, 0x61, 0x6f, 0x66, 0x2d, 0x62, 0x61, 0x73, 0x65, 0xc0, 0x00, 0xff,
    0xf0, 0x6e, 0x3b, 0xfe, 0xc0, 0xff, 0x5a, 0xa2,
];

/// Load an RDB file from disk into `store`. Missing files are ignored cleanly (empty DB).
pub fn load_rdb_file(path: &Path, store: &Store) -> Result<(), String> {
    if !path.exists() {
        return Ok(());
    }
    let data = fs::read(path).map_err(|e| format!("failed to read RDB file: {e}"))?;
    parse_rdb(&data, store)
}

/// Parse binary RDB contents into `store`.
pub fn parse_rdb(data: &[u8], store: &Store) -> Result<(), String> {
    if data.len() < 9 || &data[0..5] != b"REDIS" {
        return Err("invalid RDB magic header".to_string());
    }
    let mut pos = 9; // Skip "REDISxxxx"
    let mut pending_expiry_ms: Option<u64> = None;

    while pos < data.len() {
        let opcode = data[pos];
        pos += 1;

        match opcode {
            0xFF => {
                // End of RDB file (followed by optional 8-byte CRC64 checksum).
                break;
            }
            0xFA => {
                // Auxiliary metadata field: key + value (both string-encoded).
                let _k = read_string(data, &mut pos)?;
                let _v = read_string(data, &mut pos)?;
            }
            0xFE => {
                // Database selector: length-encoded DB index.
                let _db_index = read_length(data, &mut pos)?;
            }
            0xFB => {
                // Hash table size hints: db_hash_table_size + expiry_hash_table_size.
                let _ht_size = read_length(data, &mut pos)?;
                let _exp_size = read_length(data, &mut pos)?;
            }
            0xFD => {
                // Expiry timestamp in seconds (4-byte unsigned little-endian).
                if pos + 4 > data.len() {
                    return Err("truncated RDB FD expiry".to_string());
                }
                let secs = u32::from_le_bytes(data[pos..pos + 4].try_into().unwrap()) as u64;
                pos += 4;
                pending_expiry_ms = Some(secs * 1000);
            }
            0xFC => {
                // Expiry timestamp in milliseconds (8-byte unsigned little-endian).
                if pos + 8 > data.len() {
                    return Err("truncated RDB FC expiry".to_string());
                }
                let ms = u64::from_le_bytes(data[pos..pos + 8].try_into().unwrap());
                pos += 8;
                pending_expiry_ms = Some(ms);
            }
            0x00 => {
                // String-encoded key-value pair.
                let key = read_string(data, &mut pos)?;
                let val = read_string(data, &mut pos)?;
                let exp = pending_expiry_ms.take();
                store.set(key, val, exp);
            }
            other => {
                return Err(format!("unsupported RDB opcode/value type: 0x{other:02x}"));
            }
        }
    }

    Ok(())
}

enum LenEncoding {
    Length(usize),
    Special(u8),
}

fn read_length_or_special(data: &[u8], pos: &mut usize) -> Result<LenEncoding, String> {
    if *pos >= data.len() {
        return Err("unexpected EOF reading RDB length".to_string());
    }
    let first = data[*pos];
    *pos += 1;
    let flag = (first & 0xC0) >> 6;
    let rem = first & 0x3F;

    match flag {
        0b00 => Ok(LenEncoding::Length(rem as usize)),
        0b01 => {
            if *pos >= data.len() {
                return Err("unexpected EOF reading 14-bit RDB length".to_string());
            }
            let next = data[*pos];
            *pos += 1;
            let len = ((rem as usize) << 8) | (next as usize);
            Ok(LenEncoding::Length(len))
        }
        0b10 => {
            if *pos + 4 > data.len() {
                return Err("unexpected EOF reading 32-bit RDB length".to_string());
            }
            let len = u32::from_be_bytes(data[*pos..*pos + 4].try_into().unwrap()) as usize;
            *pos += 4;
            Ok(LenEncoding::Length(len))
        }
        0b11 => Ok(LenEncoding::Special(rem)),
        _ => unreachable!(),
    }
}

fn read_length(data: &[u8], pos: &mut usize) -> Result<usize, String> {
    match read_length_or_special(data, pos)? {
        LenEncoding::Length(n) => Ok(n),
        LenEncoding::Special(code) => Err(format!("unexpected special encoding 0x{code:02x} for length")),
    }
}

fn read_string(data: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
    match read_length_or_special(data, pos)? {
        LenEncoding::Length(len) => {
            if *pos + len > data.len() {
                return Err("unexpected EOF reading RDB string".to_string());
            }
            let out = data[*pos..*pos + len].to_vec();
            *pos += len;
            Ok(out)
        }
        LenEncoding::Special(0) => {
            // 8-bit signed integer.
            if *pos >= data.len() {
                return Err("unexpected EOF reading RDB int8".to_string());
            }
            let v = data[*pos] as i8;
            *pos += 1;
            Ok(v.to_string().into_bytes())
        }
        LenEncoding::Special(1) => {
            // 16-bit signed little-endian integer.
            if *pos + 2 > data.len() {
                return Err("unexpected EOF reading RDB int16".to_string());
            }
            let v = i16::from_le_bytes(data[*pos..*pos + 2].try_into().unwrap());
            *pos += 2;
            Ok(v.to_string().into_bytes())
        }
        LenEncoding::Special(2) => {
            // 32-bit signed little-endian integer.
            if *pos + 4 > data.len() {
                return Err("unexpected EOF reading RDB int32".to_string());
            }
            let v = i32::from_le_bytes(data[*pos..*pos + 4].try_into().unwrap());
            *pos += 4;
            Ok(v.to_string().into_bytes())
        }
        LenEncoding::Special(code) => {
            Err(format!("unsupported RDB special string encoding: {code}"))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_empty_rdb_cleanly() {
        let store = Store::new();
        parse_rdb(EMPTY_RDB, &store).unwrap();
        assert!(store.keys("*").is_empty());
    }

    #[test]
    fn parses_keys_and_expiries_from_rdb() {
        // Minimal RDB with 2 keys: "foo"="bar" (no expiry) and "temp"="val" (far future expiry).
        let mut rdb = Vec::new();
        rdb.extend_from_slice(b"REDIS0011");
        rdb.push(0xFE);
        rdb.push(0x00);
        rdb.push(0xFB);
        rdb.push(0x02);
        rdb.push(0x01);
        // Key 1: foo -> bar
        rdb.push(0x00);
        rdb.push(3);
        rdb.extend_from_slice(b"foo");
        rdb.push(3);
        rdb.extend_from_slice(b"bar");
        // Key 2: expired key (1970)
        rdb.push(0xFC);
        rdb.extend_from_slice(&1000u64.to_le_bytes());
        rdb.push(0x00);
        rdb.push(3);
        rdb.extend_from_slice(b"old");
        rdb.push(3);
        rdb.extend_from_slice(b"val");
        // Key 3: future key (year 2100)
        rdb.push(0xFC);
        rdb.extend_from_slice(&4_102_444_800_000u64.to_le_bytes());
        rdb.push(0x00);
        rdb.push(4);
        rdb.extend_from_slice(b"keep");
        rdb.push(2);
        rdb.extend_from_slice(b"ok");
        rdb.push(0xFF);

        let store = Store::new();
        parse_rdb(&rdb, &store).unwrap();
        assert_eq!(store.get(b"foo").unwrap(), Some(b"bar".to_vec()));
        assert_eq!(store.get(b"old").unwrap(), None);
        assert_eq!(store.get(b"keep").unwrap(), Some(b"ok".to_vec()));
    }
}
