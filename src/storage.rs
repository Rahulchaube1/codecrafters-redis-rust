use std::cmp::Ordering;
use std::collections::{BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::mpsc::Sender;
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::resp::RespValue;

/// Current Unix timestamp in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Ordered float wrapper for Sorted Sets (rejects NaN at insertion time).
#[derive(Debug, Clone, Copy)]
pub struct OrderedF64(pub f64);

impl PartialEq for OrderedF64 {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == Ordering::Equal
    }
}

impl Eq for OrderedF64 {}

impl PartialOrd for OrderedF64 {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedF64 {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

/// Redis Sorted Set (ZSet) supporting O(log N) updates and lexicographical tie-breaking.
#[derive(Debug, Default, Clone)]
pub struct SortedSet {
    scores: HashMap<Vec<u8>, f64>,
    ordered: BTreeSet<(OrderedF64, Vec<u8>)>,
}

impl SortedSet {
    /// Insert or update a member's score. Returns `true` if a new member was added.
    pub fn add(&mut self, score: f64, member: Vec<u8>) -> bool {
        if let Some(old_score) = self.scores.insert(member.clone(), score) {
            self.ordered.remove(&(OrderedF64(old_score), member.clone()));
            self.ordered.insert((OrderedF64(score), member));
            false
        } else {
            self.ordered.insert((OrderedF64(score), member));
            true
        }
    }

    pub fn remove(&mut self, member: &[u8]) -> bool {
        if let Some(old_score) = self.scores.remove(member) {
            self.ordered
                .remove(&(OrderedF64(old_score), member.to_vec()));
            true
        } else {
            false
        }
    }

    pub fn score(&self, member: &[u8]) -> Option<f64> {
        self.scores.get(member).copied()
    }

    pub fn rank(&self, member: &[u8]) -> Option<usize> {
        let score = self.scores.get(member).copied()?;
        let target = (OrderedF64(score), member.to_vec());
        self.ordered.iter().position(|item| item == &target)
    }

    pub fn len(&self) -> usize {
        self.scores.len()
    }

    pub fn range(&self, start: i64, stop: i64) -> Vec<Vec<u8>> {
        let len = self.ordered.len() as i64;
        if len == 0 {
            return Vec::new();
        }
        let s = normalize_index(start, len);
        let e = normalize_index(stop, len);
        if s > e || s >= len {
            return Vec::new();
        }
        let e = e.min(len - 1);
        self.ordered
            .iter()
            .skip(s as usize)
            .take((e - s + 1) as usize)
            .map(|(_, m)| m.clone())
            .collect()
    }
}

/// Redis Stream entry ID (`<millisecondsTime>-<sequenceNumber>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

impl StreamId {
    pub fn parse_exact(s: &str) -> Result<Self, String> {
        let (ms_s, seq_s) = s
            .split_once('-')
            .ok_or_else(|| "ERR Invalid stream ID specified as stream command argument".to_string())?;
        let ms = ms_s
            .parse::<u64>()
            .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
        let seq = seq_s
            .parse::<u64>()
            .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
        Ok(Self { ms, seq })
    }

    pub fn parse_range_bound(s: &str, is_end: bool) -> Result<Self, String> {
        if s == "-" {
            return Ok(Self { ms: 0, seq: 0 });
        }
        if s == "+" {
            return Ok(Self {
                ms: u64::MAX,
                seq: u64::MAX,
            });
        }
        if let Some((ms_s, seq_s)) = s.split_once('-') {
            let ms = ms_s
                .parse::<u64>()
                .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
            let seq = seq_s
                .parse::<u64>()
                .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
            Ok(Self { ms, seq })
        } else {
            let ms = s
                .parse::<u64>()
                .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
            Ok(Self {
                ms,
                seq: if is_end { u64::MAX } else { 0 },
            })
        }
    }
}

#[derive(Debug, Clone)]
pub struct StreamEntry {
    pub id: StreamId,
    pub fields: Vec<(Vec<u8>, Vec<u8>)>,
}

#[derive(Debug, Clone)]
pub enum Value {
    String(Vec<u8>),
    List(VecDeque<Vec<u8>>),
    Stream(Vec<StreamEntry>),
    ZSet(SortedSet),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::String(_) => "string",
            Value::List(_) => "list",
            Value::Stream(_) => "stream",
            Value::ZSet(_) => "zset",
        }
    }
}

#[derive(Debug, Clone)]
struct Entry {
    value: Value,
    expires_at_ms: Option<u64>,
}

impl Entry {
    fn is_expired(&self, now: u64) -> bool {
        matches!(self.expires_at_ms, Some(exp) if now >= exp)
    }
}

#[derive(Default)]
struct StoreInner {
    entries: HashMap<Vec<u8>, Entry>,
    /// Monotonic per-key modification version for `WATCH` optimistic locking.
    key_versions: HashMap<Vec<u8>, u64>,
    next_version: u64,
    /// FIFO queue of waiting client ticket IDs per list key (for BLPOP fairness).
    list_waiters: HashMap<Vec<u8>, VecDeque<u64>>,
    next_waiter_id: u64,
}

impl StoreInner {
    fn touch_key(&mut self, key: &[u8]) {
        self.next_version += 1;
        self.key_versions.insert(key.to_vec(), self.next_version);
    }

    fn get_live(&mut self, key: &[u8]) -> Option<&Value> {
        let now = now_ms();
        let expired = self
            .entries
            .get(key)
            .map(|e| e.is_expired(now))
            .unwrap_or(false);
        if expired {
            self.entries.remove(key);
            self.touch_key(key);
            return None;
        }
        self.entries.get(key).map(|e| &e.value)
    }

    fn get_live_mut(&mut self, key: &[u8]) -> Option<&mut Value> {
        let now = now_ms();
        let expired = self
            .entries
            .get(key)
            .map(|e| e.is_expired(now))
            .unwrap_or(false);
        if expired {
            self.entries.remove(key);
            self.touch_key(key);
            return None;
        }
        self.entries.get_mut(key).map(|e| &mut e.value)
    }
}

/// Thread-safe in-memory Redis data store with blocking primitives.
#[derive(Default)]
pub struct Store {
    inner: Mutex<StoreInner>,
    cvar: Condvar,
}

impl Store {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the current modification version of `key` (0 if never modified).
    /// Also triggers lazy expiry check so an expired watched key bumps its version.
    pub fn key_version(&self, key: &[u8]) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        let _ = inner.get_live(key);
        inner.key_versions.get(key).copied().unwrap_or(0)
    }

    // ------------------------------------------------------------------
    // String & Key operations
    // ------------------------------------------------------------------

    pub fn set(&self, key: Vec<u8>, val: Vec<u8>, expires_at_ms: Option<u64>) {
        let mut inner = self.inner.lock().unwrap();
        inner.touch_key(&key);
        inner.entries.insert(
            key,
            Entry {
                value: Value::String(val),
                expires_at_ms,
            },
        );
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(None),
            Some(Value::String(b)) => Ok(Some(b.clone())),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn key_type(&self, key: &[u8]) -> &'static str {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            Some(v) => v.type_name(),
            None => "none",
        }
    }

    pub fn keys(&self, pattern: &str) -> Vec<Vec<u8>> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        inner.entries.retain(|_, e| !e.is_expired(now));
        inner
            .entries
            .keys()
            .filter(|k| glob_match(pattern.as_bytes(), k))
            .cloned()
            .collect()
    }

    pub fn incr(&self, key: Vec<u8>) -> Result<i64, String> {
        let mut inner = self.inner.lock().unwrap();
        let now = now_ms();
        let expired = inner
            .entries
            .get(&key)
            .map(|e| e.is_expired(now))
            .unwrap_or(false);
        if expired {
            inner.entries.remove(&key);
            inner.touch_key(&key);
        }

        let res = match inner.entries.get_mut(&key) {
            None => {
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::String(b"1".to_vec()),
                        expires_at_ms: None,
                    },
                );
                Ok(1)
            }
            Some(entry) => match &mut entry.value {
                Value::String(bytes) => {
                    let s = std::str::from_utf8(bytes)
                        .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
                    let n = s
                        .parse::<i64>()
                        .map_err(|_| "ERR value is not an integer or out of range".to_string())?;
                    let next = n
                        .checked_add(1)
                        .ok_or_else(|| "ERR increment or decrement would overflow".to_string())?;
                    *bytes = next.to_string().into_bytes();
                    Ok(next)
                }
                _ => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
            },
        };
        if res.is_ok() {
            inner.touch_key(&key);
        }
        res
    }

    // ------------------------------------------------------------------
    // List operations
    // ------------------------------------------------------------------

    pub fn rpush(&self, key: Vec<u8>, values: Vec<Vec<u8>>) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        let new_len = match inner.get_live_mut(&key) {
            None => {
                let mut deque = VecDeque::with_capacity(values.len());
                for v in values {
                    deque.push_back(v);
                }
                let len = deque.len();
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::List(deque),
                        expires_at_ms: None,
                    },
                );
                len
            }
            Some(Value::List(deque)) => {
                for v in values {
                    deque.push_back(v);
                }
                deque.len()
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        inner.touch_key(&key);
        self.cvar.notify_all();
        Ok(new_len)
    }

    pub fn lpush(&self, key: Vec<u8>, values: Vec<Vec<u8>>) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        let new_len = match inner.get_live_mut(&key) {
            None => {
                let mut deque = VecDeque::with_capacity(values.len());
                for v in values {
                    deque.push_front(v);
                }
                let len = deque.len();
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::List(deque),
                        expires_at_ms: None,
                    },
                );
                len
            }
            Some(Value::List(deque)) => {
                for v in values {
                    deque.push_front(v);
                }
                deque.len()
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        inner.touch_key(&key);
        self.cvar.notify_all();
        Ok(new_len)
    }

    pub fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(Vec::new()),
            Some(Value::List(deque)) => {
                let len = deque.len() as i64;
                if len == 0 {
                    return Ok(Vec::new());
                }
                let s = normalize_index(start, len);
                let e = normalize_index(stop, len);
                if s > e || s >= len {
                    return Ok(Vec::new());
                }
                let e = e.min(len - 1);
                Ok(deque
                    .iter()
                    .skip(s as usize)
                    .take((e - s + 1) as usize)
                    .cloned()
                    .collect())
            }
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn llen(&self, key: &[u8]) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(0),
            Some(Value::List(deque)) => Ok(deque.len()),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn lpop(&self, key: &[u8], count: Option<usize>) -> Result<Vec<Vec<u8>>, String> {
        let mut inner = self.inner.lock().unwrap();
        let n = count.unwrap_or(1);
        let popped = match inner.get_live_mut(key) {
            None => return Ok(Vec::new()),
            Some(Value::List(deque)) => {
                let mut out = Vec::with_capacity(n.min(deque.len()));
                for _ in 0..n {
                    if let Some(item) = deque.pop_front() {
                        out.push(item);
                    } else {
                        break;
                    }
                }
                let empty = deque.is_empty();
                (out, empty)
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        if popped.1 {
            inner.entries.remove(key);
        }
        if !popped.0.is_empty() {
            inner.touch_key(key);
        }
        Ok(popped.0)
    }

    /// Blocking LPOP across one or more keys with FIFO fairness.
    /// `timeout` of `None` means block indefinitely (timeout = 0 in Redis).
    pub fn blpop(
        &self,
        keys: &[Vec<u8>],
        timeout: Option<Duration>,
    ) -> Result<Option<(Vec<u8>, Vec<u8>)>, String> {
        let mut inner = self.inner.lock().unwrap();

        // Fast path: check if any key already has an item.
        for key in keys {
            if let Some(val) = try_pop_front(&mut inner, key)? {
                return Ok(Some((key.clone(), val)));
            }
        }

        // Register a FIFO ticket on every watched key.
        inner.next_waiter_id += 1;
        let my_id = inner.next_waiter_id;
        for key in keys {
            inner
                .list_waiters
                .entry(key.clone())
                .or_default()
                .push_back(my_id);
        }

        let deadline = timeout.map(|d| Instant::now() + d);

        let result = loop {
            // Check keys in order, respecting FIFO turn at the front of each key's waiter queue.
            let mut found = None;
            for key in keys {
                let is_my_turn = inner
                    .list_waiters
                    .get(key)
                    .and_then(|q| q.front())
                    .copied()
                    == Some(my_id);
                if is_my_turn {
                    match try_pop_front(&mut inner, key) {
                        Ok(Some(val)) => {
                            found = Some(Ok(Some((key.clone(), val))));
                            break;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            found = Some(Err(e));
                            break;
                        }
                    }
                }
            }
            if let Some(res) = found {
                break res;
            }

            match deadline {
                None => {
                    inner = self.cvar.wait(inner).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        break Ok(None);
                    }
                    let (guard, wait_res) = self.cvar.wait_timeout(inner, dl - now).unwrap();
                    inner = guard;
                    if wait_res.timed_out() {
                        // One final check before giving up.
                        for key in keys {
                            let is_my_turn = inner
                                .list_waiters
                                .get(key)
                                .and_then(|q| q.front())
                                .copied()
                                == Some(my_id);
                            if is_my_turn {
                                if let Ok(Some(val)) = try_pop_front(&mut inner, key) {
                                    found = Some(Ok(Some((key.clone(), val))));
                                    break;
                                }
                            }
                        }
                        break found.unwrap_or(Ok(None));
                    }
                }
            }
        };

        // Clean up our waiter ticket from all keys and wake the next waiter if needed.
        for key in keys {
            if let Some(q) = inner.list_waiters.get_mut(key) {
                q.retain(|&id| id != my_id);
                if q.is_empty() {
                    inner.list_waiters.remove(key);
                }
            }
        }
        self.cvar.notify_all();
        result
    }

    // ------------------------------------------------------------------
    // Stream operations
    // ------------------------------------------------------------------

    pub fn xadd(
        &self,
        key: Vec<u8>,
        id_spec: &str,
        fields: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<StreamId, String> {
        let mut inner = self.inner.lock().unwrap();
        let last_id = match inner.get_live(&key) {
            None => None,
            Some(Value::Stream(entries)) => entries.last().map(|e| e.id),
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };

        let new_id = if id_spec == "*" {
            let ms = now_ms();
            match last_id {
                Some(last) if ms <= last.ms => StreamId {
                    ms: last.ms,
                    seq: last.seq + 1,
                },
                _ => StreamId {
                    ms,
                    seq: if ms == 0 { 1 } else { 0 },
                },
            }
        } else if let Some(ms_str) = id_spec.strip_suffix("-*") {
            let ms = ms_str
                .parse::<u64>()
                .map_err(|_| "ERR Invalid stream ID specified as stream command argument".to_string())?;
            let seq = match last_id {
                Some(last) if last.ms == ms => last.seq + 1,
                Some(last) if ms < last.ms => {
                    return Err(
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                            .to_string(),
                    );
                }
                _ => {
                    if ms == 0 {
                        1
                    } else {
                        0
                    }
                }
            };
            StreamId { ms, seq }
        } else {
            let parsed = StreamId::parse_exact(id_spec)?;
            if parsed.ms == 0 && parsed.seq == 0 {
                return Err("ERR The ID specified in XADD must be greater than 0-0".to_string());
            }
            if let Some(last) = last_id {
                if parsed <= last {
                    return Err(
                        "ERR The ID specified in XADD is equal or smaller than the target stream top item"
                            .to_string(),
                    );
                }
            }
            parsed
        };

        match inner.get_live_mut(&key) {
            None => {
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::Stream(vec![StreamEntry { id: new_id, fields }]),
                        expires_at_ms: None,
                    },
                );
            }
            Some(Value::Stream(entries)) => {
                entries.push(StreamEntry { id: new_id, fields });
            }
            Some(_) => unreachable!(),
        }
        inner.touch_key(&key);
        self.cvar.notify_all();
        Ok(new_id)
    }

    pub fn xrange(
        &self,
        key: &[u8],
        start: StreamId,
        end: StreamId,
    ) -> Result<Vec<StreamEntry>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(Vec::new()),
            Some(Value::Stream(entries)) => Ok(entries
                .iter()
                .filter(|e| e.id >= start && e.id <= end)
                .cloned()
                .collect()),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    /// Read entries strictly greater than each stream's ID, optionally blocking.
    pub fn xread(
        &self,
        queries: &[(Vec<u8>, String)],
        block_ms: Option<u64>,
    ) -> Result<Option<Vec<(Vec<u8>, Vec<StreamEntry>)>>, String> {
        let mut inner = self.inner.lock().unwrap();

        // Resolve `$` once at command start to each stream's current top ID.
        let mut resolved: Vec<(Vec<u8>, StreamId)> = Vec::with_capacity(queries.len());
        for (key, id_str) in queries {
            let id = if id_str == "$" {
                match inner.get_live(key) {
                    Some(Value::Stream(entries)) => entries
                        .last()
                        .map(|e| e.id)
                        .unwrap_or(StreamId { ms: 0, seq: 0 }),
                    None => StreamId { ms: 0, seq: 0 },
                    Some(_) => {
                        return Err(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .to_string(),
                        )
                    }
                }
            } else {
                StreamId::parse_range_bound(id_str, false)?
            };
            resolved.push((key.clone(), id));
        }

        let collect = |inner: &mut StoreInner| -> Result<Vec<(Vec<u8>, Vec<StreamEntry>)>, String> {
            let mut out = Vec::new();
            for (key, after_id) in &resolved {
                match inner.get_live(key) {
                    None => {}
                    Some(Value::Stream(entries)) => {
                        let matched: Vec<StreamEntry> = entries
                            .iter()
                            .filter(|e| e.id > *after_id)
                            .cloned()
                            .collect();
                        if !matched.is_empty() {
                            out.push((key.clone(), matched));
                        }
                    }
                    Some(_) => {
                        return Err(
                            "WRONGTYPE Operation against a key holding the wrong kind of value"
                                .to_string(),
                        )
                    }
                }
            }
            Ok(out)
        };

        let initial = collect(&mut inner)?;
        if !initial.is_empty() {
            return Ok(Some(initial));
        }

        let Some(ms) = block_ms else {
            return Ok(None);
        };

        let deadline = if ms == 0 {
            None
        } else {
            Some(Instant::now() + Duration::from_millis(ms))
        };

        loop {
            match deadline {
                None => {
                    inner = self.cvar.wait(inner).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(None);
                    }
                    let (guard, wait_res) = self.cvar.wait_timeout(inner, dl - now).unwrap();
                    inner = guard;
                    let batch = collect(&mut inner)?;
                    if !batch.is_empty() {
                        return Ok(Some(batch));
                    }
                    if wait_res.timed_out() {
                        return Ok(None);
                    }
                    continue;
                }
            }
            let batch = collect(&mut inner)?;
            if !batch.is_empty() {
                return Ok(Some(batch));
            }
        }
    }

    // ------------------------------------------------------------------
    // Sorted Set operations
    // ------------------------------------------------------------------

    pub fn zadd(&self, key: Vec<u8>, items: Vec<(f64, Vec<u8>)>) -> Result<usize, String> {
        for (score, _) in &items {
            if score.is_nan() {
                return Err("ERR resulting score is not a number (NaN)".to_string());
            }
        }
        let mut inner = self.inner.lock().unwrap();
        let added = match inner.get_live_mut(&key) {
            None => {
                let mut zset = SortedSet::default();
                let mut count = 0;
                for (score, member) in items {
                    if zset.add(score, member) {
                        count += 1;
                    }
                }
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::ZSet(zset),
                        expires_at_ms: None,
                    },
                );
                count
            }
            Some(Value::ZSet(zset)) => {
                let mut count = 0;
                for (score, member) in items {
                    if zset.add(score, member) {
                        count += 1;
                    }
                }
                count
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        inner.touch_key(&key);
        Ok(added)
    }

    pub fn zrank(&self, key: &[u8], member: &[u8]) -> Result<Option<usize>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(None),
            Some(Value::ZSet(zset)) => Ok(zset.rank(member)),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn zrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(Vec::new()),
            Some(Value::ZSet(zset)) => Ok(zset.range(start, stop)),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn zcard(&self, key: &[u8]) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(0),
            Some(Value::ZSet(zset)) => Ok(zset.len()),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn zscore(&self, key: &[u8], member: &[u8]) -> Result<Option<f64>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(None),
            Some(Value::ZSet(zset)) => Ok(zset.score(member)),
            Some(_) => Err("WRONGTYPE Operation against a key holding the wrong kind of value".to_string()),
        }
    }

    pub fn zrem(&self, key: &[u8], members: &[Vec<u8>]) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        let (removed, empty) = match inner.get_live_mut(key) {
            None => return Ok(0),
            Some(Value::ZSet(zset)) => {
                let mut count = 0;
                for m in members {
                    if zset.remove(m) {
                        count += 1;
                    }
                }
                (count, zset.len() == 0)
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        if empty {
            inner.entries.remove(key);
        }
        if removed > 0 {
            inner.touch_key(key);
        }
        Ok(removed)
    }

    pub fn zall(&self, key: &[u8]) -> Result<Vec<(f64, Vec<u8>)>, String> {
        let mut inner = self.inner.lock().unwrap();
        match inner.get_live(key) {
            None => Ok(Vec::new()),
            Some(Value::ZSet(zset)) => Ok(zset
                .ordered
                .iter()
                .map(|(score, member)| (score.0, member.clone()))
                .collect()),
            Some(_) => Err(
                "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
            ),
        }
    }

    // ------------------------------------------------------------------
    // Bitmap operations (backed directly by String bytes, MSB-first)
    // ------------------------------------------------------------------

    pub fn setbit(&self, key: Vec<u8>, offset: usize, bit: u8) -> Result<i64, String> {
        let mut inner = self.inner.lock().unwrap();
        let byte_idx = offset / 8;
        let mask = 1u8 << (7 - (offset % 8));

        let old_bit = match inner.get_live_mut(&key) {
            None => {
                let mut bytes = vec![0u8; byte_idx + 1];
                if bit == 1 {
                    bytes[byte_idx] |= mask;
                }
                inner.entries.insert(
                    key.clone(),
                    Entry {
                        value: Value::String(bytes),
                        expires_at_ms: None,
                    },
                );
                0
            }
            Some(Value::String(bytes)) => {
                if bytes.len() <= byte_idx {
                    bytes.resize(byte_idx + 1, 0);
                }
                let old = if (bytes[byte_idx] & mask) != 0 { 1 } else { 0 };
                if bit == 1 {
                    bytes[byte_idx] |= mask;
                } else {
                    bytes[byte_idx] &= !mask;
                }
                old
            }
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        inner.touch_key(&key);
        Ok(old_bit)
    }

    pub fn getbit(&self, key: &[u8], offset: usize) -> Result<i64, String> {
        let mut inner = self.inner.lock().unwrap();
        let byte_idx = offset / 8;
        let mask = 1u8 << (7 - (offset % 8));

        match inner.get_live(key) {
            None => Ok(0),
            Some(Value::String(bytes)) => {
                if byte_idx >= bytes.len() {
                    Ok(0)
                } else {
                    Ok(if (bytes[byte_idx] & mask) != 0 { 1 } else { 0 })
                }
            }
            Some(_) => Err(
                "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
            ),
        }
    }

    pub fn bitcount(
        &self,
        key: &[u8],
        range: Option<(i64, i64, bool)>,
    ) -> Result<i64, String> {
        let mut inner = self.inner.lock().unwrap();
        let bytes = match inner.get_live(key) {
            None => return Ok(0),
            Some(Value::String(b)) => b,
            Some(_) => {
                return Err(
                    "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
                )
            }
        };
        if bytes.is_empty() {
            return Ok(0);
        }

        let Some((start, stop, is_bit)) = range else {
            let total: u32 = bytes.iter().map(|b| b.count_ones()).sum();
            return Ok(total as i64);
        };

        if !is_bit {
            let len = bytes.len() as i64;
            let s = normalize_index(start, len);
            let e = normalize_index(stop, len);
            if s > e || s >= len {
                return Ok(0);
            }
            let e = e.min(len - 1);
            let total: u32 = bytes[s as usize..=e as usize]
                .iter()
                .map(|b| b.count_ones())
                .sum();
            Ok(total as i64)
        } else {
            let total_bits = (bytes.len() * 8) as i64;
            let s = normalize_index(start, total_bits);
            let e = normalize_index(stop, total_bits);
            if s > e || s >= total_bits {
                return Ok(0);
            }
            let e = e.min(total_bits - 1);
            let mut count = 0i64;
            for bit_idx in s..=e {
                let byte_i = (bit_idx / 8) as usize;
                let mask = 1u8 << (7 - (bit_idx % 8));
                if (bytes[byte_i] & mask) != 0 {
                    count += 1;
                }
            }
            Ok(count)
        }
    }

    pub fn bitop(
        &self,
        op: &[u8],
        dest: Vec<u8>,
        src_keys: &[Vec<u8>],
    ) -> Result<usize, String> {
        let mut inner = self.inner.lock().unwrap();
        let mut sources: Vec<Vec<u8>> = Vec::with_capacity(src_keys.len());
        for k in src_keys {
            match inner.get_live(k) {
                None => sources.push(Vec::new()),
                Some(Value::String(b)) => sources.push(b.clone()),
                Some(_) => {
                    return Err(
                        "WRONGTYPE Operation against a key holding the wrong kind of value"
                            .to_string(),
                    )
                }
            }
        }

        let max_len = sources.iter().map(|s| s.len()).max().unwrap_or(0);
        if max_len == 0 {
            if inner.entries.remove(&dest).is_some() {
                inner.touch_key(&dest);
            }
            return Ok(0);
        }

        let mut out = vec![0u8; max_len];
        match op {
            b"AND" => {
                for i in 0..max_len {
                    let mut acc = 0xFFu8;
                    for s in &sources {
                        acc &= s.get(i).copied().unwrap_or(0);
                    }
                    out[i] = acc;
                }
            }
            b"OR" => {
                for i in 0..max_len {
                    let mut acc = 0x00u8;
                    for s in &sources {
                        acc |= s.get(i).copied().unwrap_or(0);
                    }
                    out[i] = acc;
                }
            }
            b"XOR" => {
                for i in 0..max_len {
                    let mut acc = 0x00u8;
                    for s in &sources {
                        acc ^= s.get(i).copied().unwrap_or(0);
                    }
                    out[i] = acc;
                }
            }
            b"NOT" => {
                for i in 0..max_len {
                    out[i] = !sources[0].get(i).copied().unwrap_or(0);
                }
            }
            _ => return Err("ERR syntax error".to_string()),
        }

        let len = out.len();
        inner.touch_key(&dest);
        inner.entries.insert(
            dest,
            Entry {
                value: Value::String(out),
                expires_at_ms: None,
            },
        );
        Ok(len)
    }
}

fn try_pop_front(inner: &mut StoreInner, key: &[u8]) -> Result<Option<Vec<u8>>, String> {
    let popped = match inner.get_live_mut(key) {
        None => return Ok(None),
        Some(Value::List(deque)) => {
            let item = deque.pop_front();
            let empty = deque.is_empty();
            (item, empty)
        }
        Some(_) => {
            return Err(
                "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
            )
        }
    };
    if popped.1 {
        inner.entries.remove(key);
    }
    if popped.0.is_some() {
        inner.touch_key(key);
    }
    Ok(popped.0)
}

fn normalize_index(idx: i64, len: i64) -> i64 {
    if idx < 0 {
        (len + idx).max(0)
    } else {
        idx
    }
}

/// Simple Redis glob matcher supporting `*`, `?`, and exact bytes.
fn glob_match(pattern: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);

    while t < text.len() {
        if p < pattern.len() && (pattern[p] == b'?' || pattern[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pattern.len() && pattern[p] == b'*' {
            star_p = Some(p);
            star_t = t;
            p += 1;
        } else if let Some(sp) = star_p {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while p < pattern.len() && pattern[p] == b'*' {
        p += 1;
    }
    p == pattern.len()
}

// ------------------------------------------------------------------
// Pub/Sub Broker
// ------------------------------------------------------------------

#[derive(Default)]
struct BrokerInner {
    next_id: u64,
    channels: HashMap<Vec<u8>, Vec<(u64, Sender<RespValue>)>>,
}

/// Thread-safe Pub/Sub fan-out broker.
#[derive(Default)]
pub struct PubSubBroker {
    inner: Mutex<BrokerInner>,
}

impl PubSubBroker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn alloc_client_id(&self) -> u64 {
        let mut inner = self.inner.lock().unwrap();
        inner.next_id += 1;
        inner.next_id
    }

    pub fn subscribe(&self, client_id: u64, channel: Vec<u8>, tx: Sender<RespValue>) {
        let mut inner = self.inner.lock().unwrap();
        let subs = inner.channels.entry(channel).or_default();
        if !subs.iter().any(|(id, _)| *id == client_id) {
            subs.push((client_id, tx));
        }
    }

    pub fn unsubscribe(&self, client_id: u64, channel: &[u8]) {
        let mut inner = self.inner.lock().unwrap();
        if let Some(subs) = inner.channels.get_mut(channel) {
            subs.retain(|(id, _)| *id != client_id);
            if subs.is_empty() {
                inner.channels.remove(channel);
            }
        }
    }

    pub fn unsubscribe_all(&self, client_id: u64) {
        let mut inner = self.inner.lock().unwrap();
        inner.channels.retain(|_, subs| {
            subs.retain(|(id, _)| *id != client_id);
            !subs.is_empty()
        });
    }

    pub fn publish(&self, channel: &[u8], payload: &[u8]) -> usize {
        let mut inner = self.inner.lock().unwrap();
        let Some(subs) = inner.channels.get_mut(channel) else {
            return 0;
        };
        let msg = RespValue::Array(vec![
            RespValue::bulk_str("message"),
            RespValue::BulkString(channel.to_vec()),
            RespValue::BulkString(payload.to_vec()),
        ]);
        let mut delivered = 0;
        subs.retain(|(_, tx)| {
            if tx.send(msg.clone()).is_ok() {
                delivered += 1;
                true
            } else {
                false
            }
        });
        delivered
    }
}
