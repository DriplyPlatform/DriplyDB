//! Append-only event streams with durable consumer offsets (DRIP-003).
//!
//! Sequence numbers are assigned inside the serialized write transaction, so they
//! follow commit order with no gaps. Delivery to consumers is at-least-once: a
//! consumer reads after its stored offset, processes, then acknowledges. Event IDs
//! make producers idempotent.

use crate::{Change, Read, WriteTxn, MAX_SCAN_LIMIT};
use driply_types::{
    decode_envelope, encode_envelope, prefix_end, tag, validate_id, validate_name, Error, KeyBuf, Result, Value,
};

#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    pub seq: u64,
    pub event_id: String,
    pub payload: Value,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Appended {
    pub seq: u64,
    /// True when `event_id` was already in the stream; `seq` is the original's.
    pub duplicate: bool,
}

fn head_key(ws: u64, stream: u32) -> Vec<u8> {
    KeyBuf::new(tag::STREAM_HEAD, ws).u32(stream).build()
}
fn event_key(ws: u64, stream: u32, seq: u64) -> Vec<u8> {
    KeyBuf::new(tag::EVENT, ws).u32(stream).u64(seq).build()
}
fn event_id_key(ws: u64, stream: u32, event_id: &str) -> Vec<u8> {
    KeyBuf::new(tag::EVENT_ID, ws).u32(stream).tail(event_id.as_bytes()).build()
}
fn consumer_key(ws: u64, stream: u32, consumer: &str) -> Vec<u8> {
    KeyBuf::new(tag::CONSUMER, ws).u32(stream).tail(consumer.as_bytes()).build()
}

fn be_u64(bytes: &[u8]) -> Result<u64> {
    let arr: [u8; 8] = bytes.try_into().map_err(|_| Error::corrupt("sequence is not 8 bytes"))?;
    Ok(u64::from_be_bytes(arr))
}

fn decode_event(stored: &[u8]) -> Result<Event> {
    let (seq, payload) = decode_envelope(stored)?;
    match Value::decode(payload)? {
        Value::List(mut parts) if parts.len() == 2 => {
            let payload = parts.pop().unwrap();
            match parts.pop().unwrap() {
                Value::Str(event_id) => Ok(Event { seq, event_id, payload }),
                _ => Err(Error::corrupt("event id is not a string")),
            }
        }
        _ => Err(Error::corrupt("malformed event")),
    }
}

/// Stream read operations, on read and write transactions alike.
pub trait StreamRead: Read {
    /// Sequence number of the newest event; 0 for an empty or unknown stream.
    fn stream_head(&self, stream: &str) -> Result<u64> {
        validate_name("stream", stream)?;
        let Some(sid) = self.lookup_name(tag::STREAM_NAME, stream)? else {
            return Ok(0);
        };
        match self.kv().get(&head_key(self.workspace(), sid))? {
            Some(b) => be_u64(&b),
            None => Ok(0),
        }
    }

    /// Events with `seq > after`, in sequence order.
    fn events(&self, stream: &str, after: u64, limit: usize) -> Result<Vec<Event>> {
        validate_name("stream", stream)?;
        let Some(sid) = self.lookup_name(tag::STREAM_NAME, stream)? else {
            return Ok(Vec::new());
        };
        let Some(first) = after.checked_add(1) else {
            return Ok(Vec::new());
        };
        let start = event_key(self.workspace(), sid, first);
        let end = prefix_end(&KeyBuf::new(tag::EVENT, self.workspace()).u32(sid).build());
        self.kv().scan(&start, &end, limit.min(MAX_SCAN_LIMIT), false)?.iter().map(|(_, v)| decode_event(v)).collect()
    }

    /// Last sequence number the consumer acknowledged; 0 if it never did.
    fn consumer_offset(&self, stream: &str, consumer: &str) -> Result<u64> {
        validate_name("stream", stream)?;
        validate_id("consumer", consumer)?;
        let Some(sid) = self.lookup_name(tag::STREAM_NAME, stream)? else {
            return Ok(0);
        };
        match self.kv().get(&consumer_key(self.workspace(), sid, consumer))? {
            Some(b) => be_u64(&b),
            None => Ok(0),
        }
    }

    /// Events the consumer has not acknowledged yet.
    fn pending(&self, stream: &str, consumer: &str, limit: usize) -> Result<Vec<Event>> {
        let offset = self.consumer_offset(stream, consumer)?;
        self.events(stream, offset, limit)
    }
}

impl<T: Read + ?Sized> StreamRead for T {}

impl WriteTxn<'_> {
    /// Append an event. Re-appending an `event_id` already in the stream is a
    /// no-op that reports the original sequence number.
    pub fn append(&mut self, stream: &str, event_id: &str, payload: &Value) -> Result<Appended> {
        validate_id("event id", event_id)?;
        let sid = self.ensure_name(tag::STREAM_NAME, "stream", stream)?;
        let id_key = event_id_key(self.ws, sid, event_id);
        if let Some(existing) = self.kv.get(&id_key)? {
            return Ok(Appended { seq: be_u64(&existing)?, duplicate: true });
        }
        let hkey = head_key(self.ws, sid);
        let head = match self.kv.get(&hkey)? {
            Some(b) => be_u64(&b)?,
            None => 0,
        };
        let seq = head
            .checked_add(1)
            .ok_or_else(|| Error::corrupt(format!("stream {stream:?} has no sequence numbers left")))?;
        let body = Value::List(vec![Value::Str(event_id.to_string()), payload.clone()]).encode()?;
        self.put_tracked(&event_key(self.ws, sid, seq), &encode_envelope(seq, &body), None)?;
        self.put_tracked(&id_key, &seq.to_be_bytes(), None)?;
        self.kv.put(&hkey, &seq.to_be_bytes())?;
        self.note(Change::EventAppended { stream: stream.to_string(), event_id: event_id.to_string(), seq })?;
        Ok(Appended { seq, duplicate: false })
    }

    /// Advance a consumer's durable offset. Never moves backwards; returns the
    /// offset now stored. Acknowledging beyond the stream head is invalid.
    pub fn ack(&mut self, stream: &str, consumer: &str, seq: u64) -> Result<u64> {
        let head = self.stream_head(stream)?;
        if seq > head {
            return Err(Error::invalid(format!("cannot acknowledge {seq}: stream head is {head}")));
        }
        let current = self.consumer_offset(stream, consumer)?;
        if seq <= current {
            return Ok(current);
        }
        self.set_offset(stream, consumer, seq)?;
        Ok(seq)
    }

    /// Explicitly move a consumer to any offset at or below the head, including
    /// backwards for replay.
    pub fn reset_consumer(&mut self, stream: &str, consumer: &str, seq: u64) -> Result<()> {
        let head = self.stream_head(stream)?;
        if seq > head {
            return Err(Error::invalid(format!("cannot reset to {seq}: stream head is {head}")));
        }
        self.set_offset(stream, consumer, seq)
    }

    fn set_offset(&mut self, stream: &str, consumer: &str, seq: u64) -> Result<()> {
        validate_id("consumer", consumer)?;
        let sid = self.ensure_name(tag::STREAM_NAME, "stream", stream)?;
        self.kv.put(&consumer_key(self.ws, sid, consumer), &seq.to_be_bytes())?;
        self.note(Change::ConsumerMoved { stream: stream.to_string(), consumer: consumer.to_string(), offset: seq })
    }

    /// Retention: delete events with `seq <= through`, at most [`MAX_SCAN_LIMIT`]
    /// per call. Returns how many were deleted; call again until it returns 0.
    ///
    /// Refuses with `Conflict` if a registered consumer has not acknowledged up to
    /// `through`, unless `force` is set. Deduplication by event ID no longer
    /// applies to deleted events.
    pub fn trim(&mut self, stream: &str, through: u64, force: bool) -> Result<usize> {
        validate_name("stream", stream)?;
        let Some(sid) = self.lookup_name(tag::STREAM_NAME, stream)? else {
            return Ok(0);
        };
        let through = through.min(self.stream_head(stream)?);
        if !force {
            let prefix = KeyBuf::new(tag::CONSUMER, self.ws).u32(sid).build();
            for (k, v) in self.kv.scan(&prefix, &prefix_end(&prefix), MAX_SCAN_LIMIT, false)? {
                let offset = be_u64(&v)?;
                if offset < through {
                    return Err(Error::conflict(format!(
                        "consumer {:?} is at {offset}; trimming through {through} would delete events it has not replayed",
                        String::from_utf8_lossy(&k[prefix.len()..])
                    )));
                }
            }
        }
        let start = event_key(self.ws, sid, 0);
        let end = match through.checked_add(1) {
            Some(n) => event_key(self.ws, sid, n),
            None => prefix_end(&KeyBuf::new(tag::EVENT, self.ws).u32(sid).build()),
        };
        let doomed = self.kv.scan(&start, &end, MAX_SCAN_LIMIT, false)?;
        for (key, stored) in &doomed {
            let event = decode_event(stored)?;
            self.delete_tracked(key, stored.len())?;
            self.delete_tracked(&event_id_key(self.ws, sid, &event.event_id), 8)?;
        }
        if let Some((key, _)) = doomed.last() {
            let last = u64::from_be_bytes(key[key.len() - 8..].try_into().map_err(|_| Error::corrupt("event key"))?);
            self.note(Change::EventsTrimmed { stream: stream.to_string(), through: last })?;
        }
        Ok(doomed.len())
    }
}
