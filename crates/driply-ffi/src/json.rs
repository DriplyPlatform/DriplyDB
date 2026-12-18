//! JSON in and out: how engine values and results are written for the caller.
//!
//! JSON has no byte strings and no NaN or infinity, so two wrapper objects are used:
//! `{"$bytes": "<hex>"}` for bytes and `{"$float": "nan" | "inf" | "-inf"}` for the
//! floats JSON cannot write. An object with exactly one of those keys is always read
//! as that wrapper; anything else in it is an error rather than a silently stored map.

use driply_core::{Checkpoint, Event, Info, Record, Task};
use driply_memory::{Hit, Kind, MemoryRecord, Recall};
use driply_ql::Output;
use driply_types::{Error, Result, Value};
use serde_json::{json, Map, Number, Value as Json};

pub(crate) fn to_json(v: &Value) -> Json {
    match v {
        Value::Null => Json::Null,
        Value::Bool(b) => Json::Bool(*b),
        Value::Int(i) => json!(i),
        Value::Float(f) => match Number::from_f64(*f) {
            Some(n) => Json::Number(n),
            None => {
                let name = if f.is_nan() {
                    "nan"
                } else if *f > 0.0 {
                    "inf"
                } else {
                    "-inf"
                };
                json!({ "$float": name })
            }
        },
        Value::Str(s) => Json::String(s.clone()),
        Value::Bytes(b) => {
            let mut hex = String::with_capacity(b.len() * 2);
            for byte in b {
                hex.push_str(&format!("{byte:02x}"));
            }
            json!({ "$bytes": hex })
        }
        Value::List(items) => Json::Array(items.iter().map(to_json).collect()),
        Value::Map(m) => Json::Object(m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect()),
    }
}

fn hex_digit(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn from_hex(text: &str) -> Result<Vec<u8>> {
    let bad = || Error::invalid("\"$bytes\" must hold an even number of hexadecimal digits");
    let raw = text.as_bytes();
    if !raw.len().is_multiple_of(2) {
        return Err(bad());
    }
    raw.chunks(2)
        .map(|pair| Ok(hex_digit(pair[0]).ok_or_else(bad)? << 4 | hex_digit(pair[1]).ok_or_else(bad)?))
        .collect()
}

pub(crate) fn from_json(j: Json) -> Result<Value> {
    Ok(match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if n.is_u64() {
                // Larger than a signed 64-bit integer. Storing it as a float would
                // silently change the number, so it is refused.
                return Err(Error::invalid(format!("integer {n} does not fit in 64 bits (signed)")));
            } else {
                Value::Float(n.as_f64().ok_or_else(|| Error::invalid("number out of range"))?)
            }
        }
        Json::String(s) => Value::Str(s),
        Json::Array(items) => Value::List(items.into_iter().map(from_json).collect::<Result<_>>()?),
        Json::Object(mut m) => {
            if m.len() == 1 {
                if let Some(inner) = m.remove("$bytes") {
                    return match inner {
                        Json::String(hex) => Ok(Value::Bytes(from_hex(&hex)?)),
                        _ => Err(Error::invalid("\"$bytes\" must hold a string of hexadecimal digits")),
                    };
                }
                if let Some(inner) = m.remove("$float") {
                    return match inner.as_str() {
                        Some("nan") => Ok(Value::Float(f64::NAN)),
                        Some("inf") => Ok(Value::Float(f64::INFINITY)),
                        Some("-inf") => Ok(Value::Float(f64::NEG_INFINITY)),
                        _ => Err(Error::invalid("\"$float\" must be \"nan\", \"inf\" or \"-inf\"")),
                    };
                }
            }
            Value::Map(m.into_iter().map(|(k, v)| Ok((k, from_json(v)?))).collect::<Result<_>>()?)
        }
    })
}

fn parse(what: &str, text: &str) -> Result<Json> {
    serde_json::from_str(text).map_err(|e| Error::invalid(format!("{what} is not valid JSON: {e}")))
}

/// Parse the JSON text of one value.
pub(crate) fn parse_value(what: &str, text: &str) -> Result<Value> {
    from_json(parse(what, text)?)
}

pub(crate) fn to_bytes(j: &Json) -> Vec<u8> {
    // Writing a `serde_json::Value` into memory cannot fail: its keys are strings
    // and its numbers are finite.
    serde_json::to_vec(j).unwrap_or_default()
}

/// A JSON object read strictly: every key must be taken, so a misspelt option is
/// an error instead of a setting that silently does nothing.
pub(crate) struct Fields {
    what: &'static str,
    map: Map<String, Json>,
}

impl Fields {
    /// `None` (the argument was left out) is an empty object.
    /// An object already parsed, for example one element of a list.
    pub fn from_map(what: &'static str, map: Map<String, Json>) -> Fields {
        Fields { what, map }
    }

    pub fn parse(what: &'static str, text: Option<&str>) -> Result<Fields> {
        let map = match text {
            None => Map::new(),
            Some(text) => match parse(what, text)? {
                Json::Object(map) => map,
                _ => return Err(Error::invalid(format!("{what} must be a JSON object"))),
            },
        };
        Ok(Fields { what, map })
    }

    fn wrong(&self, key: &str, expected: &str) -> Error {
        Error::invalid(format!("{}: \"{key}\" must be {expected}", self.what))
    }

    /// Remove and return a key; JSON `null` counts as absent.
    pub fn take(&mut self, key: &str) -> Option<Json> {
        self.map.remove(key).filter(|j| !j.is_null())
    }

    pub fn bool(&mut self, key: &str) -> Result<Option<bool>> {
        self.take(key).map(|j| j.as_bool().ok_or_else(|| self.wrong(key, "true or false"))).transpose()
    }

    pub fn u64(&mut self, key: &str) -> Result<Option<u64>> {
        self.take(key).map(|j| j.as_u64().ok_or_else(|| self.wrong(key, "a non-negative integer"))).transpose()
    }

    pub fn usize(&mut self, key: &str) -> Result<Option<usize>> {
        self.u64(key)?.map(|n| usize::try_from(n).map_err(|_| self.wrong(key, "a smaller number"))).transpose()
    }

    pub fn u32(&mut self, key: &str) -> Result<Option<u32>> {
        self.u64(key)?.map(|n| u32::try_from(n).map_err(|_| self.wrong(key, "a smaller number"))).transpose()
    }

    pub fn f64(&mut self, key: &str) -> Result<Option<f64>> {
        self.take(key).map(|j| j.as_f64().ok_or_else(|| self.wrong(key, "a number"))).transpose()
    }

    pub fn string(&mut self, key: &str) -> Result<Option<String>> {
        self.take(key)
            .map(|j| match j {
                Json::String(s) => Ok(s),
                _ => Err(self.wrong(key, "a string")),
            })
            .transpose()
    }

    pub fn required_string(&mut self, key: &str) -> Result<String> {
        self.string(key)?.ok_or_else(|| Error::invalid(format!("{}: \"{key}\" is required", self.what)))
    }

    pub fn strings(&mut self, key: &str) -> Result<Option<Vec<String>>> {
        let Some(j) = self.take(key) else { return Ok(None) };
        let Json::Array(items) = j else { return Err(self.wrong(key, "a list of strings")) };
        items
            .into_iter()
            .map(|item| match item {
                Json::String(s) => Ok(s),
                _ => Err(self.wrong(key, "a list of strings")),
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }

    pub fn object(&mut self, key: &str, what: &'static str) -> Result<Option<Fields>> {
        match self.take(key) {
            None => Ok(None),
            Some(Json::Object(map)) => Ok(Some(Fields { what, map })),
            Some(_) => Err(self.wrong(key, "an object")),
        }
    }

    /// Every remaining key as an engine value (query parameters).
    pub fn into_values(self) -> Result<std::collections::BTreeMap<String, Value>> {
        self.map.into_iter().map(|(k, v)| Ok((k, from_json(v)?))).collect()
    }

    /// Every remaining key with a string value (a name-to-name map such as column types).
    pub fn into_strings(self) -> Result<Vec<(String, String)>> {
        let what = self.what;
        self.map
            .into_iter()
            .map(|(k, v)| match v {
                Json::String(s) => Ok((k, s)),
                _ => Err(Error::invalid(format!("{what}: \"{k}\" must be a string"))),
            })
            .collect()
    }

    pub fn finish(self) -> Result<()> {
        match self.map.keys().next() {
            None => Ok(()),
            Some(key) => Err(Error::invalid(format!("{}: unknown key \"{key}\"", self.what))),
        }
    }
}

pub(crate) fn record(r: &Record) -> Json {
    json!({ "id": r.id, "version": r.version, "value": to_json(&r.value) })
}

pub(crate) fn checkpoint(c: &Checkpoint) -> Json {
    json!({ "agent": c.agent, "version": c.version, "payload": to_json(&c.payload) })
}

pub(crate) fn task(t: &Task) -> Json {
    json!({
        "id": t.id,
        "version": t.version,
        "status": t.status.as_str(),
        "fencing_token": t.fencing_token,
        "owner": t.owner,
        "lease_expires_ms": t.lease_expires_ms,
        "payload": to_json(&t.payload),
        "intent": to_json(&t.intent),
        "outcome": to_json(&t.outcome),
    })
}

pub(crate) fn event(e: &Event) -> Json {
    json!({ "seq": e.seq, "event_id": e.event_id, "payload": to_json(&e.payload) })
}

pub(crate) fn info(i: &Info) -> Json {
    json!({
        "format_version": i.format_version,
        "backend": i.backend,
        "workspace": i.workspace,
        "catalog_version": i.catalog_version,
        "logical_bytes": i.logical_bytes,
        "disk_bytes": i.disk_bytes,
        "encrypted": i.encrypted,
        "collections": i.collections,
        "streams": i.streams,
    })
}

pub(crate) fn query_output(out: &Output) -> Json {
    let rows: Vec<Json> = out
        .rows
        .iter()
        .map(|row| {
            let fields: Map<String, Json> = row.fields.iter().map(|(k, v)| (k.clone(), to_json(v))).collect();
            json!({ "id": row.id, "version": row.version, "fields": fields })
        })
        .collect();
    json!({ "rows": rows, "count": out.count, "scanned": out.scanned })
}

pub(crate) fn memory(m: &MemoryRecord) -> Json {
    json!({
        "memory_id": m.memory_id,
        "owner_id": m.owner_id,
        "scope": m.scope,
        "kind": m.kind.as_str(),
        "content": m.content,
        "content_ref": m.content_ref,
        "created_at": m.created_at,
        "observed_at": m.observed_at,
        "expires_at": m.expires_at,
        "source_refs": m.source_refs,
        "confidence": m.confidence,
        "verification_status": m.verification_status,
        "embedding_model_id": m.embedding_model_id,
        "version": m.version,
    })
}

/// A recall answer. `ranks` (one per hit: where it came from) and `index_lag` are
/// filled by fused recall (ABI minor version 2) and empty / null otherwise.
pub(crate) fn recall(r: &Recall) -> Json {
    let hits: Vec<Json> =
        r.hits.iter().map(|Hit { record, score }| json!({ "score": score, "record": memory(record) })).collect();
    let ranks: Vec<Json> =
        r.ranks.iter().map(|k| json!({ "keyword": k.keyword, "vector": k.vector, "recent": k.recent })).collect();
    json!({
        "hits": hits, "scanned": r.scanned, "scan_truncated": r.scan_truncated, "ranks": ranks,
        "index_lag": r.index_lag.as_ref().map(crate::search::lag_json),
    })
}

/// Read a memory record from JSON. Times left out default to `now_ms`; `version`
/// is accepted and ignored so a record that was read can be written back as is.
pub(crate) fn parse_memory(text: &str, now_ms: u64) -> Result<MemoryRecord> {
    let mut f = Fields::parse("memory record", Some(text))?;
    let mut m = MemoryRecord::new(
        &f.required_string("memory_id")?,
        &f.required_string("owner_id")?,
        &f.required_string("scope")?,
        Kind::parse(&f.required_string("kind")?)?,
        &f.required_string("content")?,
        now_ms,
    );
    m.content_ref = f.string("content_ref")?;
    if let Some(t) = f.u64("created_at")? {
        m.created_at = t;
    }
    if let Some(t) = f.u64("observed_at")? {
        m.observed_at = t;
    }
    m.expires_at = f.u64("expires_at")?;
    if let Some(refs) = f.strings("source_refs")? {
        m.source_refs = refs;
    }
    if let Some(c) = f.f64("confidence")? {
        m.confidence = c;
    }
    if let Some(s) = f.string("verification_status")? {
        m.verification_status = s;
    }
    m.embedding_model_id = f.string("embedding_model_id")?;
    let _ = f.take("version");
    f.finish()?;
    Ok(m)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn round_trip(v: Value) -> Value {
        let text = String::from_utf8(to_bytes(&to_json(&v))).unwrap();
        parse_value("value", &text).unwrap()
    }

    #[test]
    fn every_value_type_survives_json() {
        let v = Value::map([
            ("null", Value::Null),
            ("bool", Value::Bool(true)),
            ("int", Value::Int(i64::MIN)),
            ("max", Value::Int(i64::MAX)),
            ("float", Value::Float(1.5)),
            ("whole_float", Value::Float(2.0)),
            ("str", Value::Str("héllo \u{1F600} \"quoted\"".into())),
            ("bytes", Value::Bytes(vec![0, 1, 254, 255])),
            ("empty_bytes", Value::Bytes(vec![])),
            ("list", Value::List(vec![Value::Int(1), Value::List(vec![])])),
            ("inf", Value::Float(f64::INFINITY)),
            ("ninf", Value::Float(f64::NEG_INFINITY)),
        ]);
        assert_eq!(round_trip(v.clone()), v);
        // NaN is not equal to itself, so check it by hand.
        assert!(matches!(round_trip(Value::Float(f64::NAN)), Value::Float(f) if f.is_nan()));
    }

    #[test]
    fn a_whole_float_stays_a_float_and_an_integer_stays_an_integer() {
        assert_eq!(parse_value("v", "2.0").unwrap(), Value::Float(2.0));
        assert_eq!(parse_value("v", "2").unwrap(), Value::Int(2));
    }

    #[test]
    fn numbers_that_would_change_are_refused() {
        assert_eq!(parse_value("v", "18446744073709551615").unwrap_err().code(), "invalid_input");
        assert_eq!(parse_value("v", "1e999").unwrap_err().code(), "invalid_input");
        // Past 64 bits the JSON reader itself only has a float left, as in JavaScript.
        // SDKs should check the range before sending (the Python one does).
        assert_eq!(parse_value("v", "18446744073709551616").unwrap(), Value::Float(18446744073709551616.0));
    }

    #[test]
    fn a_malformed_wrapper_is_an_error_not_a_map() {
        for text in [r#"{"$bytes": 5}"#, r#"{"$bytes": "abc"}"#, r#"{"$bytes": "zz"}"#, r#"{"$float": "big"}"#] {
            assert_eq!(parse_value("v", text).unwrap_err().code(), "invalid_input", "{text}");
        }
        // With a second key it is an ordinary map.
        assert!(matches!(parse_value("v", r#"{"$bytes": "00", "x": 1}"#).unwrap(), Value::Map(_)));
    }

    #[test]
    fn strict_objects_reject_unknown_keys_and_wrong_types() {
        let mut f = Fields::parse("options", Some(r#"{"create": true, "craete": false}"#)).unwrap();
        assert_eq!(f.bool("create").unwrap(), Some(true));
        assert!(f.finish().unwrap_err().message().contains("craete"));
        let mut f = Fields::parse("options", Some(r#"{"create": "yes"}"#)).unwrap();
        assert!(f.bool("create").is_err());
        assert!(Fields::parse("options", Some("[1]")).is_err());
        assert!(Fields::parse("options", Some("{")).is_err());
        assert!(Fields::parse("options", None).unwrap().finish().is_ok());
    }

    #[test]
    fn a_memory_record_reads_back_what_was_written() {
        let m = parse_memory(
            r#"{"memory_id":"m1","owner_id":"o","scope":"s","kind":"semantic","content":"c","confidence":0.9,
                "source_refs":["a"],"expires_at":50}"#,
            7,
        )
        .unwrap();
        assert_eq!((m.created_at, m.observed_at, m.expires_at, m.confidence), (7, 7, Some(50), 0.9));
        let again = parse_memory(&String::from_utf8(to_bytes(&memory(&m))).unwrap(), 99).unwrap();
        assert_eq!(again, m);
        assert!(parse_memory(r#"{"memory_id":"m1"}"#, 0).is_err());
        assert!(parse_memory(r#"{"memory_id":"m","owner_id":"o","scope":"s","kind":"nope","content":"c"}"#, 0).is_err());
    }
}
