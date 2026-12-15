//! Turning stored values into JSON the page can show with their types.
//!
//! Every value becomes an object `{"t": <type>, ...}` so the page never has to
//! guess: an integer is not confused with a float, a string that looks like JSON
//! stays a string, and bytes are shown as hex. Integers travel as decimal strings
//! because JavaScript numbers lose precision above 2^53.
//!
//! Long strings, byte strings, lists and maps are cut to a budget; the cut pieces
//! carry `"cut": true` and their full length, and the page offers to load the
//! record again with a larger budget.

use driply_core::Value;
use serde_json::{json, Value as Json};

/// How much of a value to send.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    /// Characters of a string (bytes of a byte string are shown as twice as many hex digits).
    pub chars: usize,
    /// Items of a list or entries of a map.
    pub items: usize,
}

impl Budget {
    /// Lists and tables: short previews.
    pub const PREVIEW: Budget = Budget { chars: 300, items: 50 };
    /// One record opened in the viewer.
    pub const RECORD: Budget = Budget { chars: 2_000, items: 500 };
    /// "Show everything" in the viewer. Still bounded; the response size cap applies too.
    pub const FULL: Budget = Budget { chars: 1_000_000, items: 20_000 };
}

pub fn typed(v: &Value, b: Budget) -> Json {
    match v {
        Value::Null => json!({ "t": "null" }),
        Value::Bool(x) => json!({ "t": "bool", "v": x }),
        Value::Int(i) => json!({ "t": "int", "v": i.to_string() }),
        Value::Float(f) => {
            if f.is_finite() {
                json!({ "t": "float", "v": f })
            } else {
                json!({ "t": "float", "v": f.to_string() })
            }
        }
        Value::Str(s) => {
            let len = s.chars().count();
            if len > b.chars {
                let cut: String = s.chars().take(b.chars).collect();
                json!({ "t": "str", "v": cut, "cut": true, "len": len })
            } else {
                json!({ "t": "str", "v": s })
            }
        }
        Value::Bytes(bytes) => {
            let shown = bytes.len().min(b.chars / 2);
            let hex: String = bytes[..shown].iter().map(|x| format!("{x:02x}")).collect();
            let mut o = json!({ "t": "bytes", "v": hex, "len": bytes.len() });
            if shown < bytes.len() {
                o["cut"] = json!(true);
            }
            o
        }
        Value::List(items) => {
            let shown: Vec<Json> = items.iter().take(b.items).map(|x| typed(x, b)).collect();
            let mut o = json!({ "t": "list", "v": shown, "len": items.len() });
            if items.len() > b.items {
                o["cut"] = json!(true);
            }
            o
        }
        Value::Map(m) => {
            // An array of [key, value] pairs keeps the stored order (sorted by key)
            // and cannot collide with the "t"/"v" tags.
            let shown: Vec<Json> = m.iter().take(b.items).map(|(k, x)| json!([k, typed(x, b)])).collect();
            let mut o = json!({ "t": "map", "v": shown, "len": m.len() });
            if m.len() > b.items {
                o["cut"] = json!(true);
            }
            o
        }
    }
}

/// Plain JSON for query parameters typed by the user: `{"min": 21}`.
pub fn from_plain_json(j: Json) -> driply_core::Result<Value> {
    Ok(match j {
        Json::Null => Value::Null,
        Json::Bool(b) => Value::Bool(b),
        Json::Number(n) => match n.as_i64() {
            Some(i) => Value::Int(i),
            None => Value::Float(n.as_f64().ok_or_else(|| driply_core::Error::invalid("number out of range"))?),
        },
        Json::String(s) => Value::Str(s),
        Json::Array(items) => Value::List(items.into_iter().map(from_plain_json).collect::<driply_core::Result<_>>()?),
        Json::Object(m) => {
            Value::Map(m.into_iter().map(|(k, v)| Ok((k, from_plain_json(v)?))).collect::<driply_core::Result<_>>()?)
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_travel_as_strings_and_long_strings_are_cut() {
        let v = Value::map([
            ("big", Value::Int(i64::MAX)),
            ("text", Value::Str("x".repeat(10))),
            ("blob", Value::Bytes(vec![0xab; 10])),
        ]);
        let j = typed(&v, Budget { chars: 4, items: 10 });
        let entries = j["v"].as_array().unwrap();
        assert_eq!(entries[0][0], "big");
        assert_eq!(entries[0][1]["v"], "9223372036854775807");
        assert_eq!(entries[1][1]["v"], "abab");
        assert_eq!(entries[1][1]["cut"], true);
        assert_eq!(entries[1][1]["len"], 10);
        assert_eq!(entries[2][1]["v"], "xxxx");
        assert_eq!(entries[2][1]["len"], 10);
    }

    #[test]
    fn non_finite_floats_do_not_break_json() {
        assert_eq!(typed(&Value::Float(f64::NAN), Budget::PREVIEW)["v"], "NaN");
        assert_eq!(typed(&Value::Float(1.5), Budget::PREVIEW)["v"], 1.5);
    }
}
