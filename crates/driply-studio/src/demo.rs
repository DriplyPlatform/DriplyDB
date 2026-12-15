//! `driply-studio --demo`: a throwaway database with a little of everything, so the
//! page can be tried without real data. It is written with the normal engine,
//! closed, and then opened read-only like any other file.
//!
//! Some records deliberately hold HTML and script text. Studio must show them as
//! plain text; the demo makes that easy to check by eye.

use driply_core::{Db, Options, Result, Value};
use driply_memory::{Kind, MemoryRecord};
use std::path::Path;

/// Fixed clock so the demo looks the same every time (2026-12-01 09:00 UTC).
pub const DEMO_NOW_MS: u64 = 1_796_115_600_000;

/// Text that would run script if a page inserted it as HTML.
pub const HOSTILE: &[&str] = &[
    "<script>document.title='pwned'</script>",
    "<img src=x onerror=\"document.title='pwned'\">",
    "</td></tr></table><b>bold?</b>",
    "javascript:alert(1)",
];

fn s(x: &str) -> Value {
    Value::Str(x.to_string())
}

/// Create the demo database at `path` (which must not exist yet).
pub fn create(path: &Path) -> Result<()> {
    let db = Db::open(path, Options::default())?;
    let now = DEMO_NOW_MS;
    db.update(|t| {
        let people = [
            ("ada", "Ada Lovelace", 36, 4.9, true, "London"),
            ("alan", "Alan Turing", 41, 4.7, true, "Wilmslow"),
            ("grace", "Grace Hopper", 85, 4.8, false, "Arlington"),
            ("edsger", "Edsger Dijkstra", 72, 4.6, false, "Nuenen"),
            ("barbara", "Barbara Liskov", 86, 4.8, true, "Cambridge"),
            ("ken", "Ken Thompson", 83, 4.5, true, "Menlo Park"),
            ("margaret", "Margaret Hamilton", 90, 4.9, true, "Boston"),
            ("tim", "Tim Berners-Lee", 71, 4.4, true, "Oxford"),
        ];
        for (id, name, age, rating, active, city) in people {
            t.put(
                "people",
                id,
                &Value::map([
                    ("name", s(name)),
                    ("age", Value::Int(age)),
                    ("rating", Value::Float(rating)),
                    ("active", Value::Bool(active)),
                    ("address", Value::map([("city", s(city)), ("country", Value::Null)])),
                    ("tags", Value::List(vec![s("pioneer"), s("computing")])),
                ]),
            )?;
        }
        // Enough tickets to need more than one page.
        for i in 1..=120i64 {
            let status = ["open", "waiting", "closed"][(i % 3) as usize];
            let mut fields = vec![
                ("title", s(&format!("Ticket number {i}"))),
                ("status", s(status)),
                ("priority", Value::Int(i % 5)),
                ("opened_ms", Value::Int(now as i64 - i * 3_600_000)),
            ];
            if i == 7 {
                fields.push(("description", s(&"A very long description that goes on. ".repeat(200))));
            }
            t.put("tickets", &format!("T-{i:04}"), &Value::map(fields))?;
        }
        t.put(
            "blobs",
            "thumbnail",
            &Value::map([
                ("mime", s("image/png")),
                ("bytes", Value::Bytes((0..=255u8).cycle().take(2_000).collect())),
                ("big_int", Value::Int(i64::MAX)),
                ("not_a_number", Value::Float(f64::NAN)),
            ]),
        )?;
        for (i, text) in HOSTILE.iter().enumerate() {
            t.put(
                "notes",
                &format!("hostile-{i}"),
                &Value::map([("body", s(text)), ("<b>field</b>", s("field names are text too"))]),
            )?;
        }
        t.put("notes", "<img src=x onerror=alert(1)>", &s("even record IDs are shown as text"))?;

        let memories = [
            (
                "m-1",
                "agent:support",
                Kind::Semantic,
                "The customer prefers email over phone calls.",
                vec!["ticket:T-0007"],
                0.9,
                "verified",
            ),
            (
                "m-2",
                "agent:support",
                Kind::Episodic,
                "Refund for order 1042 was approved on Monday.",
                vec!["orders:1042", "event:orders/12"],
                0.8,
                "unverified",
            ),
            (
                "m-3",
                "agent:support",
                Kind::Procedural,
                "To reset a password, send the reset link, never the password.",
                vec!["doc:runbook#reset"],
                1.0,
                "verified",
            ),
            (
                "m-4",
                "agent:research",
                Kind::Semantic,
                "redb is a pure Rust copy-on-write B-tree storage engine.",
                vec!["https://example.org/redb"],
                0.7,
                "unverified",
            ),
            (
                "m-5",
                "agent:research",
                Kind::Working,
                "Next: compare scan speed of redb and SQLite.",
                vec![],
                0.5,
                "unverified",
            ),
            ("m-6", "agent:support", Kind::Shared, HOSTILE[1], vec!["test:xss"], 0.1, "disputed"),
        ];
        for (id, scope, kind, content, refs, confidence, status) in memories {
            let mut m = MemoryRecord::new(id, "demo-agent", scope, kind, content, now - 86_400_000);
            m.source_refs = refs.into_iter().map(str::to_string).collect();
            m.confidence = confidence;
            m.verification_status = status.to_string();
            driply_memory::remember(t, &m)?;
        }

        for i in 1..=25i64 {
            t.append(
                "orders",
                &format!("order-{i}"),
                &Value::map([("order", Value::Int(1000 + i)), ("amount", Value::Float(i as f64 * 9.5))]),
            )?;
        }
        t.ack("orders", "billing", 20)?;
        t.ack("orders", "shipping", 12)?;
        for i in 1..=5 {
            t.append("audit", &format!("a-{i}"), &s(&format!("login from host {i}")))?;
        }
        t.ack("audit", "siem", 5)?;

        t.checkpoint("planner", 0, &Value::map([("step", Value::Int(1))]))?;
        t.checkpoint("planner", 1, &Value::map([("step", Value::Int(2))]))?;
        t.checkpoint("planner", 2, &Value::map([("step", Value::Int(3)), ("plan", s("refund then notify"))]))?;
        t.checkpoint("support-bot", 0, &Value::map([("open_conversations", Value::Int(4))]))?;

        t.task_create("send-invoice-1042", &Value::map([("order", Value::Int(1042))]))?;
        t.task_create("email-customer-7", &Value::map([("customer", Value::Int(7))]))?;
        t.task_lease("email-customer-7", "worker-a", 10 * 365 * 86_400_000, now, &s("send follow-up email"))?;
        t.task_create("refund-1042", &Value::map([("order", Value::Int(1042))]))?;
        let leased = t.task_lease("refund-1042", "worker-b", 60_000, now, &s("call payment provider"))?;
        t.task_finish("refund-1042", leased.fencing_token, driply_core::TaskStatus::Completed, &s("refunded"))?;
        t.task_create("charge-card-88", &Value::Null)?;
        let leased = t.task_lease("charge-card-88", "worker-a", 60_000, now, &s("charge 40.00"))?;
        t.task_finish("charge-card-88", leased.fencing_token, driply_core::TaskStatus::Uncertain, &s("timeout"))?;
        t.task_create("reindex", &Value::Null)?;
        t.task_lease("reindex", "worker-c", 1_000, now, &s("rebuild search index"))?; // expired long ago
        Ok(())
    })?;
    Ok(())
}
