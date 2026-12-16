//! The DriplyQL `search` stage on a real search index (cargo feature `ql`).
#![cfg(feature = "ql")]

mod common;
use common::*;
use driply_core::Value;
use driply_ql::{explain_with, parse, run_with, ExecOptions, Params};
use driply_search::{Access, QlSearch, SearchIndex};

fn params(q: &str) -> Params {
    [("q".to_string(), Value::from(q))].into()
}

fn ids(out: &driply_ql::Output) -> Vec<String> {
    out.rows.iter().map(|r| r.id.clone()).collect()
}

#[test]
fn search_stage_finds_rechecks_and_respects_acls() {
    for (keyword, vector) in engines() {
        let label = format!("{keyword:?}/{vector:?}");
        let temp = Temp::new("ql");
        let db = temp.db();
        put(&db, &doc("pdpa", "พระราชบัญญัติคุ้มครองข้อมูลส่วนบุคคล กำหนดหน้าที่ของผู้ควบคุมข้อมูล", &["*"]));
        put(&db, &doc("labour", "พระราชบัญญัติคุ้มครองแรงงาน กำหนดวันหยุดพักผ่อนประจำปี", &["*"]));
        put(&db, &doc("secret", "บันทึกภายใน เรื่องข้อมูลส่วนบุคคลของพนักงาน", &["hr"]));
        put(&db, &doc("tax", "ภาษีมูลค่าเพิ่ม ยื่นแบบ ภ.พ.๓๐ ภายในวันที่ ๑๕", &["*"]));
        let index = SearchIndex::open(&db, config(keyword, vector, None)).unwrap();
        index.sync(&db).unwrap();
        let opts = ExecOptions::default();
        let everyone = QlSearch::new(&index, Access::principals(["guest"]));
        let hr = QlSearch::new(&index, Access::principals(["hr"]));
        let q = |source: &QlSearch, text: &str, p: &str| {
            run_with(&db.read().unwrap(), text, &params(p), &opts, Some(source)).unwrap()
        };

        // Thai words inside longer compounds, and Arabic digits against Thai ones.
        let out = q(&everyone, "from docs | search $q", "ข้อมูลส่วนบุคคล");
        assert_eq!(ids(&out), ["pdpa"], "{label}: the ACL hides `secret` from a guest");
        assert!(matches!(out.rows[0].fields["_score"], Value::Float(s) if s > 0.0));
        assert_eq!(out.index_lag.map(|l| l.events_behind), Some(0));
        let mut seen = ids(&q(&hr, "from docs | search $q | select id", "ข้อมูลส่วนบุคคล"));
        seen.sort();
        assert_eq!(seen, ["pdpa", "secret"], "{label}: hr reads its own and the public documents");
        assert_eq!(ids(&q(&everyone, "from docs | search $q", "ภ.พ.30")), ["tax"], "{label}");
        // Later stages compose with the matches.
        let out = q(&everyone, "from docs | search $q | count", "พระราชบัญญัติ");
        assert_eq!(out.count, Some(2), "{label}");
        let out = q(&everyone, "from docs | search $q | sort id desc | limit 1 | select id", "พระราชบัญญัติ");
        assert_eq!(ids(&out), ["pdpa"], "{label}");

        // Changes the index has not seen yet: a deleted document is not returned; a
        // changed one is not returned for words it no longer has; the lag says so.
        remove(&db, "labour");
        put(&db, &doc("pdpa", "ประกาศเรื่องอื่นทั้งหมด", &["*"]));
        let out = q(&everyone, "from docs | search $q", "พระราชบัญญัติ");
        assert!(ids(&out).is_empty(), "{label}: {:?}", ids(&out));
        assert_eq!(out.index_lag.map(|l| l.events_behind), Some(2), "{label}");
        index.sync(&db).unwrap();
        assert_eq!(ids(&q(&everyone, "from docs | search $q", "ประกาศ")), ["pdpa"], "{label}");

        // explain names the index and the re-check.
        let r = db.read().unwrap();
        let text =
            explain_with(&r, &parse("from docs | search $q | limit 3").unwrap(), &params("x"), &opts, Some(&everyone))
                .unwrap();
        assert!(text.contains("access: search index \"default\""), "{label}: {text}");
        assert!(text.contains("the best 3 matches"), "{label}: {text}");
    }
}

#[test]
fn search_stage_can_combine_keyword_and_vector_matches() {
    let temp = Temp::new("ql-hybrid");
    let db = temp.db();
    for i in 0..20 {
        put(&db, &doc(&format!("d{i:02}"), &unique_text(&format!("d{i}"), 1), &["*"]));
    }
    let (keyword, vector) = engines()[0];
    let index = SearchIndex::open(&db, config(keyword, vector, None)).unwrap();
    index.sync(&db).unwrap();
    let e = embedder();
    let source = QlSearch::new(&index, Access::all()).with_embedder(&e);
    let word = unique_text("d7", 1).split_whitespace().next().unwrap().to_string();
    let out = run_with(
        &db.read().unwrap(),
        "from docs | search $q | limit 3",
        &params(&word),
        &ExecOptions::default(),
        Some(&source),
    )
    .unwrap();
    assert_eq!(out.rows.first().map(|r| r.id.as_str()), Some("d07"));
    let r = db.read().unwrap();
    let text = explain_with(
        &r,
        &parse("from docs | search $q").unwrap(),
        &params("x"),
        &ExecOptions::default(),
        Some(&source),
    )
    .unwrap();
    assert!(text.contains("fused by rank"), "{text}");
    // An embedder for another model is refused, not silently mixed.
    let other = driply_search::HashEmbedder::new(8);
    let wrong = QlSearch::new(&index, Access::all()).with_embedder(&other);
    assert!(run_with(&r, "from docs | search $q", &params("x"), &ExecOptions::default(), Some(&wrong)).is_err());
}
