//! End-to-end tests of Driply Studio over real HTTP on 127.0.0.1.
//!
//! Each test creates its own database file, starts a server on a free port and
//! talks to it with a minimal HTTP/1.1 client written here (no extra dependency).

use driply_core::{Db, Encryption, Error, Options, Value};
use driply_studio::{api, demo, open_read_only, start, Limits, OpenOptions, Running};
use serde_json::Value as Json;
use std::io::{Read, Write};
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}
fn temp(name: &str) -> Temp {
    let p = std::env::temp_dir().join(format!("driply-studio-test-{}-{name}.drip", std::process::id()));
    let _ = std::fs::remove_file(&p);
    Temp(p)
}

fn demo_db(name: &str) -> Temp {
    let t = temp(name);
    demo::create(&t.0).unwrap();
    t
}

fn serve(path: &Path, limits: Limits) -> Running {
    let db = open_read_only(path, &OpenOptions::default()).unwrap();
    start(db, "test.drip".into(), 0, limits).unwrap()
}

struct Resp {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Resp {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v.as_str())
    }
    fn json(&self) -> Json {
        serde_json::from_slice(&self.body)
            .unwrap_or_else(|e| panic!("not JSON ({e}): {}", String::from_utf8_lossy(&self.body)))
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

/// Send one request. `headers` replace the defaults of the same name.
fn request(addr: SocketAddr, method: &str, target: &str, headers: &[(&str, &str)]) -> Resp {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let host = format!("127.0.0.1:{}", addr.port());
    let mut all: Vec<(&str, &str)> = vec![("Host", &host), ("Connection", "close")];
    for (k, v) in headers {
        all.retain(|(n, _)| !n.eq_ignore_ascii_case(k));
        all.push((k, v));
    }
    let mut req = format!("{method} {target} HTTP/1.1\r\n");
    for (k, v) in &all {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    s.write_all(req.as_bytes()).unwrap();
    let mut raw = Vec::new();
    s.read_to_end(&mut raw).unwrap();
    let split = raw.windows(4).position(|w| w == b"\r\n\r\n").expect("no end of headers");
    let head = String::from_utf8_lossy(&raw[..split]).into_owned();
    let mut lines = head.split("\r\n");
    let status = lines.next().unwrap().split(' ').nth(1).unwrap().parse().unwrap();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(k, v)| (k.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let mut body = raw[split + 4..].to_vec();
    if headers.iter().any(|(k, v)| k == "transfer-encoding" && v.contains("chunked")) {
        body = dechunk(&body);
    }
    Resp { status, headers, body }
}

fn dechunk(mut b: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let eol = b.windows(2).position(|w| w == b"\r\n").unwrap();
        let n = usize::from_str_radix(std::str::from_utf8(&b[..eol]).unwrap().trim(), 16).unwrap();
        if n == 0 {
            return out;
        }
        out.extend_from_slice(&b[eol + 2..eol + 2 + n]);
        b = &b[eol + 2 + n + 2..];
    }
}

fn get(r: &Running, target: &str) -> Resp {
    let auth = format!("Bearer {}", r.token);
    request(r.addr, "GET", target, &[("Authorization", &auth)])
}

fn ok(r: &Running, target: &str) -> Json {
    let resp = get(r, target);
    assert_eq!(resp.status, 200, "{target}: {}", resp.text());
    resp.json()
}

/// Percent-encode a query-string value.
fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => (b as char).to_string(),
            _ => format!("%{b:02X}"),
        })
        .collect()
}

/// A request to every endpoint, as the page would make them.
fn browsing_session(r: &Running) -> Vec<Json> {
    let targets = [
        "/api/info".to_string(),
        "/api/overview".into(),
        "/api/records?collection=people&limit=3".into(),
        "/api/records?collection=tickets&after=T-0050&limit=50".into(),
        "/api/record?collection=tickets&id=T-0007".into(),
        "/api/record?collection=tickets&id=T-0007&full=1".into(),
        format!(
            "/api/query?q={}&params={}",
            enc("from people | filter age > $min | sort age desc"),
            enc("{\"min\":40}")
        ),
        format!("/api/explain?q={}", enc("from tickets | filter status == \"open\" | limit 5")),
        "/api/memory?limit=10".into(),
        format!("/api/recall?scope={}&q=refund", enc("agent:support")),
        "/api/streams".into(),
        "/api/events?stream=orders&after=10&limit=5".into(),
        "/api/checkpoints".into(),
        "/api/tasks".into(),
    ];
    let out: Vec<Json> = targets.iter().map(|t| ok(r, t)).collect();
    // Every endpoint in the list is exercised.
    for e in api::ENDPOINTS {
        assert!(targets.iter().any(|t| t.starts_with(&format!("/api/{e}?")) || t == &format!("/api/{e}")), "{e}");
    }
    out
}

#[test]
fn every_endpoint_answers_with_the_demo_data() {
    let db = demo_db("endpoints");
    let r = serve(&db.0, Limits::default());

    let info = ok(&r, "/api/info");
    assert_eq!(info["backend"], "redb");
    assert_eq!(info["format_version"], 1);
    assert_eq!(info["encrypted"], false);
    assert_eq!(info["read_only"], true);
    assert_eq!(info["file"], "test.drip");
    assert!(info["disk_bytes"].as_u64().unwrap() > 0);

    let ov = ok(&r, "/api/overview");
    let ws = &ov["workspaces"][0];
    assert_eq!(ws["id"], 1);
    let count = |name: &str| {
        ws["collections"].as_array().unwrap().iter().find(|c| c["name"] == name).unwrap()["records"].as_u64().unwrap()
    };
    assert_eq!(count("people"), 8);
    assert_eq!(count("tickets"), 120);
    assert_eq!(count("_memory"), 6);
    assert_eq!(ws["checkpoints"]["count"], 2);
    assert_eq!(ws["tasks"]["count"], 5);
    assert_eq!(ws["memories"]["count"], 6);
    assert_eq!(ws["streams"].as_array().unwrap().len(), 2);

    // Paging through all 120 tickets, 50 at a time, finds each exactly once.
    let mut ids = Vec::new();
    let mut after = String::new();
    loop {
        let page = ok(&r, &format!("/api/records?collection=tickets&limit=50&after={}", enc(&after)));
        for row in page["rows"].as_array().unwrap() {
            ids.push(row["id"].as_str().unwrap().to_string());
        }
        match page["next"].as_str() {
            Some(n) => after = n.to_string(),
            None => break,
        }
    }
    assert_eq!(ids.len(), 120);
    assert_eq!(ids.first().unwrap(), "T-0001");
    assert_eq!(ids.last().unwrap(), "T-0120");

    // Typed values: integers as strings, floats as numbers, nested maps.
    let people = ok(&r, "/api/records?collection=people&limit=1");
    let ada = &people["rows"][0];
    assert_eq!(ada["id"], "ada");
    let fields = ada["value"]["v"].as_array().unwrap();
    let field = |n: &str| fields.iter().find(|f| f[0] == n).unwrap()[1].clone();
    assert_eq!(field("age"), serde_json::json!({ "t": "int", "v": "36" }));
    assert_eq!(field("rating")["t"], "float");
    assert_eq!(field("active"), serde_json::json!({ "t": "bool", "v": true }));
    assert_eq!(field("address")["t"], "map");

    // Big integers keep every digit; bytes are hex with their length.
    let blob = ok(&r, "/api/record?collection=blobs&id=thumbnail");
    let bf = blob["value"]["v"].as_array().unwrap();
    let get_f = |n: &str| bf.iter().find(|f| f[0] == n).unwrap()[1].clone();
    assert_eq!(get_f("big_int")["v"], "9223372036854775807");
    assert_eq!(get_f("bytes")["len"], 2000);
    assert_eq!(get_f("not_a_number")["v"], "NaN");

    // Long values are cut in the viewer and complete with full=1.
    let short = ok(&r, "/api/record?collection=tickets&id=T-0007");
    let desc = short["value"]["v"].as_array().unwrap().iter().find(|f| f[0] == "description").unwrap()[1].clone();
    assert_eq!(desc["cut"], true);
    assert_eq!(desc["len"], 7600);
    let full = ok(&r, "/api/record?collection=tickets&id=T-0007&full=1");
    let desc = full["value"]["v"].as_array().unwrap().iter().find(|f| f[0] == "description").unwrap()[1].clone();
    assert!(desc.get("cut").is_none());
    assert_eq!(desc["v"].as_str().unwrap().len(), 7600);
    assert_eq!(ok(&r, "/api/record?collection=tickets&id=nope")["found"], false);

    // Query, count and explain.
    let q = ok(
        &r,
        &format!(
            "/api/query?q={}&params={}",
            enc("from people | filter age > $min | sort age desc"),
            enc("{\"min\":80}")
        ),
    );
    let names: Vec<&str> = q["rows"].as_array().unwrap().iter().map(|x| x["id"].as_str().unwrap()).collect();
    assert_eq!(names, ["margaret", "barbara", "grace", "ken"]);
    assert_eq!(q["scanned"], 8);
    assert!(q["columns"].as_array().unwrap().contains(&Json::from("name")));
    let c = ok(&r, &format!("/api/query?q={}", enc("from tickets | filter status == \"open\" | count")));
    assert_eq!(c["count"], 40);
    let plan = ok(&r, &format!("/api/explain?q={}", enc("from people | filter id == \"ada\"")));
    assert!(plan["plan"].as_str().unwrap().contains("point lookup"), "{plan}");

    // Memory with provenance, and recall.
    let mem = ok(&r, "/api/memory");
    let rows = mem["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 6);
    let m1 = rows.iter().find(|m| m["memory_id"] == "m-1").unwrap();
    assert_eq!(m1["source_refs"], serde_json::json!(["ticket:T-0007"]));
    assert_eq!(m1["verification_status"], "verified");
    assert_eq!(m1["kind"], "semantic");
    let rec = ok(&r, &format!("/api/recall?scope={}&q=refund", enc("agent:support")));
    assert_eq!(rec["hits"][0]["memory"]["memory_id"], "m-2");
    let other_scope = ok(&r, &format!("/api/recall?scope={}&q=refund", enc("agent:research")));
    assert_eq!(other_scope["hits"].as_array().unwrap().len(), 0, "recall never crosses scopes");

    // Streams with consumer positions, and events.
    let st = ok(&r, "/api/streams");
    let orders = st["streams"].as_array().unwrap().iter().find(|s| s["name"] == "orders").unwrap().clone();
    assert_eq!(orders["head"], 25);
    assert_eq!(orders["first"], 1);
    let billing = orders["consumers"].as_array().unwrap().iter().find(|c| c["name"] == "billing").unwrap().clone();
    assert_eq!((billing["offset"].as_u64(), billing["lag"].as_u64()), (Some(20), Some(5)));
    let ev = ok(&r, "/api/events?stream=orders&after=20&limit=3");
    let seqs: Vec<u64> = ev["events"].as_array().unwrap().iter().map(|e| e["seq"].as_u64().unwrap()).collect();
    assert_eq!(seqs, [21, 22, 23]);
    assert_eq!(ev["next"], 23);

    // Agent state: checkpoints and tasks with holder and fencing token.
    let cp = ok(&r, "/api/checkpoints");
    let planner = cp["rows"].as_array().unwrap().iter().find(|c| c["agent"] == "planner").unwrap().clone();
    assert_eq!(planner["version"], 3);
    let tasks = ok(&r, "/api/tasks");
    let t = |id: &str| tasks["rows"].as_array().unwrap().iter().find(|t| t["id"] == id).unwrap().clone();
    assert_eq!(t("email-customer-7")["status"], "leased");
    assert_eq!(t("email-customer-7")["holder"], "worker-a");
    assert_eq!(t("email-customer-7")["fencing_token"], 1);
    assert_eq!(t("email-customer-7")["lease_expired"], false);
    assert_eq!(t("reindex")["lease_expired"], true);
    assert_eq!(t("charge-card-88")["status"], "uncertain");
    assert_eq!(t("send-invoice-1042")["status"], "pending");
    // Fencing tokens grow with every lease in the workspace.
    assert!(t("reindex")["fencing_token"].as_u64() > t("charge-card-88")["fencing_token"].as_u64());

    browsing_session(&r);
}

#[test]
fn the_access_token_is_required_for_every_api_call() {
    let db = demo_db("token");
    let r = serve(&db.0, Limits::default());
    for e in api::ENDPOINTS {
        let target = format!("/api/{e}");
        let none = request(r.addr, "GET", &target, &[]);
        assert_eq!(none.status, 401, "{e} without a token");
        let wrong = request(r.addr, "GET", &target, &[("Authorization", &format!("Bearer {}", "0".repeat(64)))]);
        assert_eq!(wrong.status, 401, "{e} with a wrong token");
        let short = request(r.addr, "GET", &target, &[("Authorization", &format!("Bearer {}", &r.token[..63]))]);
        assert_eq!(short.status, 401, "{e} with a truncated token");
        let raw = request(r.addr, "GET", &target, &[("Authorization", &r.token)]);
        assert_eq!(raw.status, 401, "{e} with the token but no Bearer prefix");
        // A token in the URL is not accepted: links get logged and shared.
        let in_url = request(r.addr, "GET", &format!("{target}?token={}", r.token), &[]);
        assert_eq!(in_url.status, 401, "{e} with the token in the query string");
        for refused in [&none, &wrong, &in_url] {
            assert!(!refused.text().contains("people"), "a refused request must not leak data");
        }
    }
    assert_eq!(get(&r, "/api/info").status, 200);

    // The page itself carries no data and needs no token.
    let page = request(r.addr, "GET", "/", &[]);
    assert_eq!(page.status, 200);
    assert!(page.text().contains("Driply Studio"));
    assert!(!page.text().contains("Ada Lovelace"));

    // Every start makes a different token.
    let r2 = serve(&demo_db("token2").0, Limits::default());
    assert_ne!(r.token, r2.token);
    assert_eq!(r.token.len(), 64);
    let cross = request(r2.addr, "GET", "/api/info", &[("Authorization", &format!("Bearer {}", r.token))]);
    assert_eq!(cross.status, 401);
}

#[test]
fn the_server_listens_on_loopback_only() {
    let db = demo_db("loopback");
    let r = serve(&db.0, Limits::default());
    assert!(r.addr.ip().is_loopback(), "{}", r.addr);
    assert_eq!(r.addr.ip(), IpAddr::from(driply_studio::BIND_ADDR));
    assert!(r.url().starts_with(&format!("http://127.0.0.1:{}/#token=", r.addr.port())));

    // Find this machine's own non-loopback address, if it has one (a UDP "connect"
    // sends nothing; it only picks the outgoing interface).
    let lan = std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|s| s.connect("192.0.2.1:9").map(|_| s))
        .and_then(|s| s.local_addr())
        .map(|a| a.ip())
        .ok()
        .filter(|ip| !ip.is_loopback() && !ip.is_unspecified());
    match lan {
        Some(ip) => {
            let attempt = TcpStream::connect_timeout(&SocketAddr::new(ip, r.addr.port()), Duration::from_secs(2));
            assert!(attempt.is_err(), "Studio must not be reachable on {ip}");
        }
        None => eprintln!("no non-loopback address on this machine; only the bind address was checked"),
    }
}

#[test]
fn there_is_no_write_path() {
    let db = demo_db("nowrite");
    let r = serve(&db.0, Limits::default());
    let auth = format!("Bearer {}", r.token);
    for method in ["POST", "PUT", "DELETE", "PATCH", "OPTIONS", "TRACE", "CONNECT"] {
        for target in ["/api/record?collection=people&id=ada", "/api/query?q=x", "/", "/api/put"] {
            let resp = request(r.addr, method, target, &[("Authorization", &auth), ("Content-Length", "0")]);
            // CONNECT with a path target is malformed HTTP; the server refuses it either way.
            assert!(matches!(resp.status, 405 | 400), "{method} {target}: {}", resp.status);
            if resp.status == 405 {
                assert_eq!(resp.header("allow"), Some("GET, HEAD"));
            }
            assert!(resp.header("access-control-allow-origin").is_none());
        }
    }
    // Names that sound like writes do not exist.
    for e in ["put", "delete", "append", "ack", "trim", "checkpoint", "lease", "remember", "forget", "backup"] {
        assert_eq!(get(&r, &format!("/api/{e}")).status, 404, "{e}");
    }
    // A query language stage that does not exist is refused, not run.
    let bad = get(&r, &format!("/api/query?q={}", enc("from people | delete")));
    assert_eq!(bad.status, 400);
    assert_eq!(bad.json()["error"]["code"], "invalid_input");

    // Below HTTP: the database handle Studio uses cannot write either.
    let ro = open_read_only(&db.0, &OpenOptions::default());
    // redb lets several read-only handles share the file.
    let ro = ro.unwrap();
    for res in [
        ro.put("people", "eve", &Value::Int(1)).map(|_| ()),
        ro.delete("people", "ada").map(|_| ()),
        ro.append("orders", "x", &Value::Null).map(|_| ()),
        ro.checkpoint("planner", 3, &Value::Null).map(|_| ()),
    ] {
        match res {
            Err(Error::Unauthorized(m)) => assert!(m.contains("read-only"), "{m}"),
            other => panic!("a write through Studio's handle must fail, got {other:?}"),
        }
    }
    assert!(ro.get("people", "eve").unwrap().is_none());
}

fn file_state(p: &Path) -> (Vec<u8>, std::time::SystemTime) {
    (std::fs::read(p).unwrap(), std::fs::metadata(p).unwrap().modified().unwrap())
}

#[test]
fn the_file_is_byte_for_byte_unchanged_after_a_browsing_session() {
    let db = demo_db("unchanged");
    let before = file_state(&db.0);
    {
        let r = serve(&db.0, Limits::default());
        for _ in 0..3 {
            browsing_session(&r);
        }
        // Refused and failing requests too.
        let _ = request(r.addr, "POST", "/api/record?collection=people&id=ada", &[("Content-Length", "0")]);
        let _ = get(&r, &format!("/api/query?q={}", enc("from nowhere | filter")));
        r.stop();
    }
    let after = file_state(&db.0);
    assert!(before.0 == after.0, "file contents changed");
    assert_eq!(before.1, after.1, "modification time changed");
    // And the normal engine still opens it.
    let normal = Db::open(&db.0, Options { create: false, ..Options::default() }).unwrap();
    assert_eq!(normal.get("people", "ada").unwrap().unwrap().version, 1);
}

#[test]
fn stored_content_comes_back_as_inert_json_text_and_the_page_never_parses_it_as_html() {
    let db = demo_db("xss");
    let r = serve(&db.0, Limits::default());

    // 1. The API returns hostile text exactly, as JSON strings, with a JSON type
    //    and nosniff, so a browser never renders an API answer as a page.
    let resp = get(&r, "/api/records?collection=notes&limit=50");
    assert_eq!(resp.header("content-type"), Some("application/json; charset=utf-8"));
    assert_eq!(resp.header("x-content-type-options"), Some("nosniff"));
    let page = resp.json();
    let rows = page["rows"].as_array().unwrap();
    for hostile in demo::HOSTILE {
        let found = rows.iter().any(|row| {
            row["value"]["v"].as_array().is_some_and(|fs| fs.iter().any(|f| f[0] == "body" && f[1]["v"] == *hostile))
        });
        assert!(found, "{hostile} must come back unchanged");
    }
    assert!(rows.iter().any(|row| row["id"] == "<img src=x onerror=alert(1)>"));

    // 2. The page's script never turns strings into markup.
    let js = request(r.addr, "GET", "/app.js", &[]).text();
    for forbidden in
        ["innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "srcdoc"]
    {
        // The safety comment at the top names them; the code must not use them.
        let uses = js.lines().filter(|l| !l.trim_start().starts_with("//")).filter(|l| l.contains(forbidden)).count();
        assert_eq!(uses, 0, "app.js uses {forbidden}");
    }
    assert!(js.contains("document.createTextNode"));

    // 3. The page has no inline script or style for the policy to allow.
    let html = request(r.addr, "GET", "/", &[]).text();
    for inline in ["<script>", "onclick", "onload", "onerror", "style=", "javascript:"] {
        assert!(!html.contains(inline), "inline code in index.html: {inline}");
    }
    assert!(html.contains("<script src=\"/app.js\""));

    // 4. The Content-Security-Policy forbids inline and foreign script on every response.
    for target in ["/", "/app.js", "/api/info", "/nope"] {
        let resp = get(&r, target);
        let csp = resp.header("content-security-policy").unwrap_or_else(|| panic!("no CSP on {target}"));
        assert_eq!(csp, driply_studio::CONTENT_SECURITY_POLICY);
        assert!(csp.contains("default-src 'none'") && csp.contains("script-src 'self'"));
        assert!(!csp.contains("unsafe-inline") && !csp.contains("unsafe-eval"));
        assert!(csp.contains("frame-ancestors 'none'"));
    }
}

#[test]
fn other_sites_cannot_read_the_data() {
    let db = demo_db("cors");
    let r = serve(&db.0, Limits::default());
    let auth = format!("Bearer {}", r.token);
    let own = format!("http://127.0.0.1:{}", r.addr.port());

    // A request from another web page carries that page's Origin.
    let evil = request(r.addr, "GET", "/api/info", &[("Authorization", &auth), ("Origin", "http://evil.example")]);
    assert_eq!(evil.status, 403);
    let fetch_meta = request(r.addr, "GET", "/api/info", &[("Authorization", &auth), ("Sec-Fetch-Site", "cross-site")]);
    assert_eq!(fetch_meta.status, 403);
    // The CORS preflight a browser sends before a cross-site request with a header gets no permission.
    let preflight = request(
        r.addr,
        "OPTIONS",
        "/api/info",
        &[
            ("Origin", "http://evil.example"),
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "authorization"),
        ],
    );
    assert_ne!(preflight.status, 200);
    assert_ne!(preflight.status, 204);
    // DNS rebinding: a hostile name pointed at 127.0.0.1 arrives with its own Host header.
    let rebound = request(r.addr, "GET", "/api/info", &[("Authorization", &auth), ("Host", "evil.example")]);
    assert_eq!(rebound.status, 421);
    let rebound_page = request(r.addr, "GET", "/", &[("Host", &format!("evil.example:{}", r.addr.port()))]);
    assert_eq!(rebound_page.status, 421);

    // Studio's own page is allowed, under either loopback name.
    let same = request(r.addr, "GET", "/api/info", &[("Authorization", &auth), ("Origin", &own)]);
    assert_eq!(same.status, 200);
    let localhost = format!("localhost:{}", r.addr.port());
    assert_eq!(request(r.addr, "GET", "/api/info", &[("Authorization", &auth), ("Host", &localhost)]).status, 200);

    for resp in [&evil, &preflight, &same, &rebound] {
        assert!(resp.headers.iter().all(|(k, _)| !k.starts_with("access-control-")), "no CORS headers ever");
        assert_eq!(resp.header("x-frame-options"), Some("DENY"));
        assert_eq!(resp.header("referrer-policy"), Some("no-referrer"));
        assert_eq!(resp.header("cache-control"), Some("no-store"));
    }
}

#[test]
fn limits_apply_to_every_request() {
    let db = demo_db("limits");
    let limits = Limits { page_max: 7, query_rows: 3, query_scan_rows: 50, response_bytes: 6_000, ..Limits::default() };
    let r = serve(&db.0, limits);

    // Page size is clamped.
    let page = ok(&r, "/api/records?collection=tickets&limit=100000");
    assert_eq!(page["rows"].as_array().unwrap().len(), 7);
    assert_eq!(ok(&r, "/api/tasks?limit=999")["rows"].as_array().unwrap().len(), 5);
    let ev = ok(&r, "/api/events?stream=orders&limit=1000");
    assert_eq!(ev["events"].as_array().unwrap().len(), 7);

    // A query reads at most query_scan_rows records, then fails rather than answering partly.
    let too_much = get(&r, &format!("/api/query?q={}", enc("from tickets | count")));
    assert_eq!(too_much.status, 422, "{}", too_much.text());
    assert_eq!(too_much.json()["error"]["code"], "quota_exhausted");
    // A result longer than query_rows is cut and says so.
    let q = ok(&r, &format!("/api/query?q={}", enc("from people")));
    assert_eq!(q["rows"].as_array().unwrap().len(), 3);
    assert_eq!(q["total_rows"], 8);
    assert_eq!(q["truncated"], true);

    // A response larger than response_bytes is refused with a clear error.
    let big = get(&r, "/api/record?collection=tickets&id=T-0007&full=1");
    assert_eq!(big.status, 413, "{}", big.text());
    assert_eq!(big.json()["error"]["code"], "too_large");

    // Query text length is bounded.
    let long = get(&r, &format!("/api/query?q={}", "a".repeat(9_000)));
    assert_eq!(long.status, 400);

    // Bad numbers and missing parameters are input errors, not crashes.
    assert_eq!(get(&r, "/api/records?collection=tickets&limit=-1").status, 400);
    assert_eq!(get(&r, "/api/records").status, 400);
    assert_eq!(get(&r, "/api/events?stream=orders&after=abc").status, 400);
    assert_eq!(get(&r, "/api/query?q=from%20people&params=%5B1%5D").status, 400);
}

#[test]
fn a_query_past_its_time_limit_is_cancelled() {
    let db = demo_db("deadline");
    let r = serve(&db.0, Limits { query_time: Duration::ZERO, ..Limits::default() });
    let resp = get(&r, &format!("/api/query?q={}", enc("from tickets | count")));
    assert_eq!(resp.status, 504, "{}", resp.text());
    assert_eq!(resp.json()["error"]["code"], "cancelled");
}

#[test]
fn encrypted_databases_need_their_key_at_startup() {
    let t = temp("encrypted");
    let key = [7u8; 32];
    {
        let db = Db::open(&t.0, Options { encryption: Some(Encryption::raw_key(key)), ..Options::default() }).unwrap();
        db.put("secrets", "s1", &Value::Str("only with the key".into())).unwrap();
    }
    let before = file_state(&t.0);
    let no_key = open_read_only(&t.0, &OpenOptions::default());
    assert!(matches!(no_key, Err(Error::Unauthorized(_))), "{:?}", no_key.err());
    let wrong = open_read_only(&t.0, &OpenOptions { encryption: Some(Encryption::raw_key([8u8; 32])), verify: false });
    assert!(wrong.is_err());

    let db = open_read_only(&t.0, &OpenOptions { encryption: Some(Encryption::raw_key(key)), verify: true }).unwrap();
    let r = start(db, "enc.drip".into(), 0, Limits::default()).unwrap();
    assert_eq!(ok(&r, "/api/info")["encrypted"], true);
    let rec = ok(&r, "/api/record?collection=secrets&id=s1");
    assert_eq!(rec["value"]["v"], "only with the key");
    r.stop();
    assert!(before.0 == file_state(&t.0).0, "browsing an encrypted file must not change it");

    // The key file format is the one `driply keygen` writes.
    let kf = std::env::temp_dir().join(format!("driply-studio-test-{}-key.hex", std::process::id()));
    std::fs::write(&kf, "07".repeat(32)).unwrap();
    let from_file = driply_studio::key_from_file(kf.to_str().unwrap()).unwrap();
    assert!(open_read_only(&t.0, &OpenOptions { encryption: Some(from_file), verify: false }).is_ok());
    std::fs::write(&kf, "too short").unwrap();
    assert!(driply_studio::key_from_file(kf.to_str().unwrap()).is_err());
    let _ = std::fs::remove_file(kf);
}

#[test]
fn files_that_studio_cannot_serve_are_refused_untouched() {
    let missing = temp("missing");
    assert!(open_read_only(&missing.0, &OpenOptions::default()).is_err());
    assert!(!missing.0.exists(), "a missing file must not be created");

    let garbage = temp("garbage");
    std::fs::write(&garbage.0, b"not a database at all").unwrap();
    assert!(matches!(open_read_only(&garbage.0, &OpenOptions::default()), Err(Error::Corruption(_))));
    assert_eq!(std::fs::read(&garbage.0).unwrap(), b"not a database at all");

    // A database another program has open for writing is refused, not shared.
    let busy = demo_db("busy");
    let writer = Db::open(&busy.0, Options { create: false, ..Options::default() }).unwrap();
    let refused = open_read_only(&busy.0, &OpenOptions::default());
    assert!(refused.is_err(), "Studio opened a file that a writer holds");
    drop(writer);
    let studio = open_read_only(&busy.0, &OpenOptions::default()).unwrap();
    // The other way round too: while Studio has the file open, a program cannot open it
    // for writing. Studio is for looking at a database that is not in use, or at a backup.
    let blocked = Db::open(&busy.0, Options { create: false, ..Options::default() });
    assert!(blocked.is_err(), "a writer opened the file while Studio had it open");
    drop(studio);
    assert!(Db::open(&busy.0, Options { create: false, ..Options::default() }).is_ok());

    if driply_core::BackendKind::Sqlite.is_available() {
        let sq = temp("sqlite");
        {
            let db =
                Db::open(&sq.0, Options { backend: driply_core::BackendKind::Sqlite, ..Options::default() }).unwrap();
            db.put("c", "a", &Value::Int(1)).unwrap();
        }
        match open_read_only(&sq.0, &OpenOptions::default()) {
            Err(Error::InvalidInput(m)) => assert!(m.contains("redb"), "{m}"),
            other => panic!("a SQLite file must be refused, got {:?}", other.err()),
        }
        for side in driply_core::BackendKind::Sqlite.sidecar_files(&sq.0) {
            let _ = std::fs::remove_file(side);
        }
    }
}

#[test]
fn static_files_are_served_with_their_types() {
    let db = demo_db("static");
    let r = serve(&db.0, Limits::default());
    for (path, ct) in [
        ("/", "text/html; charset=utf-8"),
        ("/index.html", "text/html; charset=utf-8"),
        ("/app.js", "text/javascript; charset=utf-8"),
        ("/app.css", "text/css; charset=utf-8"),
        ("/favicon.svg", "image/svg+xml"),
    ] {
        let resp = request(r.addr, "GET", path, &[]);
        assert_eq!(resp.status, 200, "{path}");
        assert_eq!(resp.header("content-type"), Some(ct), "{path}");
        assert!(!resp.body.is_empty());
    }
    assert_eq!(request(r.addr, "GET", "/../Cargo.toml", &[]).status, 404);
    assert_eq!(request(r.addr, "GET", "/secrets.txt", &[]).status, 404);
    let head = request(r.addr, "HEAD", "/api/info", &[("Authorization", &format!("Bearer {}", r.token))]);
    assert_eq!(head.status, 200);
}
