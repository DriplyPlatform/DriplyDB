//! The README's Rust snippet, kept compiling.
use driply_core::{Db, Options, Read, Result, StateRead, TaskStatus, Value};

fn main() -> Result<()> {
    let path = std::env::temp_dir().join(format!("driply-example-{}.drip", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let db = Db::open(&path, Options::default())?;
    db.put("people", "p1", &Value::map([("name", "ann".into()), ("age", 30.into())]))?;

    let token = db.update(|tx| {
        tx.task_create("t1", &Value::from("send email"))?;
        Ok(tx.task_lease("t1", "worker-a", 60_000, driply_core::now_ms(), &Value::from("sending"))?.fencing_token)
    })?;
    let (expected_version, state) = (0, Value::from("step 1"));

    // One atomic, durable step: outcome + next checkpoint + event.
    db.update(|tx| {
        tx.task_finish("t1", token, TaskStatus::Completed, &Value::from("sent"))?;
        tx.checkpoint("agent1", expected_version, &state)?;
        tx.append("audit", "t1-done", &Value::from("sent"))?;
        Ok(())
    })?;

    let r = db.read()?;
    let rec = r.get("people", "p1")?;
    let out = driply_ql::run(
        &r,
        "from people | filter age > $min | count",
        &[("min".to_string(), Value::Int(20))].into(),
        &Default::default(),
    )?;
    println!(
        "{:?} count={:?} checkpoint v{}",
        rec.map(|r| r.id),
        out.count,
        r.checkpoint_get("agent1")?.unwrap().version
    );
    drop(r);
    drop(db);
    let _ = std::fs::remove_file(&path);
    Ok(())
}
