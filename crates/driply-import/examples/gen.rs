//! Writes a synthetic source file for measuring import speed and memory.
//!
//! usage: gen <jsonl|json|csv|sqlite> <rows> <output-file>
//!
//! Every row has a text ID, two numbers, a flag and about 60 bytes of text
//! (roughly 110 bytes per row as JSON). `sqlite` needs the `sqlite` feature.

use std::io::{BufWriter, Write};

fn text(i: u64) -> String {
    format!("row {i} of a synthetic data set, padded to a typical length ....")
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [format, rows, path] = args.as_slice() else {
        eprintln!("usage: gen <jsonl|json|csv|sqlite> <rows> <output-file>");
        std::process::exit(2);
    };
    let rows: u64 = rows.parse()?;
    if format == "sqlite" {
        #[cfg(feature = "sqlite")]
        {
            let mut conn = rusqlite::Connection::open(path)?;
            conn.execute_batch(
                "PRAGMA journal_mode = OFF; PRAGMA synchronous = OFF;
                 CREATE TABLE rows (id TEXT PRIMARY KEY, n INTEGER, score REAL, active INTEGER, text TEXT);",
            )?;
            let tx = conn.transaction()?;
            {
                let mut insert = tx.prepare("INSERT INTO rows VALUES (?1, ?2, ?3, ?4, ?5)")?;
                for i in 1..=rows {
                    insert.execute((format!("k{i:09}"), i as i64, (i % 1000) as f64 / 8.0, i % 2 == 0, text(i)))?;
                }
            }
            tx.commit()?;
            return Ok(());
        }
        #[cfg(not(feature = "sqlite"))]
        return Err("built without the sqlite feature".into());
    }
    let mut out = BufWriter::with_capacity(1 << 20, std::fs::File::create(path)?);
    match format.as_str() {
        "csv" => writeln!(out, "id,n,score,active,text")?,
        "json" => writeln!(out, "[")?,
        "jsonl" => {}
        other => return Err(format!("unknown format {other}").into()),
    }
    for i in 1..=rows {
        let (score, active) = ((i % 1000) as f64 / 8.0, i % 2 == 0);
        match format.as_str() {
            "csv" => writeln!(out, "k{i:09},{i},{score},{active},\"{}\"", text(i))?,
            _ => {
                let comma = if format == "json" && i < rows { "," } else { "" };
                writeln!(
                    out,
                    "{{\"id\":\"k{i:09}\",\"n\":{i},\"score\":{score},\"active\":{active},\"text\":\"{}\"}}{comma}",
                    text(i)
                )?
            }
        }
    }
    if format == "json" {
        writeln!(out, "]")?;
    }
    out.flush()?;
    Ok(())
}
