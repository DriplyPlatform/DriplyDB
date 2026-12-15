//! embed-corpus <model> <input.jsonl> <output-prefix> [max_tokens] [batch]
//!
//! Reads one JSON object per line with a "text" field, embeds every text with the
//! model, and appends the vectors (little-endian f32, `dims` per text, normalised to
//! length 1) to `<output-prefix>.f32`. Resumes where an earlier run stopped.
//! `<model>` is `bge-m3` or `multilingual-e5-small`. The model is downloaded into
//! `FASTEMBED_CACHE_DIR` (default `.fastembed_cache` in the current directory).

use fastembed::{EmbeddingModel, TextEmbedding, TextInitOptions};
use std::io::{BufRead, Write};
use std::time::Instant;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("usage: embed-corpus <bge-m3|multilingual-e5-small> <input.jsonl> <output-prefix> [max_tokens] [batch]");
        std::process::exit(2);
    }
    let (model, dims, prefix) = match args[1].as_str() {
        "bge-m3" => (EmbeddingModel::BGEM3, 1024, ""),
        "multilingual-e5-small" => (EmbeddingModel::MultilingualE5Small, 384, "passage: "),
        other => panic!("unknown model {other}"),
    };
    let max_tokens: usize = args.get(4).map_or(512, |s| s.parse().unwrap());
    let batch: usize = args.get(5).map_or(16, |s| s.parse().unwrap());
    let input = std::fs::File::open(&args[2]).expect("input");
    let texts: Vec<String> = std::io::BufReader::new(input)
        .lines()
        .map(|l| {
            let v: serde_json::Value = serde_json::from_str(&l.unwrap()).expect("json line");
            format!("{prefix}{}", v["text"].as_str().expect("text field"))
        })
        .collect();
    let out_path = format!("{}.f32", args[3]);
    let done = std::fs::metadata(&out_path).map_or(0, |m| m.len() as usize / (dims * 4));
    eprintln!("{} texts, {} already embedded", texts.len(), done);
    let cache = std::env::var("FASTEMBED_CACHE_DIR").unwrap_or_else(|_| ".fastembed_cache".into());
    let mut embedder = TextEmbedding::try_new(
        TextInitOptions::new(model).with_max_length(max_tokens).with_cache_dir(cache.into()).with_show_download_progress(true),
    )
    .expect("load model");
    let mut out = std::fs::OpenOptions::new().create(true).append(true).open(&out_path).expect("output");
    let start = Instant::now();
    let mut n = done;
    for group in texts[done..].chunks(batch * 8) {
        let vectors = embedder.embed(group, Some(batch)).expect("embed");
        let mut bytes = Vec::with_capacity(vectors.len() * dims * 4);
        for v in &vectors {
            assert_eq!(v.len(), dims);
            let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
            for x in v {
                bytes.extend_from_slice(&(x / norm).to_le_bytes());
            }
        }
        out.write_all(&bytes).expect("write");
        out.flush().expect("flush");
        n += vectors.len();
        let rate = (n - done) as f64 / start.elapsed().as_secs_f64();
        eprintln!("{n}/{} embedded, {rate:.1} texts/s", texts.len());
    }
}
