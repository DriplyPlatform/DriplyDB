//! embed-corpus <model> <input.jsonl> <output-prefix> [max_tokens] [batch]
//!
//! Reads one JSON object per line with a "text" field, embeds every text with the
//! model, and appends the vectors (little-endian f32, `dims` per text, normalised to
//! length 1) to `<output-prefix>.f32`. Resumes where an earlier run stopped.
//!
//! `<model>`:
//! * `bge-m3`: BAAI/bge-m3, full precision ONNX (about 2.3 GB), 1024 dimensions.
//! * `bge-m3-int8`: the same model quantized to 8-bit integers
//!   (gpahal/bge-m3-onnx-int8, about 0.6 GB), dense vectors, 1024 dimensions.
//! * `multilingual-e5-small`: intfloat/multilingual-e5-small, 384 dimensions.
//!
//! With `--serve` the model stays loaded: each line on stdin, a JSON object with a "text"
//! field, is answered on stdout with its vector (`dims` little-endian f32, normalised),
//! so a long-running agent pays for loading the model once.
//!
//! The model is downloaded into `FASTEMBED_CACHE_DIR` (default `.fastembed_cache` in
//! the current directory). `EMBED_THREADS` sets ONNX Runtime's threads (default: every core).

use fastembed::{Bgem3Embedding, Bgem3InitOptions, Bgem3Model, EmbeddingModel, TextEmbedding, TextInitOptions};
use std::io::{BufRead, Write};
use std::time::Instant;

enum Model {
    Text(TextEmbedding),
    Bgem3(Bgem3Embedding),
}

impl Model {
    fn embed(&mut self, texts: &[String], batch: usize) -> Vec<Vec<f32>> {
        match self {
            Model::Text(m) => m.embed(texts, Some(batch)).expect("embed"),
            Model::Bgem3(m) => m.embed(texts, Some(batch)).expect("embed").dense,
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 3 || (args.len() < 4 && args[2] != "--serve") {
        eprintln!("usage: embed-corpus <bge-m3|bge-m3-int8|multilingual-e5-small> <input.jsonl> <output-prefix> [max_tokens] [batch]");
        eprintln!("       embed-corpus <model> --serve [max_tokens]");
        std::process::exit(2);
    }
    let serving = args[2] == "--serve";
    let max_tokens: usize = args.get(if serving { 3 } else { 4 }).map_or(512, |s| s.parse().unwrap());
    let batch: usize = args.get(5).map_or(16, |s| s.parse().unwrap());
    let cache: std::path::PathBuf =
        std::env::var("FASTEMBED_CACHE_DIR").unwrap_or_else(|_| ".fastembed_cache".into()).into();
    let threads: Option<usize> = std::env::var("EMBED_THREADS").ok().map(|s| s.parse().expect("EMBED_THREADS"));
    let text_model = |model: EmbeddingModel| {
        let mut options = TextInitOptions::new(model)
            .with_max_length(max_tokens)
            .with_cache_dir(cache.clone())
            .with_show_download_progress(true);
        options.intra_threads = threads;
        Model::Text(TextEmbedding::try_new(options).expect("load model"))
    };
    let (mut model, dims, prefix) = match args[1].as_str() {
        "bge-m3" => (text_model(EmbeddingModel::BGEM3), 1024, ""),
        "bge-m3-int8" => {
            let mut options = Bgem3InitOptions::new(Bgem3Model::BGEM3Q)
                .with_max_length(max_tokens)
                .with_cache_dir(cache.clone())
                .with_show_download_progress(true);
            options.intra_threads = threads;
            (Model::Bgem3(Bgem3Embedding::try_new(options).expect("load model")), 1024, "")
        }
        "multilingual-e5-small" => (text_model(EmbeddingModel::MultilingualE5Small), 384, "passage: "),
        other => panic!("unknown model {other}"),
    };
    if serving {
        serve(&mut model, dims, prefix);
        return;
    }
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
    let mut out = std::fs::OpenOptions::new().create(true).append(true).open(&out_path).expect("output");
    let start = Instant::now();
    let mut n = done;
    for group in texts[done..].chunks(batch * 8) {
        let vectors = model.embed(group, batch);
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

fn normalised(v: &[f32]) -> impl Iterator<Item = f32> + '_ {
    let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt().max(1e-12);
    v.iter().map(move |x| x / norm)
}

/// One vector on stdout for each JSON line on stdin, until stdin closes.
fn serve(model: &mut Model, dims: usize, prefix: &str) {
    let stdout = std::io::stdout();
    let mut out = stdout.lock();
    for line in std::io::stdin().lock().lines() {
        let line = line.expect("stdin");
        if line.trim().is_empty() {
            continue;
        }
        let v: serde_json::Value = serde_json::from_str(&line).expect("json line");
        let text = format!("{prefix}{}", v["text"].as_str().expect("text field"));
        let vector = model.embed(&[text], 1).remove(0);
        assert_eq!(vector.len(), dims);
        let bytes: Vec<u8> = normalised(&vector).flat_map(f32::to_le_bytes).collect();
        out.write_all(&bytes).expect("write");
        out.flush().expect("flush");
    }
}
