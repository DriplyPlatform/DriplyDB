//! `driply-mcp`: read-only MCP server over stdio. See `driply-mcp --help`.
//!
//! stdout carries MCP messages only; everything for humans goes to stderr.

use driply_mcp::config::{parse_args, Parsed, USAGE};

fn fatal(msg: impl std::fmt::Display) -> ! {
    eprintln!("driply-mcp: {msg}");
    std::process::exit(2);
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cfg = match parse_args(&args) {
        Ok(Parsed::Run(cfg)) => cfg,
        Ok(Parsed::Help) => {
            eprintln!("{USAGE}");
            return;
        }
        Err(e) => fatal(format!("{e}\n\n{USAGE}")),
    };
    let engine = match driply_mcp::open_engine(&cfg) {
        Ok(e) => e,
        Err(e) => fatal(format!("cannot open {}: {e}", cfg.database.display())),
    };
    eprintln!("driply-mcp: serving {} read-only over stdio", cfg.database.display());
    let runtime = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(r) => r,
        Err(e) => fatal(format!("cannot start the async runtime: {e}")),
    };
    if let Err(e) = runtime.block_on(driply_mcp::serve_stdio(engine)) {
        fatal(e);
    }
    // stdin may still be held by a blocking read on Tokio's pool; do not wait for it.
    runtime.shutdown_background();
}
