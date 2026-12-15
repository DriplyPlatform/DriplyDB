//! driply-mcp: a read-only Model Context Protocol server over a local DriplyDB file
//! (DRIP-012, docs/adr/0006-mcp-server.md).
//!
//! * [`readonly`] opens the file so that this process cannot change it.
//! * [`config`] holds the allow-list and the hard limits.
//! * [`tools`] are the tools, as plain functions from JSON to JSON.
//! * [`server`] is the MCP framing (the official Rust SDK, `rmcp`), over stdio.

#![forbid(unsafe_code)]

pub mod config;
pub mod readonly;
pub mod server;
pub mod tools;

use driply_types::{Error, Result};

/// Open the database described by `cfg` and check it against the workspace allow-list.
pub fn open_engine(cfg: &config::Config) -> Result<tools::Engine> {
    let db = readonly::open(readonly::OpenRequest {
        path: &cfg.database,
        encryption: cfg.encryption.clone(),
        verify: cfg.verify,
        cache_bytes: 32 * 1024 * 1024,
    })?;
    if let Some(allowed) = &cfg.workspaces {
        if !allowed.contains(&db.workspace()) {
            return Err(Error::Unauthorized(format!(
                "the database belongs to workspace {}, which is not in the allow-list {allowed:?}",
                db.workspace()
            )));
        }
    }
    let file_name = cfg.database.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    Ok(tools::Engine::new(db, cfg.allow.clone(), cfg.limits, file_name))
}

/// Serve MCP over stdin/stdout until the client closes stdin.
pub async fn serve_stdio(engine: tools::Engine) -> std::result::Result<(), String> {
    use rmcp::ServiceExt;
    let service = server::McpServer::new(engine)
        .serve(rmcp::transport::stdio())
        .await
        .map_err(|e| format!("MCP session did not start: {e}"))?;
    service.waiting().await.map_err(|e| format!("MCP session ended with an error: {e}"))?;
    Ok(())
}
