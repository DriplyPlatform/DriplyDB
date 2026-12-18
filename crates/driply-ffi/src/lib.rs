//! driply-ffi: a versioned C ABI over the DriplyDB engine (DRIP-011).
//!
//! The design and its reasons are in `docs/adr/0007-c-abi.md`; the C view of it is
//! `include/driply.h`, generated from this source. In short:
//!
//! * Handles are 64-bit numbers looked up in a table, never pointers, so a closed,
//!   made-up or wrong-kind handle is an error and not a crash.
//! * Every function returns a status code: 0, one of the engine's seven error codes,
//!   or `DRIPLY_INTERNAL` when a bug (a Rust panic) was caught. The text of the last
//!   error is kept per thread.
//! * Values and results travel as UTF-8 JSON.
//! * A write transaction runs on its own thread, so the host may call it from any
//!   thread and this crate needs no `unsafe` to hold it open.
//!
//! `unsafe` is denied in this crate except in `abi.rs`, the one module that touches
//! the caller's pointers. Everything behind it is ordinary safe Rust.

#![deny(unsafe_code)]

mod abi;
mod admin;
mod error;
mod json;
mod ops;
mod registry;
mod search;
mod txn;

pub use abi::*;
