#![no_main]
use libfuzzer_sys::fuzz_target;

// Any text must parse to a query or an error. Never a panic.
fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = driply_ql::parse(text);
    }
});
