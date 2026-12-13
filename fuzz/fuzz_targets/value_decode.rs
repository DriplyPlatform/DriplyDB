#![no_main]
use libfuzzer_sys::fuzz_target;

// Stored bytes: the value decoder and the envelope header must give a value or an error.
// A decoded value must re-encode, and the re-encoding must decode to the same bytes.
fuzz_target!(|data: &[u8]| {
    let _ = driply_types::decode_envelope(data);
    if let Ok(v) = driply_types::Value::decode(data) {
        let enc = v.encode().expect("a decoded value must encode");
        let again = driply_types::Value::decode(&enc).expect("re-encoding must decode");
        assert_eq!(again.encode().unwrap(), enc);
    }
});
