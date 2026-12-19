#![no_main]
use driply_core::compress_fuzzing::unpack;
use libfuzzer_sys::fuzz_target;

// Arbitrary bytes as a stored (possibly compressed or shared) record value, a shared value
// and a dictionary (ADR 0014). Must be refused with an error or decoded, never panic, and
// never produce more than the length the stored form declares (capped at 64 MiB).
fuzz_target!(|data: &[u8]| {
    let a = data.first().map_or(0, |b| *b as usize).min(data.len());
    let b = data.get(1).map_or(0, |b| *b as usize).min(data.len() - a);
    let (stored, rest) = data.split_at(a);
    let (shared, dictionary) = rest.split_at(b);
    let shared = (!shared.is_empty()).then_some(shared);
    let dictionary = (!dictionary.is_empty()).then_some(dictionary);
    if let Ok((_, payload)) = unpack(stored, shared, dictionary) {
        assert!(payload.len() <= driply_core::MAX_UNPACKED_BYTES);
    }
});
