#![no_main]
use driply_storage::{DataKey, KeySource, Secret};
use libfuzzer_sys::fuzz_target;

// Arbitrary bytes as a stored encryption header and as a sealed value. Both must be
// refused with an error. The header check uses a raw key so Argon2 never runs.
fuzz_target!(|data: &[u8]| {
    let key = KeySource::Raw(Secret::new(vec![7u8; 32]));
    let _ = DataKey::unwrap(data, &key);
    let (dek, _) = DataKey::create(&driply_storage::Encryption::raw_key([7u8; 32])).unwrap();
    let split = data.first().map_or(0, |b| (*b as usize).min(data.len()));
    let (storage_key, sealed) = data.split_at(split);
    let _ = dek.open(storage_key, sealed);
});
