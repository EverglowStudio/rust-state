//! Canonical profile 1 for trusted synthetic data. Ciborium uses definite
//! lengths, shortest CBOR integer widths (through 64 bits), big-endian,
//! shortest exact IEEE binary16/32/64 preserving signed zero, and Serde
//! variant names. Structs and maps use length-first canonical key ordering.
//! Reject tags, duplicate encodings and nonfinite values. Application types
//! must serialize losslessly; represent sets as ordered sequences.
use ciborium::Value;
use serde::{Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

pub(super) const PROFILE: u8 = 1;
pub(super) const SHA256: u8 = 1;

pub(super) fn digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn bytes(value: &Value) -> Result<Vec<u8>, ()> {
    let mut out = Vec::new();
    ciborium::ser::into_writer(value, &mut out).map_err(|_| ())?;
    Ok(out)
}

fn normalize(value: &mut Value) -> Result<(), ()> {
    match value {
        Value::Map(entries) => {
            let mut sorted = Vec::with_capacity(entries.len());
            for (mut k, mut v) in entries.drain(..) {
                normalize(&mut k)?;
                normalize(&mut v)?;
                let key = bytes(&k)?;
                sorted.push(((key.len(), key), (k, v)));
            }
            sorted.sort_unstable_by(|a, b| a.0.cmp(&b.0));
            if sorted.windows(2).any(|pair| pair[0].0 == pair[1].0) {
                return Err(());
            }
            entries.extend(sorted.into_iter().map(|(_, item)| item));
        }
        Value::Array(items) => {
            for item in items {
                normalize(item)?;
            }
        }
        Value::Float(n) if n.is_finite() => {}
        Value::Integer(_) | Value::Text(_) | Value::Bool(_) | Value::Bytes(_) | Value::Null => {}
        _ => return Err(()),
    }
    Ok(())
}

pub(super) fn encode(value: &impl Serialize) -> Result<Vec<u8>, ()> {
    let mut value = Value::serialized(value).map_err(|_| ())?;
    normalize(&mut value)?;
    bytes(&value)
}

/// Reject trailing data, alternate encodings, duplicate map keys and any
/// lossy conversion at the typed boundary.
pub(super) fn decode<T: DeserializeOwned + Serialize>(bytes: &[u8]) -> Result<T, ()> {
    let mut remaining = bytes;
    let value: T = ciborium::de::from_reader(&mut remaining).map_err(|_| ())?;
    if !remaining.is_empty() || encode(&value)? != bytes {
        return Err(());
    }
    Ok(value)
}
