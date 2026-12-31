use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use base64::Engine;
use chacha20poly1305::aead::{Aead, KeyInit, OsRng};
use chacha20poly1305::{AeadCore, ChaCha20Poly1305, Key, Nonce};
use rand::RngCore;
use sha2::{Digest, Sha256};

pub fn parse_encryption_key(raw: &str) -> Result<[u8; 32], String> {
    let trimmed = raw.trim();
    let decoded = STANDARD
        .decode(trimmed)
        .or_else(|_| URL_SAFE_NO_PAD.decode(trimmed))
        .or_else(|_| hex::decode(trimmed))
        .map_err(|_| {
            "RICOCHET_ENCRYPTION_KEY must be 32 bytes encoded as base64 or hex".to_string()
        })?;
    decoded
        .try_into()
        .map_err(|_| "RICOCHET_ENCRYPTION_KEY must decode to exactly 32 bytes".to_string())
}

/// Connection and notification configs are encrypted at rest with ChaCha20-Poly1305. The
/// workspace id is bound as associated data so ciphertext cannot be moved between tenants.
#[derive(Clone)]
pub struct Cipher {
    key: [u8; 32],
}

impl Cipher {
    pub fn new(key: [u8; 32]) -> Self {
        Self { key }
    }

    pub fn encrypt(&self, workspace_id: &uuid::Uuid, plaintext: &[u8]) -> Result<Vec<u8>, String> {
        let cipher = ChaCha20Poly1305::new(Key::from_slice(&self.key));
        let nonce = ChaCha20Poly1305::generate_nonce(&mut OsRng);
        let ciphertext = cipher
            .encrypt(
                &nonce,
                chacha20poly1305::aead::Payload {
                    msg: plaintext,
                    aad: workspace_id.as_bytes(),
                },
            )
            .map_err(|_| "failed to encrypt connection config".to_string())?;
        let mut out = Vec::with_capacity(12 + ciphertext.len());
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ciphertext);
        Ok(out)
    }

    pub fn decrypt(&self, workspace_id: &uuid::Uuid, blob: &[u8]) -> Result<Vec<u8>, String> {
        if blob.len() < 13 {
            return Err("encrypted connection config is malformed".into());
        }
        let (nonce, ciphertext) = blob.split_at(12);
        let cipher = ChaCha20Poly1305::new(Key::from_slice(&self.key));
        cipher
            .decrypt(
                Nonce::from_slice(nonce),
                chacha20poly1305::aead::Payload {
                    msg: ciphertext,
                    aad: workspace_id.as_bytes(),
                },
            )
            .map_err(|_| {
                "failed to decrypt connection config (wrong key or tampered data)".to_string()
            })
    }
}

pub fn random_token(prefix: &str) -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    format!("{prefix}_{}", URL_SAFE_NO_PAD.encode(bytes))
}

pub fn random_encryption_key() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    STANDARD.encode(bytes)
}

pub fn hash_token(token: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(token.as_bytes());
    hex::encode(hasher.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn cipher_roundtrip_and_tenant_binding() {
        let cipher = Cipher::new([7u8; 32]);
        let ws = Uuid::new_v4();
        let other = Uuid::new_v4();
        let blob = cipher.encrypt(&ws, b"super-secret").unwrap();
        assert_ne!(&blob[12..], b"super-secret");
        assert_eq!(cipher.decrypt(&ws, &blob).unwrap(), b"super-secret");
        assert!(cipher.decrypt(&other, &blob).is_err());
        let mut tampered = blob.clone();
        tampered[15] ^= 1;
        assert!(cipher.decrypt(&ws, &tampered).is_err());
    }
}
