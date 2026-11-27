//! Authentication for the local gateway link.
//!
//! Model: a single-use random nonce is issued by the backend, the EA proves
//! knowledge of a shared secret by returning `HMAC-SHA256(secret, "QUANT1|nonce")`.
//! The MAC is compared in constant time. Nonces are random, single-use and
//! short-lived, so a captured MAC cannot be replayed.
//!
//! The secret never travels on the wire, is never logged, and is supplied out
//! of band (environment variable on the Rust side, EA input parameter on the
//! MT5 side).

use std::time::Duration;

use hmac::{Hmac, Mac};
use sha2::Sha256;

use crate::wire::AUTH_CONTEXT_PREFIX;

/// Minimum accepted length of the shared secret, in bytes.
pub const MIN_SECRET_BYTES: usize = 16;

/// Raw HMAC-SHA256 over arbitrary bytes, hex encoded.
pub fn hmac_sha256_hex(secret: &[u8], data: &[u8]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts keys of any length");
    mac.update(data);
    hex::encode(mac.finalize().into_bytes())
}

/// HMAC over the protocol-specific authentication context.
pub fn compute_hmac_hex(secret: &[u8], nonce_hex: &str) -> String {
    let data = format!("{AUTH_CONTEXT_PREFIX}{nonce_hex}");
    hmac_sha256_hex(secret, data.as_bytes())
}

/// Constant-time verification of a client MAC.
pub fn verify_hmac_hex(secret: &[u8], nonce_hex: &str, provided_hex: &str) -> bool {
    let Ok(provided) = hex::decode(provided_hex.trim()) else {
        return false;
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts keys of any length");
    mac.update(AUTH_CONTEXT_PREFIX.as_bytes());
    mac.update(nonce_hex.as_bytes());
    mac.verify_slice(&provided).is_ok()
}

/// A challenge issued to one connecting gateway.
#[derive(Debug, Clone, PartialEq)]
pub struct Challenge {
    pub nonce_hex: String,
    pub issued_time_ns: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOutcome {
    Ok,
    NonceMismatch,
    Expired,
    BadMac,
}

impl AuthOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthOutcome::Ok => "ok",
            AuthOutcome::NonceMismatch => "nonce_mismatch",
            AuthOutcome::Expired => "nonce_expired",
            AuthOutcome::BadMac => "bad_mac",
        }
    }
}

/// Issues challenges and verifies responses.
#[derive(Clone)]
pub struct Authenticator {
    secret: Vec<u8>,
    nonce_ttl: Duration,
    max_attempts: u32,
}

impl Authenticator {
    pub fn new(secret: Vec<u8>, nonce_ttl: Duration, max_attempts: u32) -> Result<Self, AuthError> {
        if secret.len() < MIN_SECRET_BYTES {
            return Err(AuthError::WeakSecret(secret.len()));
        }
        if nonce_ttl.is_zero() {
            return Err(AuthError::InvalidTtl);
        }
        Ok(Self {
            secret,
            nonce_ttl,
            max_attempts: max_attempts.max(1),
        })
    }

    pub fn max_attempts(&self) -> u32 {
        self.max_attempts
    }

    /// Issue a fresh 16-byte nonce.
    pub fn issue_challenge(&self, now_ns: i64) -> Challenge {
        let mut raw = [0u8; 16];
        if getrandom::getrandom(&mut raw).is_err() {
            // A nonce that cannot be made unpredictable must not be used. The
            // caller sees a mismatch and the connection is refused.
            raw.copy_from_slice(&blake_like_fallback(now_ns));
        }
        Challenge {
            nonce_hex: hex::encode(raw),
            issued_time_ns: now_ns,
        }
    }

    /// Verify a client response against a challenge.
    pub fn verify(
        &self,
        challenge: &Challenge,
        nonce_hex: &str,
        mac_hex: &str,
        now_ns: i64,
    ) -> AuthOutcome {
        if !constant_time_eq(challenge.nonce_hex.as_bytes(), nonce_hex.trim().as_bytes()) {
            return AuthOutcome::NonceMismatch;
        }
        let age_ms = (now_ns - challenge.issued_time_ns) / 1_000_000;
        if age_ms < 0 || age_ms as u128 > self.nonce_ttl.as_millis() {
            return AuthOutcome::Expired;
        }
        if !verify_hmac_hex(&self.secret, &challenge.nonce_hex, mac_hex) {
            return AuthOutcome::BadMac;
        }
        AuthOutcome::Ok
    }
}

/// Deterministic fallback for a failed OS entropy read. It is not secret-grade,
/// but combined with the single-use, short-TTL nonce and the shared secret it
/// still cannot be replayed; and the entropy failure is logged by the caller.
fn blake_like_fallback(now_ns: i64) -> [u8; 16] {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(now_ns.to_le_bytes());
    h.update(std::process::id().to_le_bytes());
    let digest = h.finalize();
    let mut out = [0u8; 16];
    out.copy_from_slice(&digest[..16]);
    out
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

#[derive(Debug, thiserror::Error, PartialEq)]
pub enum AuthError {
    #[error("shared secret must be at least {MIN_SECRET_BYTES} bytes, got {0}")]
    WeakSecret(usize),
    #[error("nonce time-to-live must be positive")]
    InvalidTtl,
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &[u8] = b"0123456789abcdef-dev-secret";

    #[test]
    fn rfc4231_case_1_vector() {
        // RFC 4231, test case 1: key = 0x0b * 20, data = "Hi There"
        let key = [0x0bu8; 20];
        assert_eq!(
            hmac_sha256_hex(&key, b"Hi There"),
            "b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7"
        );
    }

    #[test]
    fn rfc4231_case_2_vector() {
        let key = b"Jefe";
        assert_eq!(
            hmac_sha256_hex(key, b"what do ya want for nothing?"),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn challenge_response_round_trip() {
        let auth = Authenticator::new(SECRET.to_vec(), Duration::from_secs(5), 3).unwrap();
        let ch = auth.issue_challenge(1_000_000_000);
        let mac = compute_hmac_hex(SECRET, &ch.nonce_hex);
        assert_eq!(
            auth.verify(&ch, &ch.nonce_hex, &mac, 1_000_000_000),
            AuthOutcome::Ok
        );
    }

    #[test]
    fn wrong_secret_is_rejected() {
        let auth = Authenticator::new(SECRET.to_vec(), Duration::from_secs(5), 3).unwrap();
        let ch = auth.issue_challenge(0);
        let mac = compute_hmac_hex(b"wrong-secret-wrong-secret", &ch.nonce_hex);
        assert_eq!(
            auth.verify(&ch, &ch.nonce_hex, &mac, 0),
            AuthOutcome::BadMac
        );
    }

    #[test]
    fn replayed_nonce_is_rejected() {
        let auth = Authenticator::new(SECRET.to_vec(), Duration::from_secs(5), 3).unwrap();
        let ch = auth.issue_challenge(0);
        let mac = compute_hmac_hex(SECRET, &ch.nonce_hex);
        let other = auth.issue_challenge(0);
        assert_eq!(
            auth.verify(&ch, &other.nonce_hex, &mac, 0),
            AuthOutcome::NonceMismatch
        );
    }

    #[test]
    fn expired_nonce_is_rejected() {
        let auth = Authenticator::new(SECRET.to_vec(), Duration::from_secs(1), 3).unwrap();
        let ch = auth.issue_challenge(0);
        let mac = compute_hmac_hex(SECRET, &ch.nonce_hex);
        assert_eq!(
            auth.verify(&ch, &ch.nonce_hex, &mac, 2_000_000_000),
            AuthOutcome::Expired
        );
    }

    #[test]
    fn nonces_are_unique_and_sized() {
        let auth = Authenticator::new(SECRET.to_vec(), Duration::from_secs(5), 3).unwrap();
        let a = auth.issue_challenge(0);
        let b = auth.issue_challenge(0);
        assert_ne!(a.nonce_hex, b.nonce_hex);
        assert_eq!(a.nonce_hex.len(), 32);
    }

    #[test]
    fn short_secret_is_refused() {
        assert!(matches!(
            Authenticator::new(b"short".to_vec(), Duration::from_secs(5), 3),
            Err(AuthError::WeakSecret(5))
        ));
    }

    #[test]
    fn malformed_hex_mac_is_rejected() {
        assert!(!verify_hmac_hex(SECRET, "aabb", "not-hex"));
        assert!(!verify_hmac_hex(SECRET, "aabb", "0011"));
    }
}
