//! Secured-link network key (`K_net`) derivation, fingerprinting, validation,
//! and `state/` persistence for OpenWyzeSense (#77, #93, #94).
//!
//! Zero external crypto dependencies: implements RFC 6234 SHA-256, RFC 2104
//! HMAC-SHA256, and RFC 2898 PBKDF2-HMAC-SHA256 directly.

use std::path::{Path, PathBuf};
use tracing::{error, info, warn};

/// Fixed domain-separation salt for deterministic passphrase -> `K_net` derivation (#94).
pub const KDF_SALT: &[u8] = b"openwyzesense-knet-v1";
pub const KDF_ITERATIONS: u32 = 100_000;

const FP_DOMAIN: &[u8] = b"ows-knet-fp-v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SecurityKeySource {
    Env,
    Config,
    StateFile,
    None,
}

impl SecurityKeySource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Env => "env",
            Self::Config => "config",
            Self::StateFile => "state_file",
            Self::None => "none",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecurityState {
    Unconfigured,
    Active {
        key: [u8; 16],
        fingerprint: String,
        source: SecurityKeySource,
    },
    /// Invalid key format in env/config: warn loudly and do NOT push any key (#77).
    InvalidConfig {
        source: SecurityKeySource,
        error: String,
    },
    /// Configured key (or absence of key) differs from `state/network_key.fp`:
    /// warn loudly and do NOT push until explicitly confirmed by the user (#77).
    FingerprintMismatch {
        expected_fp: String,
        current_fp: Option<String>,
        pending_key: Option<[u8; 16]>,
        source: SecurityKeySource,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct SecurityManager {
    pub state: SecurityState,
    pub skipped: bool,
    pub state_dir: Option<PathBuf>,
}

impl SecurityManager {
    pub fn new(
        state_dir: Option<PathBuf>,
        raw_config_key: Option<&str>,
        from_env: bool,
        direct_key: Option<[u8; 16]>,
    ) -> Self {
        let skipped = state_dir
            .as_ref()
            .is_some_and(|d| d.join("network_key.skipped").exists());
        let expected_fp = state_dir
            .as_ref()
            .and_then(|d| std::fs::read_to_string(d.join("network_key.fp")).ok())
            .map(|s| s.trim().to_ascii_lowercase())
            .filter(|s| !s.is_empty());

        // 1. Resolve candidate key + source with precedence: env > config > state/network_key > direct_key
        let resolved: Result<Option<([u8; 16], SecurityKeySource)>, (SecurityKeySource, String)> =
            if let Some(raw) = raw_config_key {
                let src = if from_env {
                    SecurityKeySource::Env
                } else {
                    SecurityKeySource::Config
                };
                match parse_hex_key(raw) {
                    Ok(k) => Ok(Some((k, src))),
                    Err(e) => Err((src, e)),
                }
            } else if let Some(k) = direct_key {
                Ok(Some((k, SecurityKeySource::Config)))
            } else if let Some(dir) = &state_dir {
                let key_path = dir.join("network_key");
                if key_path.exists() {
                    match std::fs::read_to_string(&key_path) {
                        Ok(raw) => match parse_hex_key(&raw) {
                            Ok(k) => Ok(Some((k, SecurityKeySource::StateFile))),
                            Err(e) => Err((SecurityKeySource::StateFile, format!("state/network_key: {}", e))),
                        },
                        Err(e) => Err((SecurityKeySource::StateFile, format!("reading state/network_key: {}", e))),
                    }
                } else {
                    Ok(None)
                }
            } else {
                Ok(None)
            };

        let state = match resolved {
            Err((source, err)) => {
                error!(
                    "Secured link network_key from {} is invalid ({}); NOT pushing any key to gateways",
                    source.as_str(),
                    err
                );
                SecurityState::InvalidConfig { source, error: err }
            }
            Ok(Some((key, source))) => {
                let fp = key_fingerprint(&key);
                if let Some(exp) = expected_fp {
                    if exp != fp {
                        let msg = format!(
                            "Configured network_key ({}, fingerprint {}) does not match previously active key fingerprint {}. \
                             Refusing to push the changed key automatically because existing secured sensors will be cut off until re-paired.",
                            source.as_str(),
                            fp,
                            exp
                        );
                        error!("{}", msg);
                        SecurityState::FingerprintMismatch {
                            expected_fp: exp,
                            current_fp: Some(fp),
                            pending_key: Some(key),
                            source,
                            message: msg,
                        }
                    } else {
                        SecurityState::Active { key, fingerprint: fp, source }
                    }
                } else {
                    if let Some(dir) = &state_dir {
                        if let Err(e) = write_secret_file(&dir.join("network_key.fp"), &format!("{}\n", fp)) {
                            warn!("Failed to persist network_key.fp: {}", e);
                        }
                    }
                    SecurityState::Active { key, fingerprint: fp, source }
                }
            }
            Ok(None) => {
                if let Some(exp) = expected_fp {
                    let msg = format!(
                        "No network_key is configured, but a previous key (fingerprint {}) was active. \
                         Existing secured sensors will not be ACKed without the original key. Restore the key or confirm clearing it.",
                        exp
                    );
                    error!("{}", msg);
                    SecurityState::FingerprintMismatch {
                        expected_fp: exp,
                        current_fp: None,
                        pending_key: None,
                        source: SecurityKeySource::None,
                        message: msg,
                    }
                } else {
                    SecurityState::Unconfigured
                }
            }
        };

        Self { state, skipped, state_dir }
    }

    /// Returns the active key ONLY when the key is valid and matches the persisted fingerprint.
    pub fn active_key(&self) -> Option<[u8; 16]> {
        match &self.state {
            SecurityState::Active { key, .. } => Some(*key),
            _ => None,
        }
    }

    /// Save a new key to `state/network_key` (0600) and `state/network_key.fp`, activating it immediately.
    pub fn set_state_key(&mut self, key: [u8; 16], overwrite_fp: bool) -> Result<String, String> {
        let fp = key_fingerprint(&key);
        if !overwrite_fp {
            if let SecurityState::FingerprintMismatch { expected_fp, .. } = &self.state {
                if expected_fp != &fp {
                    return Err(format!(
                        "new key fingerprint {} does not match previous fingerprint {}; pass confirm_overwrite: true to replace it",
                        fp, expected_fp
                    ));
                }
            }
        }
        if let Some(dir) = &self.state_dir {
            write_secret_file(&dir.join("network_key"), &format!("{}\n", format_hex_key(&key)))?;
            write_secret_file(&dir.join("network_key.fp"), &format!("{}\n", fp))?;
            let _ = std::fs::remove_file(dir.join("network_key.skipped"));
        }
        self.skipped = false;
        self.state = SecurityState::Active {
            key,
            fingerprint: fp.clone(),
            source: SecurityKeySource::StateFile,
        };
        info!("Secured link network_key saved to state/network_key (fingerprint {})", fp);
        Ok(fp)
    }

    /// Confirm overwriting a mismatched fingerprint with the currently configured key (or clearing it).
    pub fn confirm_overwrite(&mut self) -> Result<Option<[u8; 16]>, String> {
        let (pending_key, source) = match &self.state {
            SecurityState::FingerprintMismatch { pending_key, source, .. } => (*pending_key, *source),
            _ => return Err("no network_key fingerprint mismatch to confirm".into()),
        };
        if let Some(key) = pending_key {
            let fp = key_fingerprint(&key);
            if let Some(dir) = &self.state_dir {
                write_secret_file(&dir.join("network_key.fp"), &format!("{}\n", fp))?;
            }
            self.state = SecurityState::Active {
                key,
                fingerprint: fp.clone(),
                source,
            };
            info!("User confirmed network_key overwrite (new fingerprint {})", fp);
            Ok(Some(key))
        } else {
            if let Some(dir) = &self.state_dir {
                let _ = std::fs::remove_file(dir.join("network_key.fp"));
            }
            self.state = SecurityState::Unconfigured;
            info!("User confirmed clearing previous network_key fingerprint");
            Ok(None)
        }
    }

    /// Persist user preference to skip the first-run Secure Link setup modal.
    pub fn mark_skipped(&mut self) -> Result<(), String> {
        if let Some(dir) = &self.state_dir {
            write_secret_file(&dir.join("network_key.skipped"), "1\n")?;
        }
        self.skipped = true;
        Ok(())
    }

    pub fn status_json(&self, has_ows_gateway: bool) -> serde_json::Value {
        match &self.state {
            SecurityState::Unconfigured => serde_json::json!({
                "state": "unconfigured",
                "source": "none",
                "fingerprint": null,
                "needs_setup": has_ows_gateway && !self.skipped,
                "skipped": self.skipped,
                "error": null,
                "expected_fingerprint": null,
                "current_fingerprint": null,
                "can_confirm_overwrite": false,
            }),
            SecurityState::Active { fingerprint, source, .. } => serde_json::json!({
                "state": "active",
                "source": source.as_str(),
                "fingerprint": fingerprint,
                "needs_setup": false,
                "skipped": false,
                "error": null,
                "expected_fingerprint": fingerprint,
                "current_fingerprint": fingerprint,
                "can_confirm_overwrite": false,
            }),
            SecurityState::InvalidConfig { source, error } => serde_json::json!({
                "state": "invalid_config",
                "source": source.as_str(),
                "fingerprint": null,
                "needs_setup": false,
                "skipped": self.skipped,
                "error": error,
                "expected_fingerprint": null,
                "current_fingerprint": null,
                "can_confirm_overwrite": false,
            }),
            SecurityState::FingerprintMismatch {
                expected_fp,
                current_fp,
                source,
                message,
                ..
            } => serde_json::json!({
                "state": "fingerprint_mismatch",
                "source": source.as_str(),
                "fingerprint": null,
                "needs_setup": false,
                "skipped": self.skipped,
                "error": message,
                "expected_fingerprint": expected_fp,
                "current_fingerprint": current_fp,
                "can_confirm_overwrite": true,
            }),
        }
    }
}

pub fn parse_hex_key(raw: &str) -> Result<[u8; 16], String> {
    let trimmed = raw.trim();
    let hex = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .unwrap_or(trimmed);
    if hex.len() != 32 {
        return Err(format!("must be 32 hex characters (got {})", hex.len()));
    }
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)
            .map_err(|_| "contains non-hex characters".to_string())?;
    }
    Ok(out)
}

pub fn format_hex_key(key: &[u8; 16]) -> String {
    let mut s = String::with_capacity(32);
    for b in key {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

/// Non-reversible 16-hex-char fingerprint of `K_net` (`SHA256("ows-knet-fp-v1" || K_net)[..8]`).
pub fn key_fingerprint(key: &[u8; 16]) -> String {
    let mut input = Vec::with_capacity(FP_DOMAIN.len() + 16);
    input.extend_from_slice(FP_DOMAIN);
    input.extend_from_slice(key);
    let digest = sha256(&input);
    let mut s = String::with_capacity(16);
    for b in &digest[..8] {
        s.push_str(&format!("{:02x}", b));
    }
    s
}

/// Derive a 16-byte `K_net` from a user passphrase using PBKDF2-HMAC-SHA256 (100,000 iterations).
pub fn derive_key_from_passphrase(passphrase: &str) -> Result<[u8; 16], String> {
    if passphrase.is_empty() {
        return Err("passphrase must not be empty".into());
    }
    Ok(pbkdf2_hmac_sha256_16(passphrase.as_bytes(), KDF_SALT, KDF_ITERATIONS))
}

/// Generate 16 cryptographically random bytes from the OS CSPRNG (`/dev/urandom`).
pub fn generate_random_key() -> Result<[u8; 16], String> {
    use std::io::Read;
    let mut buf = [0u8; 16];
    let mut f = std::fs::File::open("/dev/urandom")
        .map_err(|e| format!("failed to open /dev/urandom: {}", e))?;
    f.read_exact(&mut buf)
        .map_err(|e| format!("failed to read random key: {}", e))?;
    Ok(buf)
}

pub fn write_secret_file(path: &Path, content: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| format!("creating {}: {}", parent.display(), e))?;
    }
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, content).map_err(|e| format!("writing {}: {}", tmp.display(), e))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp, path).map_err(|e| format!("renaming {}: {}", path.display(), e))?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Pure-Rust SHA-256, HMAC-SHA256, PBKDF2-HMAC-SHA256 (first 16 bytes)
// ---------------------------------------------------------------------------

const SHA256_K: [u32; 64] = [
    0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4, 0xab1c5ed5,
    0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174,
    0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
    0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967,
    0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85,
    0xa2bfe8a1, 0xa81a664b, 0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
    0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
    0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
];

pub fn sha256(data: &[u8]) -> [u8; 32] {
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a,
        0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19,
    ];
    let bit_len = (data.len() as u64) * 8;
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[4 * i],
                chunk[4 * i + 1],
                chunk[4 * i + 2],
                chunk[4 * i + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16].wrapping_add(s0).wrapping_add(w[i - 7]).wrapping_add(s1);
        }
        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(SHA256_K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[4 * i..4 * i + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let h = sha256(key);
        k_block[..32].copy_from_slice(&h);
    } else {
        k_block[..key.len()].copy_from_slice(key);
    }
    let mut ipad = Vec::with_capacity(64 + msg.len());
    for b in k_block {
        ipad.push(b ^ 0x36);
    }
    ipad.extend_from_slice(msg);
    let inner = sha256(&ipad);

    let mut opad = Vec::with_capacity(64 + 32);
    for b in k_block {
        opad.push(b ^ 0x5c);
    }
    opad.extend_from_slice(&inner);
    sha256(&opad)
}

/// PBKDF2-HMAC-SHA256 returning the first 16 bytes (block 1 only since 16 <= 32).
pub fn pbkdf2_hmac_sha256_16(password: &[u8], salt: &[u8], iterations: u32) -> [u8; 16] {
    let mut salt_block = Vec::with_capacity(salt.len() + 4);
    salt_block.extend_from_slice(salt);
    salt_block.extend_from_slice(&1u32.to_be_bytes());

    let mut u = hmac_sha256(password, &salt_block);
    let mut acc = u;
    for _ in 1..iterations {
        u = hmac_sha256(password, &u);
        for i in 0..32 {
            acc[i] ^= u[i];
        }
    }
    let mut out = [0u8; 16];
    out.copy_from_slice(&acc[..16]);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pbkdf2_matches_rfc6070_sha256_vector() {
        // Test vector: password="password", salt="salt", c=1 ->
        // 120fb6cffcf8b32c43e7225256c4f837 (first 16 bytes of 32-byte DK)
        let dk = pbkdf2_hmac_sha256_16(b"password", b"salt", 1);
        assert_eq!(format_hex_key(&dk), "120fb6cffcf8b32c43e7225256c4f837");
        // c=2 -> ae4d0c95af6b46d32d0adff928f06dd0
        let dk2 = pbkdf2_hmac_sha256_16(b"password", b"salt", 2);
        assert_eq!(format_hex_key(&dk2), "ae4d0c95af6b46d32d0adff928f06dd0");
    }

    #[test]
    fn fingerprint_mismatch_blocks_push_until_confirmed() {
        let dir = std::env::temp_dir().join(format!("w2m_seclink_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let k1 = "00112233445566778899aabbccddeeff";
        let k2 = "ffeeddccbbaa99887766554433221100";

        let m1 = SecurityManager::new(Some(dir.clone()), Some(k1), false, None);
        assert!(m1.active_key().is_some());

        // Restart with a different key: must enter FingerprintMismatch and NOT return active_key.
        let mut m2 = SecurityManager::new(Some(dir.clone()), Some(k2), false, None);
        assert!(m2.active_key().is_none());
        assert!(matches!(m2.state, SecurityState::FingerprintMismatch { .. }));

        // Explicit confirmation activates k2 and updates state/network_key.fp.
        assert!(m2.confirm_overwrite().unwrap().is_some());
        assert!(m2.active_key().is_some());

        // Invalid config key enters InvalidConfig and returns None.
        let m3 = SecurityManager::new(Some(dir.clone()), Some("not-a-valid-key"), false, None);
        assert!(m3.active_key().is_none());
        assert!(matches!(m3.state, SecurityState::InvalidConfig { .. }));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
