//! SCRAM-SHA-256 credentials. The CLI and the management service stretch new passwords.
//! The broker stores the salt and the two verification keys, never ClientKey.
use super::{Credential, Kind, Policy};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD as B64};
use ring::{hmac, pbkdf2};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::num::NonZeroU32;
use subtle::ConstantTimeEq;
use zeroize::Zeroizing;

pub const METHOD: &str = "SCRAM-SHA-256";
// Fixed by policy format 3. An iteration change needs a credential migration.
const ITERATIONS: NonZeroU32 = NonZeroU32::new(600_000).unwrap();

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Verifier {
    salt: [u8; 16],
    stored_key: [u8; 32],
    server_key: [u8; 32],
}

pub(super) fn canonical(value: &str) -> bool {
    stringprep::saslprep(value).is_ok_and(|normalized| normalized == value)
}

fn sign(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut out = [0; 32];
    out.copy_from_slice(hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), message).as_ref());
    out
}

impl Verifier {
    pub(super) fn derive(password: &[u8], salt: [u8; 16]) -> Result<Self> {
        let text = std::str::from_utf8(password)?;
        ensure!(
            canonical(text),
            "SCRAM password must already be in SASLprep form"
        );
        let mut salted = Zeroizing::new([0; 32]);
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            ITERATIONS,
            &salt,
            password,
            &mut *salted,
        );
        let client_key = Zeroizing::new(sign(&*salted, b"Client Key"));
        Ok(Self {
            salt,
            stored_key: Sha256::digest(client_key.as_slice()).into(),
            server_key: sign(&*salted, b"Server Key"),
        })
    }
}

/// Bound to a single authentication exchange. Never persist nonce or transcript.
pub struct Challenge {
    name: String,
    verifier: Verifier,
    header: String,
    nonce: String,
    bare: String,
    server_first: String,
}

/// Only issued after verifying the client proof. Recheck the credential under
/// the admission lock because password rotation may race the network exchange.
pub struct Verified {
    name: String,
    verifier: Verifier,
}

impl Verified {
    pub fn username(&self) -> &str {
        &self.name
    }

    pub fn matches(&self, name: &str, policy: &Policy) -> bool {
        self.name == name
            && policy.enabled(name)
            && matches!(policy.credential(name), Some(Credential(Kind::Scram(v))) if v == &self.verifier)
    }
}

fn message(input: &[u8]) -> Option<&str> {
    if input.len() > 4096 || input.contains(&0) {
        return None;
    }
    std::str::from_utf8(input).ok()
}

// Ignore optional extensions, but authenticate their exact wire representation.
// RFC 5802 reserves m= for mandatory extensions, none of which we support.
fn extensions<'a>(mut fields: impl Iterator<Item = &'a str>) -> bool {
    fields.all(|part| {
        matches!(part.as_bytes(), [key, b'=', _, ..]
        if key.is_ascii_alphabetic() && !b"mnrcp".contains(key))
    })
}

impl Policy {
    pub fn challenge(&self, first: &[u8]) -> Option<Challenge> {
        let first = message(first)?;
        // Non-PLUS SCRAM, no separate authorization identity.
        let (header, bare) = first.split_at_checked(3)?;
        if !matches!(header, "n,," | "y,,") {
            return None;
        }
        let mut fields = bare.split(',');
        let encoded = fields.next()?.strip_prefix("n=")?;
        let name = encoded.replace("=2C", ",").replace("=3D", "=");
        if name.replace('=', "=3D").replace(',', "=2C") != encoded || !self.enabled(&name) {
            return None;
        }
        let client_nonce = fields.next()?.strip_prefix("r=")?;
        if !(1..=512).contains(&client_nonce.len())
            || !client_nonce.bytes().all(|c| c.is_ascii_graphic())
            || !extensions(fields)
        {
            return None;
        }
        let Kind::Scram(verifier) = &self.credential(&name)?.0 else {
            return None;
        };
        let mut random = [0; 24];
        getrandom::fill(&mut random).ok()?;
        let nonce = format!("{client_nonce}{}", B64.encode(random));
        let server_first = format!("r={nonce},s={},i={ITERATIONS}", B64.encode(verifier.salt));
        Some(Challenge {
            name,
            verifier: verifier.clone(),
            header: header.into(),
            bare: bare.into(),
            nonce,
            server_first,
        })
    }
}

impl Challenge {
    pub fn username(&self) -> &str {
        &self.name
    }

    pub fn server_first(&self) -> &[u8] {
        self.server_first.as_bytes()
    }

    pub fn finish(self, response: &[u8]) -> Option<(Verified, Vec<u8>)> {
        let (final_bare, proof) = message(response)?.rsplit_once(",p=")?;
        let mut fields = final_bare.split(',');
        if fields.next()?.strip_prefix("c=")? != B64.encode(self.header)
            || fields.next()?.strip_prefix("r=")? != self.nonce
            || !extensions(fields)
        {
            return None;
        }
        let mut client_key = Zeroizing::new([0; 32]);
        if B64.decode_slice(proof, &mut *client_key).ok()? != 32 {
            return None;
        }
        let auth = format!("{},{},{final_bare}", self.bare, self.server_first);
        let verifier = &self.verifier;
        let signature = sign(&verifier.stored_key, auth.as_bytes());
        for (key_byte, mask) in client_key.iter_mut().zip(signature) {
            *key_byte ^= mask;
        }
        let stored: [u8; 32] = Sha256::digest(client_key.as_slice()).into();
        if !bool::from(stored.ct_eq(&verifier.stored_key)) {
            return None;
        }
        let server = sign(&verifier.server_key, auth.as_bytes());
        Some((
            Verified {
                name: self.name,
                verifier: self.verifier,
            },
            format!("v={}", B64.encode(server)).into_bytes(),
        ))
    }
}
