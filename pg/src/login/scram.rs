use crate::login::{self, rounds};
use aws_lc_rs::{constant_time, hmac};
use o3::data::bytes::write;

pub(super) fn offer(data: &[u8]) -> Result<(bool, bool), login::Fault> {
    let Some(names) = data.strip_suffix(&[0, 0]) else {
        return Err(login::Fault::Broken(login::Part::Offers));
    };
    let mut found = false;
    let mut plus = false;
    for name in names.split(|&b| b == 0) {
        match name {
            b"SCRAM-SHA-256" => found = true,
            b"SCRAM-SHA-256-PLUS" => plus = true,
            _ if name.is_empty()
                || name.len() > 20
                || !name
                    .iter()
                    .all(|b| matches!(b, b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_')) =>
            {
                return Err(login::Fault::Broken(login::Part::Name));
            }
            _ => {}
        }
    }
    Ok((found, plus))
}

/// the first round over a salt, and how many there are
pub(super) struct Seed {
    first: hmac::Tag,
    count: rounds::Count,
}

impl PartialEq for Seed {
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count.get()
            && constant_time::verify_slices_are_equal(self.first.as_ref(), other.first.as_ref())
                .is_ok()
    }
}

impl Seed {
    pub(super) fn read(
        key: &hmac::Key,
        nonce: &[u8],
        data: &[u8],
    ) -> Result<(Self, usize), login::Fault> {
        use o3::proof::{
            Primal as _,
            decimal::{Canon, Entire, Parsing, Signless},
        };
        let mut parts = data.split(|&b| b == b',');
        let Some([b'r', b'=', both @ ..]) = parts.next() else {
            return Err(login::Fault::Broken(login::Part::Nonce));
        };
        let suffix = both
            .strip_prefix(nonce)
            .ok_or(login::Fault::Broken(login::Part::Prefix))?;
        if suffix.is_empty() || !suffix.iter().all(u8::is_ascii_graphic) {
            return Err(login::Fault::Broken(login::Part::Suffix));
        }
        let Some([b's', b'=', salt @ ..]) = parts.next() else {
            return Err(login::Fault::Broken(login::Part::Salt));
        };
        use crate::login::keys::MOST;
        let mut bytes = [0; MOST];
        let salt = o3::data::bytes::text::Base64::decode(salt, &mut bytes)
            .map_err(|_bad| login::Fault::Broken(login::Part::Salt))?;
        if salt.is_empty() {
            return Err(login::Fault::Broken(login::Part::Salt));
        }
        let Some([b'i', b'=', digits @ ..]) = parts.next() else {
            return Err(login::Fault::Broken(login::Part::Count));
        };
        let mut number = Parsing::<u32, Signless, Canon, Entire>::BLANK;
        number
            .read(digits)
            .map_err(|_bad| login::Fault::Broken(login::Part::Count))?;
        let n = number
            .finish()
            .map_err(|_bad| login::Fault::Broken(login::Part::Count))?;
        let count = rounds::Count::try_new(n).map_err(|_limit| login::Fault::Rounds(n))?;
        extra(parts)?;
        let mut mac = hmac::Context::with_key(key);
        mac.update(salt);
        mac.update(&1u32.to_be_bytes());
        let first = mac.sign();
        Ok((Self { first, count }, both.len() + 2))
    }
}

fn extra<'a>(parts: impl Iterator<Item = &'a [u8]>) -> Result<(), login::Fault> {
    for part in parts {
        let [name, b'=', value @ ..] = part else {
            return Err(login::Fault::Broken(login::Part::Extra));
        };
        if !name.is_ascii_alphabetic()
            || matches!(name, b'm' | b'r' | b's' | b'i' | b'v' | b'e')
            || value.is_empty()
            || value.contains(&0)
            || str::from_utf8(value).is_err()
        {
            return Err(login::Fault::Broken(login::Part::Extra));
        }
    }
    Ok(())
}

/// one derivation, and what came of it
pub(super) struct Scram {
    pub(super) seed: Seed,
    pub(super) rounds: rounds::Rounds,
    pub(super) signer: Option<Signer>,
}

impl Scram {
    pub(super) fn new(seed: Seed) -> Self {
        Self {
            rounds: rounds::Rounds::new(seed.first, seed.count),
            seed,
            signer: None,
        }
    }
}

/// the keys of RFC 5802 (3) under one salted password
pub(super) struct Signer {
    client: hmac::Tag,
    stored: hmac::Key,
    server: hmac::Key,
}

impl Signer {
    pub(super) fn new(salted: &[u8; 32]) -> Self {
        use aws_lc_rs::{
            digest::{SHA256, digest},
            hmac::{HMAC_SHA256, sign},
        };
        let salted = hmac::Key::new(HMAC_SHA256, salted);
        let client = sign(&salted, b"Client Key");
        let server = sign(&salted, b"Server Key");
        let stored = digest(&SHA256, client.as_ref());
        Self {
            client,
            stored: hmac::Key::new(HMAC_SHA256, stored.as_ref()),
            server: hmac::Key::new(HMAC_SHA256, server.as_ref()),
        }
    }

    /// writes our proof; the signature that the server owes for it
    pub(super) fn send(
        &self,
        (bind, data): (&[u8], &[u8]),
        end: usize,
        out: &mut write::Window<'_>,
    ) -> Result<hmac::Tag, login::Fault> {
        use crate::login::proof::FIRST;
        use std::iter::zip;
        let nonce = &data[FIRST + 1..][..end];
        let [ours, theirs] = [&self.stored, &self.server].map(|key| {
            let mut mac = hmac::Context::with_key(key);
            mac.update(data);
            mac.update(bind);
            mac.update(nonce);
            mac.sign()
        });
        let mut proof = [0; 32];
        for (byte, (key, sign)) in zip(&mut proof, zip(self.client.as_ref(), ours.as_ref())) {
            *byte = key ^ sign;
        }
        use o3::data::bytes::write::{Phrase as _, Scribe as _};
        let answer = o3::data::bytes::text::Base64::<true>(&proof);
        let text = (&bind[1..], (nonce, (b",p=", answer)));
        let size = (4 + text.size() as u32).to_be_bytes();
        out.put((b"p", (size, text)))?;
        Ok(theirs)
    }
}

pub(super) fn verify(tag: &hmac::Tag, data: &[u8]) -> Result<(), login::Fault> {
    let mut parts = data.split(|&b| b == b',');
    let answer = parts.next();
    extra(parts)?;
    match answer {
        Some([b'v', b'=', signed @ ..]) => {
            let mut bytes = [0; 32];
            let sign = o3::data::bytes::text::Base64::decode(signed, &mut bytes)
                .map_err(|_bad| login::Fault::Broken(login::Part::Sign))?;
            if sign.len() != tag.as_ref().len() {
                return Err(login::Fault::Broken(login::Part::Sign));
            }
            constant_time::verify_slices_are_equal(tag.as_ref(), sign)
                .map_err(|_wrong| login::Fault::Signer)
        }
        Some([b'e', b'=', reason @ ..]) => {
            const REASONS: [&str; 11] = [
                "invalid-encoding",
                "extensions-not-supported",
                "invalid-proof",
                "channel-bindings-dont-match",
                "server-does-support-channel-binding",
                "channel-binding-not-supported",
                "unsupported-channel-binding-type",
                "unknown-user",
                "invalid-username-encoding",
                "no-resources",
                "other-error",
            ];
            let reason = REASONS
                .into_iter()
                .find(|name| name.as_bytes() == reason)
                .ok_or(login::Fault::Broken(login::Part::Reason))?;
            Err(login::Fault::Refused(reason))
        }
        _ => Err(login::Fault::Broken(login::Part::Final)),
    }
}
