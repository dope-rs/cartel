use crate::login;
use dope_tls::{
    aws_lc_rs::{constant_time, error},
    crypto,
};
use o3::{data::bytes::write, proof::range, store::slot};
use std::num;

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

pub(super) struct Seed {
    pub(super) first: zeroize::Zeroizing<[u8; 32]>,
    pub(super) count: range::Fitted<num::NonZeroU32, range::Between<4096, 100_000>>,
}

impl PartialEq for Seed {
    fn eq(&self, other: &Self) -> bool {
        self.count == other.count.get()
            && constant_time::verify_slices_are_equal(self.first.as_slice(), other.first.as_slice())
                .is_ok()
    }
}

impl Seed {
    pub(super) fn read(
        key: &crypto::Key,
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
        let count = range::Fitted::try_new(n).map_err(|_limit| login::Fault::Rounds(n))?;
        extra(parts)?;
        let mut slot = crypto::Slot::EMPTY;
        let mut mac = key.start(&mut slot);
        mac.update(salt);
        let mut first = zeroize::Zeroizing::new([0; 32]);
        mac.first(&mut first);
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

pub(super) struct Scram {
    pub(super) seed: Seed,
    pub(super) rounds: crypto::Rounds,
    pub(super) client: zeroize::Zeroizing<[u8; 32]>,
    pub(super) keys: Option<[crypto::Key; 2]>,
}

impl Scram {
    pub(super) fn new(seed: Seed) -> Self {
        Self {
            rounds: crypto::Rounds::new(&seed.first, seed.count),
            seed,
            client: zeroize::Zeroizing::new([0; 32]),
            keys: None,
        }
    }

    pub(super) fn derive<'a>(
        mac: &crypto::Method,
        hash: &crypto::Sha256,
        salted: &[u8; 32],
        client: &mut zeroize::Zeroizing<[u8; 32]>,
        place: slot::Vacant<'a, [crypto::Key; 2]>,
    ) -> Result<&'a [crypto::Key; 2], error::Unspecified> {
        let mut server = zeroize::Zeroizing::new([0; 32]);
        mac.try_sign(
            salted,
            [(b"Client Key", client), (b"Server Key", &mut server)],
        )?;
        let mut stored = zeroize::Zeroizing::new([0; 32]);
        hash.write(**client, &mut stored);
        mac.install(place, [&*stored, &*server])
    }

    pub(super) fn send(
        [stored, server]: &[crypto::Key; 2],
        client: &[u8; 32],
        (bind, data): (&[u8], &[u8]),
        end: usize,
        out: &mut write::Window<'_>,
    ) -> Result<zeroize::Zeroizing<[u8; 32]>, login::Fault> {
        use crate::login::proof::FIRST;
        use std::iter::zip;
        let nonce = &data[FIRST + 1..][..end];
        let mut slot = crypto::Slot::EMPTY;
        let mut proof = zeroize::Zeroizing::new([0; 32]);
        let mut tag = zeroize::Zeroizing::new([0; 32]);
        for (key, dest) in [(stored, &mut proof), (server, &mut tag)] {
            let mut mac = key.start(&mut slot);
            mac.update(data);
            mac.update(bind);
            mac.update(nonce);
            mac.finish(dest);
        }
        for (byte, key) in zip(proof.iter_mut(), client) {
            *byte ^= key;
        }
        use o3::data::bytes::write::{Phrase as _, Scribe as _};
        let answer = o3::data::bytes::text::Base64::<true>(proof.as_slice());
        let text = (&bind[1..], (nonce, (b",p=", answer)));
        let size = (4 + text.size() as u32).to_be_bytes();
        out.put((b"p", (size, text)))?;
        Ok(tag)
    }
}

pub(super) fn verify(tag: &[u8; 32], data: &[u8]) -> Result<(), login::Fault> {
    let mut parts = data.split(|&b| b == b',');
    let answer = parts.next();
    extra(parts)?;
    match answer {
        Some([b'v', b'=', signed @ ..]) => {
            let mut bytes = zeroize::Zeroizing::new([0; 32]);
            let sign = o3::data::bytes::text::Base64::decode(signed, &mut *bytes)
                .map_err(|_bad| login::Fault::Broken(login::Part::Sign))?;
            if sign.len() != tag.len() {
                return Err(login::Fault::Broken(login::Part::Sign));
            }
            constant_time::verify_slices_are_equal(tag, sign).map_err(|_wrong| login::Fault::Signer)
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
