use crate::login;
use dope_tls::{
    aws_lc_rs,
    rustls::pki_types::{self, alg_id},
};

const NONE: &[u8] = b"p\0\0\0\x36SCRAM-SHA-256\0\0\0\0\x20n,,";
const COULD: &[u8] = b"p\0\0\0\x36SCRAM-SHA-256\0\0\0\0\x20y,,";
const PLUS: &[u8] = b"p\0\0\0\x50SCRAM-SHA-256-PLUS\0\0\0\0\x35p=tls-server-end-point,,";

/// md5WithRSA, sha1WithRSA, ecdsa-with-SHA1: RFC 5929 takes SHA-256 for these
const WEAK: [&[u8]; 3] = [
    b"\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x01\x04\x05\x00",
    b"\x06\x09\x2a\x86\x48\x86\xf7\x0d\x01\x01\x05\x05\x00",
    b"\x06\x07\x2a\x86\x48\xce\x3d\x04\x01",
];

const HASHES: [(
    pki_types::AlgorithmIdentifier,
    &aws_lc_rs::digest::Algorithm,
); 9] = [
    (alg_id::ECDSA_SHA256, &aws_lc_rs::digest::SHA256),
    (alg_id::ECDSA_SHA384, &aws_lc_rs::digest::SHA384),
    (alg_id::ECDSA_SHA512, &aws_lc_rs::digest::SHA512),
    (alg_id::RSA_PKCS1_SHA256, &aws_lc_rs::digest::SHA256),
    (alg_id::RSA_PKCS1_SHA384, &aws_lc_rs::digest::SHA384),
    (alg_id::RSA_PKCS1_SHA512, &aws_lc_rs::digest::SHA512),
    (alg_id::RSA_PSS_SHA256, &aws_lc_rs::digest::SHA256),
    (alg_id::RSA_PSS_SHA384, &aws_lc_rs::digest::SHA384),
    (alg_id::RSA_PSS_SHA512, &aws_lc_rs::digest::SHA512),
];

pub(crate) struct Bind {
    pub(super) head: &'static [u8],
    pub(super) text: Vec<u8>,
}

fn part(der: &[u8]) -> Option<(&[u8], &[u8])> {
    let (&[_, size], rest) = der.split_first_chunk()?;
    let (size, rest) = match size {
        ..=0x7f => (usize::from(size), rest),
        0x81 => {
            let (&size, rest) = rest.split_first()?;
            (usize::from(size), rest)
        }
        0x82 => {
            let (&size, rest) = rest.split_first_chunk()?;
            (usize::from(u16::from_be_bytes(size)), rest)
        }
        _ => return None,
    };
    rest.split_at_checked(size)
}

fn signer(leaf: &[u8]) -> Option<&'static aws_lc_rs::digest::Algorithm> {
    let kind = part(part(part(leaf)?.0)?.1)?.0;
    if WEAK.contains(&kind) {
        return Some(&aws_lc_rs::digest::SHA256);
    }
    let (_, hash) = HASHES.iter().find(|pair| pair.0.as_ref() == kind)?;
    Some(*hash)
}

impl Bind {
    pub(crate) fn choose(
        mode: crate::ChannelBinding,
        leaf: Option<&[u8]>,
        offers: &[u8],
    ) -> Result<Self, login::Fault> {
        use crate::login::scram::offer;
        let (is_plain, is_plus) = offer(offers)?;
        let leaf = match mode {
            crate::ChannelBinding::Disable => None,
            _ => leaf,
        };
        match leaf {
            Some(leaf) if is_plus => {
                use dope_tls::aws_lc_rs::digest;
                let hash = signer(leaf).ok_or(login::Fault::Leaf)?;
                Ok(Self::new(PLUS, 24, digest::digest(hash, leaf).as_ref()))
            }
            _ if mode == crate::ChannelBinding::Require => Err(login::Fault::Binding),
            _ if !is_plain => Err(login::Fault::Method),
            Some(_) => Ok(Self::new(COULD, 3, &[])),
            None => Ok(Self::new(NONE, 3, &[])),
        }
    }

    fn new(head: &'static [u8], flag: usize, hash: &[u8]) -> Self {
        use o3::data::bytes::{text::Base64, write::Scribe as _};
        let data = [&head[head.len() - flag..], hash].concat();
        let mut text = Vec::new();
        let Ok(()) = text.put((b",c=", (Base64::<true>(&data), b",")));
        Self { head, text }
    }
}
