use crate::common::postgres::{Error, Frame, startup, startup::Stream as _};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use dope_test::harness::peer;
use hmac::{Hmac, KeyInit as _, Mac as _};
use sha2::{Digest as _, Sha256};
use std::{array, str, time::Duration};

pub const CONNECTIONS: usize = 16;

pub const ROUNDS: u32 = 32_768;

pub const SALT: &[u8] = b"queue-admission-proof012345678901234567890123456789012345678";

pub const PASSWORDS: [(&str, Option<&str>, usize); 9] = [
    (
        "\u{301}\u{316}|password-password-password-password-password-password-password-\u{2168}|A\u{315}\u{305}\u{301}|A\u{315}\u{300}|B\u{315}\u{300}|\u{1100}\u{1161}\u{11a8}|\u{ad}",
        Some(
            "\u{316}\u{301}|password-password-password-password-password-password-password-IX|A\u{305}\u{301}\u{315}|\u{c0}\u{315}|B\u{300}\u{315}|\u{ac01}|",
        ),
        21,
    ),
    ("B\u{315}\u{300}", Some("B\u{300}\u{315}"), 9),
    ("\u{ad}", None, 15),
    ("A\u{0340}", None, 21),
    ("\u{1d2c}", None, 21),
    ("\u{ff11}\u{05d0}", None, 9),
    ("\u{05d0}\u{ff11}", None, 15),
    ("\u{05d0}\u{1885}\u{ff11}\u{05d0}", None, 21),
    (
        "\u{05d0}\u{2800}\u{ff11}\u{05d0}",
        Some("\u{05d0}\u{2800}1\u{05d0}"),
        21,
    ),
];

pub struct Message<'a>(pub u32, pub &'a str);

impl Message<'_> {
    const OFFER: &[u8] = b"R\0\0\0\x17\0\0\0\x0aSCRAM-SHA-256\0\0";

    fn write(self, socket: &peer::Stream<'_>) -> Result<(), peer::Error> {
        let header = Frame::header(b'R', 4 + self.1.len());
        let code = self.0.to_be_bytes();
        socket.write_all(&[header.as_slice(), &code, self.1.as_bytes()].concat())
    }

    pub fn reject(self, socket: &peer::Stream<'_>) -> Result<(), Error> {
        socket.prepare()?;
        startup::read(socket)?;
        socket.write_all(Self::OFFER)?;
        let frame = socket.tagged(b'p')?;
        let (_, nonce) = first(&frame)?;
        Message(self.0, &self.1.replace("{nonce}", nonce)).write(socket)?;
        socket.read_closed()
    }
}

fn first(frame: &[u8]) -> Result<(&str, &str), Error> {
    let (size, body) = frame
        .strip_prefix(b"SCRAM-SHA-256\0")
        .and_then(<[u8]>::split_first_chunk::<4>)
        .ok_or(Error::UnexpectedRequest)?;
    let size = u32::from_be_bytes(*size);
    if size as usize != body.len() {
        return Err(Error::InvalidLength(size));
    }
    let body = str::from_utf8(body).map_err(Error::Utf8)?;
    let bare = body.strip_prefix("n,,").ok_or(Error::UnexpectedRequest)?;
    let nonce = bare.strip_prefix("n=,r=").ok_or(Error::UnexpectedRequest)?;
    Ok((bare, nonce))
}

fn sign(key: &[u8], value: &[u8]) -> Result<[u8; 32], Error> {
    let mac = Hmac::<Sha256>::new_from_slice(key).map_err(Error::Key)?;
    Ok(mac.chain_update(value).finalize().into_bytes().into())
}

pub struct Scram<'a> {
    pub password: &'a [u8],
    pub salt: &'a [u8],
    pub rounds: u32,
    pub valid: bool,
}

impl Scram<'_> {
    pub fn serve(self, listener: &mut peer::TcpAcceptor<'_>, count: usize) -> Result<(), Error> {
        let rounds = self.rounds;
        let timeout = Duration::from_secs(10);
        let mut peers = Vec::with_capacity(count);
        for _ in 0..count {
            let socket = listener.accept_in(Some(timeout))?;
            socket.set_nodelay(true)?;
            socket.read_wait(Some(timeout))?;
            socket.write_wait(Some(timeout))?;
            assert!(startup::read(&socket)?.starts_with(&196608_u32.to_be_bytes()));
            socket.write_all(Message::OFFER)?;
            peers.push(socket);
        }
        let mut messages = Vec::with_capacity(count);
        for (index, socket) in peers.iter().enumerate() {
            let frame = socket.tagged(b'p')?;
            let (bare, nonce) = first(&frame)?;
            let shorter = (index + 1).saturating_sub(CONNECTIONS / 2);
            let salt = &self.salt[..self.salt.len() - shorter];
            let server = format!("r={nonce}server,s={},i={rounds}", STANDARD.encode(salt));
            messages.push((bare.to_owned(), server, salt));
        }
        for (socket, (_, first, _)) in peers.iter().zip(&messages) {
            socket.write_all(b"N\0\0\0\x1aSNOTICE\0C00000\0Mauth\0\0")?;
            Message(11, first).write(socket)?;
        }
        let mut sockets = peers.iter();
        for group in messages.chunk_by(|left, right| left.2.len() == right.2.len()) {
            let mut salted = [0; 32];
            pbkdf2::pbkdf2_hmac::<Sha256>(self.password, group[0].2, rounds, &mut salted);
            let client = sign(&salted, b"Client Key")?;
            let stored = Sha256::digest(client.as_slice());
            let server = sign(&salted, b"Server Key")?;
            for ((first, offer, _), socket) in group.iter().zip(sockets.by_ref()) {
                let body = socket.tagged(b'p')?;
                let reply = str::from_utf8(&body).map_err(Error::Utf8)?;
                let (bare, proof) = reply.rsplit_once(",p=").ok_or(Error::UnexpectedRequest)?;
                assert_eq!(bare.strip_prefix("c=biws,"), offer.split(',').next());
                let message = format!("{first},{offer},{bare}");
                let mask = sign(&stored, message.as_bytes())?;
                let expected: [u8; 32] = array::from_fn(|i| client[i] ^ mask[i]);
                assert_eq!(STANDARD.decode(proof).map_err(Error::Base64)?, expected);
                let mut verifier = sign(&server, message.as_bytes())?;
                if !self.valid {
                    verifier[0] ^= 1;
                }
                let reply = format!("v={}", STANDARD.encode(verifier.as_slice()));
                Message(12, &reply).write(socket)?;
                if !self.valid {
                    continue;
                }
                socket.write_all(startup::AUTH_OK)?;
                socket.write_all(startup::IDLE)?;
                if !socket.tagged(b'S')?.is_empty() {
                    return Err(Error::NonemptyFrame);
                }
                socket.write_all(startup::IDLE)?;
            }
        }
        for peer in peers {
            peer.read_closed()?;
        }
        Ok(())
    }
}

pub const REJECTED: [(u32, &str, &str); 12] = [
    (
        11,
        "r",
        "ServerFirst(AttributeTruncated { offset: Offset(0), actual: Length(1) })",
    ),
    (
        11,
        "r=a,s=Zg==,i=4x",
        "ServerFirst(Iteration { error: Invalid { offset: Offset(14), byte: 120 } })",
    ),
    (
        11,
        "r=a,s=Zg==,i=0x",
        "ServerFirst(Iteration { error: LeadingZero { offset: Offset(13) } })",
    ),
    (
        11,
        "r=a,s=Zg==,i=4096,",
        "ServerFirst(TrailingComma { offset: Offset(17) })",
    ),
    (11, "m=x", "ServerFirst(Extension { offset: Offset(0) })"),
    (
        11,
        "m=x,",
        "ServerFirst(TrailingComma { offset: Offset(3) })",
    ),
    (
        11,
        "r=a,s=Zg==,i=4096,X=a,x=b,X=c",
        "ServerFirst(DuplicateAttribute { name: 88, offset: Offset(26) })",
    ),
    (
        11,
        "r={nonce}server,s=QUJD!A==,i=4096",
        "ServerFirstBase64(InvalidByte { index: 4, byte: 33 })",
    ),
    (
        11,
        "r={nonce}server,s=QUJDZ,i=4096",
        "ServerFirstBase64(InvalidLength(5))",
    ),
    (
        11,
        "r={nonce}server,s=QUJDZh==,i=4096",
        "ServerFirstBase64(InvalidLastSymbol { offset: 5, symbol: 104, symbol_value: 33 })",
    ),
    (
        11,
        "r={nonce}server,s=QUJDZg=,i=4096",
        "ServerFirstBase64(InvalidPadding)",
    ),
    (12, "e=invalid-proof", "Protocol(FinalState)"),
];
