use crate::common::{
    postgres::{Error, Frame, Notification, read_empty},
    wire::queries::DIAGNOSTIC,
};
use dope::{
    core::{driver::route::KeyTag, executor::task::Fiber},
    manifold::network::{listener::conn, wire::Identity},
};
use dope_fiber::net::{Io, error::read::Read};
use dope_test::harness::peer;
use std::{convert::Infallible, time::Duration};

pub const AUTHENTICATED: &[u8] = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
pub const IDLE: &[u8] = b"Z\0\0\0\x05I";
const SELECT_ONE: &[u8] = b"C\0\0\0\x0dSELECT 1\0";

pub enum Request {
    Startup,
    Sync,
}

#[derive(Debug)]
pub enum ReadError {
    Receive(Read<Infallible>),
    Eof,
    EmptyChunk,
    InvalidLength(u32),
    NonemptySync(u32),
    Trailing(usize),
}

impl Request {
    pub fn try_read<'io, 'scope, 'w, 'd: 'w>(
        self,
        io: &'io mut Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>,
    ) -> impl Fiber<'d, Output = Result<(), ReadError>> + 'io {
        dope_fiber::fiber!('d => async move {
            let startup = matches!(self, Self::Startup);
            let mut header = [0; 5];
            let mut filled = usize::from(startup);
            let mut remaining = 0;
            loop {
                let chunk = io.read().await
                    .map_err(|error| ReadError::Receive(error.map_ref(|wire| *wire.causes().0)))?
                    .ok_or(ReadError::Eof)?;
                let mut bytes = chunk.as_ref();
                if bytes.is_empty() {
                    return Err(ReadError::EmptyChunk);
                }
                while !bytes.is_empty() {
                    if filled < header.len() {
                        let count = (header.len() - filled).min(bytes.len());
                        header[filled..filled + count].copy_from_slice(&bytes[..count]);
                        filled += count;
                        bytes = &bytes[count..];
                        if filled < header.len() {
                            continue;
                        }
                        let [tag, a, b, c, d] = header;
                        let length = u32::from_be_bytes([a, b, c, d]);
                        remaining = length.checked_sub(4)
                            .ok_or(ReadError::InvalidLength(length))? as usize;
                        if tag == b'S' && remaining != 0 {
                            return Err(ReadError::NonemptySync(length));
                        }
                    }
                    let consumed = remaining.min(bytes.len());
                    remaining -= consumed;
                    bytes = &bytes[consumed..];
                    if remaining == 0 {
                        if startup || header[0] == b'S' {
                            return if bytes.is_empty() {
                                Ok(())
                            } else {
                                Err(ReadError::Trailing(bytes.len()))
                            };
                        }
                        filled = 0;
                    }
                }
            }
        })
    }
}

pub trait Stream {
    fn prepare(&self) -> Result<(), peer::Error>;
    fn try_start(&mut self, key: Option<(i32, i32)>) -> Result<(), Error>;
    fn frame(&self) -> Result<(u8, Vec<u8>), Error>;
    fn tagged(&self, expected: u8) -> Result<Vec<u8>, Error>;
    fn recover(&self) -> Result<(), Error>;
    fn read_closed(&self) -> Result<(), Error>;
    fn reject(&self) -> Result<(), Error>;
    fn notify(&self, cases: &[Notification<'_>]) -> Result<(), peer::Error>;
    fn notify_batch(&self, cases: &[Notification<'_>]) -> Result<(), Error>;
}

impl Stream for peer::Stream<'_> {
    fn prepare(&self) -> Result<(), peer::Error> {
        self.set_nodelay(true)?;
        self.read_wait(Some(Duration::from_secs(1)))
    }

    fn frame(&self) -> Result<(u8, Vec<u8>), Error> {
        let mut tag = [0];
        self.read_exact(&mut tag)?;
        Ok((tag[0], read(self)?))
    }

    fn tagged(&self, expected: u8) -> Result<Vec<u8>, Error> {
        let mut tag = [0];
        self.read_exact(&mut tag)?;
        if tag != [expected] {
            return Err(Error::UnexpectedRequest);
        }
        read(self)
    }

    fn try_start(&mut self, key: Option<(i32, i32)>) -> Result<(), Error> {
        self.prepare()?;
        read(self)?;

        self.write_all(&Frame::new(b'R', &0_u32.to_be_bytes()).encode())?;
        if let Some((pid, secret)) = key {
            let mut bytes = [0_u8; 8];
            bytes[..4].copy_from_slice(&pid.to_be_bytes());
            bytes[4..].copy_from_slice(&secret.to_be_bytes());
            self.write_all(&Frame::new(b'K', &bytes).encode())?;
        }
        self.write_all(IDLE)?;

        let mut sync = [0_u8; 5];
        self.read_exact(&mut sync)?;
        if sync != [b'S', 0, 0, 0, 4] {
            return Err(Error::UnexpectedRequest);
        }
        self.write_all(IDLE)?;
        Ok(())
    }

    fn recover(&self) -> Result<(), Error> {
        read_empty(self, b'S')?;
        self.write_all(SELECT_ONE)?;
        self.write_all(IDLE).map_err(Error::Io)
    }

    fn read_closed(&self) -> Result<(), Error> {
        match self.read(&mut [0_u8; 1]) {
            Ok(0) => Ok(()),
            Err(peer::Error::Syscall(error)) if error.is_reset() => Ok(()),
            Err(error) => Err(Error::Io(error)),
            Ok(_) => Err(Error::UnexpectedRequest),
        }
    }

    fn notify(&self, cases: &[Notification<'_>]) -> Result<(), peer::Error> {
        let mut packet = Vec::new();
        for &(pid, channel, payload) in cases {
            let length = 6 + channel.len() + payload.len();
            packet.clear();
            packet.reserve(5 + length);
            packet.extend_from_slice(&Frame::header(b'A', length));
            packet.extend_from_slice(&pid.to_be_bytes());
            packet.extend_from_slice(channel.as_bytes());
            packet.push(0);
            packet.extend_from_slice(payload.as_bytes());
            packet.push(0);
            self.write_all(&packet)?;
        }
        Ok(())
    }

    fn notify_batch(&self, cases: &[Notification<'_>]) -> Result<(), Error> {
        read_empty(self, b'S')?;
        self.write_all(b"1\0\0\0\x04")?;
        self.write_all(b"2\0\0\0\x04")?;
        self.notify(cases)?;
        self.write_all(SELECT_ONE)?;
        self.write_all(IDLE)?;
        Ok(())
    }

    fn reject(&self) -> Result<(), Error> {
        read(self)?;
        self.write_all(&Frame::new(b'E', DIAGNOSTIC).encode())?;
        self.read_closed()
    }
}

pub(crate) fn read(stream: &peer::Stream<'_>) -> Result<Vec<u8>, Error> {
    let mut length = [0_u8; 4];
    stream.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length);
    let mut startup =
        vec![0_u8; length.checked_sub(4).ok_or(Error::InvalidLength(length))? as usize];
    stream.read_exact(&mut startup)?;
    Ok(startup)
}
