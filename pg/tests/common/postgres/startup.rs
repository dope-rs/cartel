use crate::common::{
    Probe as _,
    external::runtime::Operation,
    postgres::{Error, Frame, Notification, read_empty},
};
use cartel_pg::reply;
use dope::{
    core::{BranchError, driver::route::KeyTag},
    manifold::network::{listener::conn, wire::Identity},
};
use dope_fiber::{
    net::{
        Io,
        error::{Write, read::Read},
        server::{Handle, accept},
    },
    session::Drive,
    task::{Fiber, Join},
};
use dope_test::{harness::peer, turn};
use std::{convert::Infallible, time::Duration};

pub const AUTHENTICATED: &[u8] = b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I";
pub const IDLE: &[u8] = b"Z\0\0\0\x05I";
pub(crate) const AUTH_OK: &[u8] = AUTHENTICATED.split_at(AUTHENTICATED.len() - IDLE.len()).0;

type Socket<'scope, 'w, 'd> = Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>;

type ReplyError<'d> = BranchError<ReadError, Write<'d>>;
type HandshakeError<'d> = BranchError<accept::Error<'d>, ReplyError<'d>>;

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
    #[track_caller]
    pub fn try_exchange<'d, T>(
        runtime: &mut impl Drive<'d>,
        io: &mut Socket<'_, '_, 'd>,
        request: impl Fiber<'d, Output = Result<T, reply::Error<'d>>>,
        response: &'d [u8],
    ) -> Result<T, BranchError<turn::Run, Operation>> {
        let send = Self::Sync.try_reply(io, response);
        let (reply, sent) = turn::TEST
            .try_run(runtime, Join::new(request, send))
            .map_err(BranchError::First)?;
        assert!(sent.is_ok(), "peer exchange");
        reply.map_err(|error| BranchError::Second(Operation::from(error)))
    }

    pub fn try_accept<'scope, 'w, 'd: 'w>(
        peer: Handle<'scope, 'w, 'd, Identity, KeyTag<1>>,
        catalog: &'d [u8],
    ) -> impl Fiber<'d, Output = Result<Socket<'scope, 'w, 'd>, HandshakeError<'d>>> {
        dope_fiber::fiber!('d => async move {
            let mut io = peer.accept().await.map_err(BranchError::First)?;
            Self::Startup.try_reply(&mut io, AUTHENTICATED).await.map_err(BranchError::Second)?;
            Self::Sync.try_reply(&mut io, catalog).await.map_err(BranchError::Second)?;
            Ok(io)
        })
    }

    pub(crate) fn try_reply<'io, 'scope, 'w, 'd: 'w>(
        self,
        io: &'io mut Socket<'scope, 'w, 'd>,
        response: &'d [u8],
    ) -> impl Fiber<'d, Output = Result<(), ReplyError<'d>>> + 'io {
        dope_fiber::fiber!('d => async move {
            self.try_read(io).await.map_err(BranchError::First)?;
            io.write_all(response).await.map_err(BranchError::Second)
        })
    }

    pub fn try_read<'io, 'scope, 'w, 'd: 'w>(
        self,
        io: &'io mut Socket<'scope, 'w, 'd>,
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
    fn frame(&self) -> Result<(u8, Vec<u8>), Error>;
    fn tagged(&self, expected: u8) -> Result<Vec<u8>, Error>;
    fn sync(&self, response: &[u8]) -> Result<(), Error>;
    fn recover(&self) -> Result<(), Error>;
    fn read_closed(&self) -> Result<(), Error>;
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

    fn sync(&self, response: &[u8]) -> Result<(), Error> {
        read_empty(self, b'S')?;
        self.write_all(response).map_err(Error::Io)
    }

    fn recover(&self) -> Result<(), Error> {
        self.sync(&super::SELECT_ONE_IDLE)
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
        self.write_all(&super::SELECT_ONE_IDLE).map_err(Error::Io)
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
