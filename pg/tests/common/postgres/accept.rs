use crate::common::postgres::{
    Error, Frame, SELECT_ONE_IDLE, SettleError, read_empty,
    retire::BEGUN,
    startup::{self, Stream as _},
};
use crate::common::wire::{
    checked::Database,
    queries::{DIAGNOSTIC, DUPLICATE},
};
use cartel_pg::protocol::{Number, Reason};
use dope_test::harness::{GUARD, peer};
use std::time::Duration;

#[derive(Debug)]
pub enum Rejection<'a> {
    Protocol(Reason),
    Debug(&'a str),
}

pub const REPLIES: [(Frame<'static>, Option<Rejection<'static>>); 14] = [
    (Frame::new(b'E', DIAGNOSTIC), None),
    (
        Frame::new(b'E', DIAGNOSTIC.split_at(b"Slocalized\0".len()).1),
        None,
    ),
    (
        Frame::new(b'E', b"Cinvalid\0\0"),
        Some(Rejection::Protocol(Reason::DiagnosticSeverity)),
    ),
    (
        Frame::new(b'E', b"V\0SERROR\0Cinvalid\0\0"),
        Some(Rejection::Protocol(Reason::DiagnosticSeverity)),
    ),
    (
        Frame::new(b'E', b"SERROR\0\0"),
        Some(Rejection::Debug(
            "DiagnosticSqlstateLength { actual: Length(0) }",
        )),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0\0"),
        Some(Rejection::Protocol(Reason::DiagnosticMessage)),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Mduplicate\0P1\0P\0\0"),
        Some(Rejection::Protocol(Reason::DuplicateDiagnostic {
            kind: b'P',
        })),
    ),
    (
        Frame::new(b'E', DUPLICATE),
        Some(Rejection::Protocol(Reason::DuplicateDiagnostic {
            kind: b'C',
        })),
    ),
    (
        Frame::new(b'D', b"\0\x01\0\0\0\x011"),
        Some(Rejection::Protocol(Reason::CommandData)),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Mempty\0P\0\0"),
        Some(Rejection::Protocol(Reason::DiagnosticPosition {
            kind: b'P',
            error: Number::Empty,
        })),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Mzero\0p0\0\0"),
        Some(Rejection::Protocol(Reason::DiagnosticPosition {
            kind: b'p',
            error: Number::Zero,
        })),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Mdigit\0L12x\0\0"),
        Some(Rejection::Debug(
            "DiagnosticPosition { kind: 76, error: Invalid { offset: Offset(2), byte: 120 } }",
        )),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Maddition\0P4294967296\0\0"),
        Some(Rejection::Debug(
            "DiagnosticPosition { kind: 80, error: Overflow { offset: Offset(9), byte: 54 } }",
        )),
    ),
    (
        Frame::new(b'E', b"SERROR\0C23505\0Mmultiplication\0p4294967300\0\0"),
        Some(Rejection::Debug(
            "DiagnosticPosition { kind: 112, error: Overflow { offset: Offset(9), byte: 48 } }",
        )),
    ),
];

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Recovery {
    Idle,
    Held,
    Command,
    Stream,
}

pub trait Listener<'a> {
    fn prepared(&self, timeout: Option<Duration>) -> Result<peer::Stream<'a>, Error>;
    fn try_start(
        &self,
        timeout: Option<Duration>,
        key: Option<(i32, i32)>,
    ) -> Result<peer::Stream<'a>, Error>;
    fn session(&self) -> Result<peer::Stream<'a>, Error>;
    fn group_settle(&self) -> Result<(), SettleError>;
    fn finalizer(&self) -> Result<(), Error>;
    fn recovery(&self, case: Recovery) -> Result<(), Error>;
    fn least_loaded(&self, initial: usize, selected: usize) -> Result<(), Error>;
}

impl<'a> Listener<'a> for peer::TcpAcceptor<'a> {
    fn prepared(&self, timeout: Option<Duration>) -> Result<peer::Stream<'a>, Error> {
        let stream = self.accept_in(timeout)?;
        stream.prepare()?;
        Ok(stream)
    }

    fn try_start(
        &self,
        timeout: Option<Duration>,
        key: Option<(i32, i32)>,
    ) -> Result<peer::Stream<'a>, Error> {
        let stream = self.prepared(timeout)?;
        startup::read(&stream)?;
        if let Some((pid, secret)) = key {
            stream.write_all(startup::AUTH_OK)?;
            let bytes = [pid.to_be_bytes(), secret.to_be_bytes()];
            stream.write_all(&Frame::new(b'K', bytes.as_flattened()).encode())?;
            stream.write_all(startup::IDLE)?;
        } else {
            stream.write_all(startup::AUTHENTICATED)?;
        }
        let mut sync = [0; 5];
        stream.read_exact(&mut sync)?;
        if sync != [b'S', 0, 0, 0, 4] {
            return Err(Error::UnexpectedRequest);
        }
        stream.write_all(startup::IDLE)?;
        Ok(stream)
    }

    fn session(&self) -> Result<peer::Stream<'a>, Error> {
        let stream = self.try_start(None, None)?;
        stream.read_wait(Some(GUARD))?;
        Ok(stream)
    }

    fn group_settle(&self) -> Result<(), SettleError> {
        let stream = self
            .accept_in(Some(Duration::from_secs(1)))
            .map_err(SettleError::Connect)?;
        stream
            .read_wait(Some(Duration::from_secs(1)))
            .map_err(Error::Io)
            .map_err(SettleError::Startup)?;
        Database::start(&stream).map_err(SettleError::Startup)?;
        stream.sync(BEGUN).map_err(SettleError::Begin)?;

        read_empty(&stream, b'S').map_err(SettleError::Group)?;
        stream
            .write_all(&Frame::batch([
                Frame::new(b'E', b"SERROR\0VERROR\0C23505\0Mgroup failure\0\0"),
                Frame::new(b'Z', b"E"),
            ]))
            .map_err(Error::Io)
            .map_err(SettleError::Group)?;
        stream.read_closed().map_err(SettleError::Close)?;

        let stream = self
            .accept_in(Some(Duration::from_secs(1)))
            .map_err(SettleError::Reconnect)?;
        stream
            .read_wait(Some(Duration::from_secs(1)))
            .map_err(Error::Io)
            .map_err(SettleError::Restart)?;
        Database::start(&stream).map_err(SettleError::Restart)?;
        stream.recover().map_err(SettleError::Command)?;
        stream.read_closed().map_err(SettleError::Stop)
    }

    fn finalizer(&self) -> Result<(), Error> {
        let stream = self.try_start(Some(Duration::from_secs(1)), None)?;
        stream.sync(BEGUN)?;
        read_empty(&stream, b'S')?;
        stream.write_all(&Frame::batch([
            Frame::new(b'E', b"SERROR\0VERROR\0C23505\0Mfinish rejected\0\0"),
            Frame::new(b'A', b"\0\0\0\x01finalizer\0failed\0"),
        ]))?;
        stream.read_closed()?;

        let stream = self.try_start(Some(Duration::from_secs(1)), None)?;
        stream.recover()?;
        stream.read_closed()
    }

    fn recovery(&self, case: Recovery) -> Result<(), Error> {
        fn start<'p>(
            peer: &peer::TcpAcceptor<'p>,
            case: Recovery,
        ) -> Result<peer::Stream<'p>, Error> {
            let timeout = Some(Duration::from_secs(1));
            if case != Recovery::Stream {
                return peer.try_start(timeout, None);
            }
            let socket = peer.prepared(timeout)?;
            Database::start(&socket)?;
            Ok(socket)
        }
        let first = start(self, case)?;
        if case == Recovery::Idle {
            first.write_all(startup::IDLE)?;
            first.read_closed()?;
        } else {
            read_empty(&first, b'S')?;
        }
        if case == Recovery::Held {
            first.write_all(&Frame::new(b'E', b"SERROR\0C23505\0Mheld response\0\0").encode())?;
            first.write_all(startup::IDLE)?;
            drop(first);
        } else if case != Recovery::Idle {
            let next = start(self, case)?;
            let _ = first
                .write_all(&Frame::new(b'E', b"SERROR\0CXX000\0Mstale generation\0\0").encode());
            let _ = first.write_all(startup::IDLE);
            return next.recover();
        }
        let next = start(self, case)?;
        next.notify(&[(2, "replacement", "ready")])?;
        next.recover()
    }

    fn least_loaded(&self, initial: usize, selected: usize) -> Result<(), Error> {
        let first = self.try_start(Some(Duration::from_secs(1)), None)?;
        for _ in 0..initial {
            read_empty(&first, b'S')?;
        }

        let second = self.try_start(Some(Duration::from_secs(1)), None)?;
        read_empty(&second, b'S')?;
        let done = usize::from(initial == 3);
        if done != 0 {
            first.write_all(&SELECT_ONE_IDLE)?;
        }

        let sockets = [first, second];
        read_empty(&sockets[selected], b'S')?;
        for (index, tail) in [(1 - selected, 0), (selected, 1)] {
            for _ in 0..[initial - done, 1][index] + tail {
                sockets[index].write_all(&SELECT_ONE_IDLE)?;
            }
        }
        sockets.iter().try_for_each(startup::Stream::read_closed)
    }
}
