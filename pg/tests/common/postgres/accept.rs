use crate::common::postgres::{
    Error, Frame, SELECT_ONE_IDLE, SettleError, read_empty,
    startup::{self, Stream as _},
};
use crate::common::wire::{
    checked::Database,
    queries::{DIAGNOSTIC, DUPLICATE},
};
use cartel_pg::protocol::{Number, Reason};
use dope_test::harness::peer;
use std::time::{Duration, Instant};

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

pub trait Listener<'a> {
    fn group_settle(&self) -> Result<(), SettleError>;
    fn finalizer(&self) -> Result<(), Error>;
    fn copy_recover(&self) -> Result<(), Error>;
    fn recovery(&self, idle: bool, held: bool) -> Result<(), Error>;
    fn least_loaded(&self, initial: usize) -> Result<([peer::Stream<'a>; 2], usize), Error>;
}

impl<'a> Listener<'a> for peer::TcpAcceptor<'a> {
    fn group_settle(&self) -> Result<(), SettleError> {
        let stream = self
            .accept_in(Some(Duration::from_secs(1)))
            .map_err(SettleError::Connect)?;
        stream
            .read_wait(Some(Duration::from_secs(1)))
            .map_err(Error::Io)
            .map_err(SettleError::Startup)?;
        Database::start(&stream).map_err(SettleError::Startup)?;
        read_empty(&stream, b'S').map_err(SettleError::Begin)?;
        stream
            .write_all(&Frame::batch([
                Frame::new(b'C', b"BEGIN\0"),
                Frame::new(b'Z', b"T"),
            ]))
            .map_err(Error::Io)
            .map_err(SettleError::Begin)?;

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
        read_empty(&stream, b'S').map_err(SettleError::Command)?;
        stream
            .write_all(&SELECT_ONE_IDLE)
            .map_err(Error::Io)
            .map_err(SettleError::Command)?;
        stream.read_closed().map_err(SettleError::Stop)
    }

    fn finalizer(&self) -> Result<(), Error> {
        let mut stream = self.accept_in(Some(Duration::from_secs(1)))?;
        stream.try_start(None)?;
        read_empty(&stream, b'S')?;
        stream.write_all(&Frame::batch([
            Frame::new(b'C', b"BEGIN\0"),
            Frame::new(b'Z', b"T"),
        ]))?;
        read_empty(&stream, b'S')?;
        stream.write_all(&Frame::batch([
            Frame::new(b'E', b"SERROR\0VERROR\0C23505\0Mfinish rejected\0\0"),
            Frame::new(b'A', b"\0\0\0\x01finalizer\0failed\0"),
        ]))?;
        stream.read_closed()?;

        let mut stream = self.accept_in(Some(Duration::from_secs(1)))?;
        stream.try_start(None)?;
        read_empty(&stream, b'S')?;
        stream.write_all(&SELECT_ONE_IDLE)?;
        stream.read_closed()
    }

    fn copy_recover(&self) -> Result<(), Error> {
        let mut stream = self.accept_in(Some(Duration::from_secs(1)))?;
        stream.try_start(None)?;
        for _ in 0..3 {
            read_empty(&stream, b'd')?;
            let rejected = Frame::batch([
                Frame::new(b'E', b"SERROR\0C42P01\0Mmissing copy relation\0\0"),
                Frame::new(b'A', b"\0\0\0\x01copy\0rejected\0"),
            ]);
            stream.write_all(&rejected)?;
            stream.read_closed()?;
            stream = self.accept_in(Some(Duration::from_secs(1)))?;
            stream.try_start(None)?;
            read_empty(&stream, b'S')?;
            stream.write_all(&SELECT_ONE_IDLE)?;
        }
        stream.read_closed()
    }

    fn recovery(&self, idle: bool, held: bool) -> Result<(), Error> {
        let mut first = self.accept_in(Some(Duration::from_secs(1)))?;
        first.try_start(None)?;
        if idle {
            first.write_all(startup::IDLE)?;
            first.read_closed()?;
        } else {
            read_empty(&first, b'S')?;
        }
        let first = if held {
            first.write_all(&Frame::new(b'E', b"SERROR\0C23505\0Mheld response\0\0").encode())?;
            first.write_all(startup::IDLE)?;
            drop(first);
            None
        } else {
            Some(first)
        };
        let mut next = self.accept_in(Some(Duration::from_secs(1)))?;
        next.try_start(None)?;
        if idle || held {
            next.write_all(&Frame::new(b'A', b"\0\0\0\x02replacement\0ready\0").encode())?;
        } else if let Some(first) = &first {
            let _ = first
                .write_all(&Frame::new(b'E', b"SERROR\0CXX000\0Mstale generation\0\0").encode());
            let _ = first.write_all(startup::IDLE);
        }
        next.recover()
    }

    fn least_loaded(&self, initial: usize) -> Result<([peer::Stream<'a>; 2], usize), Error> {
        let mut first = self.accept_in(Some(Duration::from_secs(1)))?;
        first.try_start(None)?;
        for _ in 0..initial {
            read_empty(&first, b'S')?;
        }

        let mut second = self.accept_in(Some(Duration::from_secs(1)))?;
        second.try_start(None)?;
        read_empty(&second, b'S')?;
        let done = usize::from(initial == 3);
        if done != 0 {
            first.write_all(&SELECT_ONE_IDLE)?;
        }

        let mut sockets = [first, second];
        for socket in &sockets {
            socket.read_wait(Some(Duration::from_millis(20)))?;
        }
        let started = Instant::now();
        let last = 'selection: loop {
            for (index, socket) in sockets.iter_mut().enumerate() {
                match socket.peek(&mut [0_u8; 1]) {
                    Ok(0) => return Err(Error::Io(peer::Error::UnexpectedEof)),
                    Ok(_) => {
                        socket.read_wait(Some(Duration::from_secs(1)))?;
                        read_empty(socket, b'S')?;
                        break 'selection index;
                    }
                    Err(error)
                        if (matches!(error, peer::Error::TimedOut)
                            || matches!(error, peer::Error::Syscall(error) if error.is_block()))
                            && started.elapsed() < Duration::from_secs(1) => {}
                    Err(error) => return Err(Error::Io(error)),
                }
            }
        };
        let mut counts = [initial - done, 1];
        counts[last] += 1;
        for (socket, count) in sockets.iter_mut().zip(counts) {
            for _ in 0..count {
                socket.write_all(&SELECT_ONE_IDLE)?;
            }
            socket.read_wait(Some(Duration::from_secs(1)))?;
        }
        Ok((sockets, last))
    }
}
