use std::{
    marker::PhantomData,
    pin::Pin,
    time::{Duration, Instant},
};

use dope::{
    core::{driver::route::KeyTag, executor::task::Fiber},
    manifold::network::{
        listener::conn,
        wire::{Identity, terminal},
    },
};
use dope_fiber::net::{Io, error::read::Read};
use dope_test::harness::{
    GUARD,
    peer::{self, Stream},
};

pub const PASSWORD: &[u8] = b"*2\r\n$4\r\nAUTH\r\n$6\r\nsecret\r\n";

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, C, L> {
    #[pin]
    #[app]
    connector: C,
    #[pin]
    #[app]
    listener: L,
    #[dispatcher(state)]
    scope: PhantomData<&'d ()>,
}

impl<'d, C, L> App<'d, C, L> {
    pub fn new(client: C, listener: L) -> Self {
        Self {
            connector: client,
            listener,
            scope: PhantomData,
        }
    }

    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

pub struct Request<'a>(pub &'a [u8]);

impl<'a> Request<'a> {
    pub fn try_read<'io, 'scope, 'w, 'd: 'w>(
        mut self,
        io: &'io mut Io<'scope, 'w, 'd, Identity, conn::Id<'d, KeyTag<1>>>,
    ) -> impl Fiber<'d, Output = Result<(), Read<terminal::Error<'w, Identity>>>> + 'io
    where
        'a: 'io,
    {
        dope_fiber::fiber!('d => async move {
            while !self.0.is_empty() {
                let Some(chunk) = io.read().await? else { break };
                let actual = chunk.as_ref();
                assert!(!actual.is_empty());
                assert!(actual.len() <= self.0.len(), "unexpected trailing command");
                let (prefix, remaining) = self.0.split_at(actual.len());
                assert_eq!(actual, prefix);
                self.0 = remaining;
            }
            assert!(self.0.is_empty(), "peer closed with {} request bytes missing", self.0.len());
            Ok(())
        })
    }

    pub fn first<'s, 'p>(
        self,
        sockets: [&'s Stream<'p>; 2],
        received: &mut [u8],
    ) -> Result<[&'s Stream<'p>; 2], peer::Error> {
        for socket in sockets {
            socket.read_wait(Some(Duration::from_millis(1)))?;
        }
        let [left, right] = sockets;
        let started = Instant::now();
        loop {
            for (socket, other) in [(left, right), (right, left)] {
                match socket.read(&mut received[..1]) {
                    Ok(0) => return Err(peer::Error::UnexpectedEof),
                    Ok(_) => {
                        socket.read_wait(Some(GUARD))?;
                        socket.read_exact(&mut received[1..])?;
                        assert_eq!(received, self.0);
                        return Ok([socket, other]);
                    }
                    Err(peer::Error::TimedOut) => {}
                    Err(error) => return Err(error),
                }
            }
            if started.elapsed() >= GUARD {
                return Err(peer::Error::TimedOut);
            }
        }
    }
}
