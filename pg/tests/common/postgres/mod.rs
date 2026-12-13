use dope_fiber::task::{Fiber, Task, context::PollCall};
use dope_test::harness::peer;
use hmac::digest;
use startup::Stream as _;
use std::{str::Utf8Error, task::Poll};
pub mod accept;
mod frame;
pub use frame::Frame;
pub mod group;
pub mod notice;
pub mod retire;
pub mod startup;

type Notification<'a> = (u32, &'a str, &'a str);

pub static SELECT_ONE_IDLE: [u8; 20] = *b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05I";

#[pin_project::pin_project]
pub struct PendingGroup<F> {
    #[pin]
    task: Task<F>,
    admitted: bool,
}

impl<F> PendingGroup<F> {
    pub fn new(group: F) -> Self {
        Self {
            task: Task::new(group),
            admitted: false,
        }
    }
}

impl<'d, F: Fiber<'d>> Fiber<'d> for PendingGroup<F> {
    type Output = ();

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<()> {
        let (this, mut admit) = call.into_admit();
        let this = this.project();
        let ctx = if *this.admitted {
            let ctx = admit.context();
            if ctx.work().remaining() == 0 {
                return Poll::Ready(());
            }
            ctx
        } else {
            let (result, ctx) = admit.poll(this.task);
            assert!(result.is_pending(), "group pending at cancellation");
            *this.admitted = true;
            ctx
        };
        ctx.wake();
        Poll::Pending
    }
}

#[derive(Debug)]
pub enum Error {
    Io(peer::Error),
    InvalidLength(u32),
    Utf8(Utf8Error),
    Key(digest::InvalidLength),
    Base64(base64::DecodeError),
    NonemptyFrame,
    UnexpectedRequest,
}

impl From<peer::Error> for Error {
    fn from(error: peer::Error) -> Self {
        Self::Io(error)
    }
}

#[derive(Debug)]
pub enum SettleError {
    Connect(peer::Error),
    Startup(Error),
    Begin(Error),
    Group(Error),
    Close(Error),
    Reconnect(peer::Error),
    Restart(Error),
    Command(Error),
    Stop(Error),
}

pub(crate) fn read_empty(strm: &peer::Stream<'_>, expected: u8) -> Result<(), Error> {
    loop {
        let (tag, body) = strm.frame()?;
        if tag == expected {
            if !body.is_empty() {
                return Err(Error::NonemptyFrame);
            }
            return Ok(());
        }
    }
}
