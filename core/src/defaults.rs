use dope::timer;
use dope_manifold::{desk, io};
use o3::proof::width;
use std::num;

/// connections of one worker to one database
pub const EACH: num::NonZeroU32 = <num::NonZeroU32 as width::Given<4>>::GIVEN;
/// how long a connection may rest between two messages
pub const IDLE: timer::Span = timer::Span::ms(600_000);
/// how long a message may stand still that wants more bytes
pub const MESSAGE: timer::Span = timer::Span::ms(10_000);
/// how long a server may be silent before one goes on without it
pub const PATIENCE: timer::Span = timer::Span::ms(1_000);
/// the pauses between two tries to connect
pub const RETRY: desk::Retry = desk::Retry::new(timer::Span::ms(500), timer::Span::ms(30_000));
/// bytes that a connection reads at most before they are taken
pub const WINDOW: usize = 64 << 10;
/// bytes that a connection writes at most before they go out
pub const QUESTION: usize = 64 << 10;
/// the bytes that the answer of a write may always have
pub const WRITTEN: u32 = desk::REPLY;
/// bytes of messages that one listener may leave unheard
pub const BACKLOG: u32 = 1 << 20;

/// how long a connection to a database may rest, and how long one message may take
pub enum Pace {}

impl io::Pace for Pace {
    const IDLE: timer::Span = IDLE;
    const READ: timer::Span = MESSAGE;
    const WAIT: timer::Span = timer::Span::NEVER;
    const SEND: timer::Span = Self::READ;
    const SHUT: Option<timer::Span> = None;
    const UNITS: u32 = 1;
}
