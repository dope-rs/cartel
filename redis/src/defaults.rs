use cartel_core::defaults;
use dope::timer;
use dope_manifold::desk;
use o3::proof::width;
use std::num;

pub const PORT: num::NonZeroU16 = <num::NonZeroU16 as width::Given<6379>>::GIVEN;
pub const ANSWER: u32 = 256 << 10;
pub const COMMAND: usize = 512 << 20;
pub const FLIGHT: usize = 32;
pub const SILENCE: timer::Span = timer::Span::ms(1_000);
pub const MARK: timer::Span = timer::Span::ms(5_000);
/// between two lines of the log about a lane that hears
pub const AGAIN: timer::Span = timer::Span::ms(60_000);
/// the longest name of a channel
pub const NAME: usize = 4 << 10;
pub const EACH: num::NonZeroU32 = defaults::EACH;
pub const MESSAGE: timer::Span = defaults::MESSAGE;
pub const PATIENCE: timer::Span = defaults::PATIENCE;
pub const RETRY: desk::Retry = defaults::RETRY;
pub const WINDOW: usize = defaults::WINDOW;
pub const QUESTION: usize = defaults::QUESTION;
pub const WRITTEN: u32 = defaults::WRITTEN;
pub const BACKLOG: u32 = defaults::BACKLOG;
