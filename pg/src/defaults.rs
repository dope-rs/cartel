use cartel_core::defaults;
use dope::timer;
use dope_manifold::desk;
use o3::proof::width;
use std::num;

pub const PORT: num::NonZeroU16 = <num::NonZeroU16 as width::Given<5432>>::GIVEN;
pub const SSL: crate::SslMode = crate::SslMode::Prefer;
pub const BINDING: crate::ChannelBinding = crate::ChannelBinding::Prefer;
/// the largest answer of a read in bytes, unless `most` says another
pub const ANSWER: u32 = 64 << 10;
/// questions that one fiber has open at a time
pub const PLACES: usize = 8;
/// questions under way on one connection
pub const FLIGHT: usize = 8;
/// a question that takes longer goes alone from then on
pub const SLOW: timer::Span = timer::Span::ms(100);
/// how long the first look at the server may take
pub const BOOT: timer::Span = timer::Span::ms(5_000);
/// `lock_timeout` while the statements are prepared
pub const LOCK: timer::Span = timer::Span::ms(1_000);
/// SCRAM keys computed at a time
pub const LOGINS: usize = 4;
/// SCRAM keys kept
pub const KEYS: usize = 2;
pub const EACH: num::NonZeroU32 = defaults::EACH;
pub const PATIENCE: timer::Span = defaults::PATIENCE;
pub const RETRY: desk::Retry = defaults::RETRY;
pub const WINDOW: usize = defaults::WINDOW;
pub const QUESTION: usize = defaults::QUESTION;
pub const WRITTEN: u32 = defaults::WRITTEN;
pub const BACKLOG: u32 = defaults::BACKLOG;
