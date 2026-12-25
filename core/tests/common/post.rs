use cartel_core::feed;
use dope_fiber::{ask, time};
use dope_manifold::{desk, io::layer};
use std::fmt;

/// the channels of these tests, every second one is a pattern
pub const NAMES: [&str; 4] = ["a", "b", "c", "d"];

/// the message `number`, which says that it has so many bytes
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Post {
    pub name: usize,
    pub number: usize,
    pub size: usize,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    Miss(desk::Miss),
    Dns(dope_dns::Fault),
    Tls(layer::Fault),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<layer::Fault> for Fault {
    fn from(fault: layer::Fault) -> Self {
        Self::Tls(fault)
    }
}

impl From<dope_dns::Fault> for Fault {
    fn from(fault: dope_dns::Fault) -> Self {
        Self::Dns(fault)
    }
}

#[derive(Debug, Eq, PartialEq)]
pub enum Error {
    Fault(Fault),
    Full(ask::Full),
    Late(time::Elapsed),
    Gap(feed::Gap<usize>),
}

impl From<Fault> for Error {
    fn from(fault: Fault) -> Self {
        Self::Fault(fault)
    }
}

impl From<ask::Full> for Error {
    fn from(full: ask::Full) -> Self {
        Self::Full(full)
    }
}

impl From<time::Elapsed> for Error {
    fn from(late: time::Elapsed) -> Self {
        Self::Late(late)
    }
}

impl From<feed::Gap<usize>> for Error {
    fn from(gap: feed::Gap<usize>) -> Self {
        Self::Gap(gap)
    }
}

impl feed::Post for Post {
    type Login = ();
    type Fault = Fault;
    type Report = usize;
    type Error = Error;
    type Text = [u8];
    type View<'l> = Self;
    type Owned = Self;
    const RETRY: desk::Retry = {
        use dope::timer::Span;
        desk::Retry::new(Span::ms(100), Span::ms(1_000))
    };

    fn name(&self) -> (bool, &[u8]) {
        (self.name % 2 == 1, NAMES[self.name].as_bytes())
    }

    fn size(&self) -> usize {
        self.size
    }

    fn view(&self) -> Self {
        *self
    }

    fn to_owned(view: Self) -> Self {
        view
    }
}

impl Post {
    /// the name of the channel at this place
    pub fn at(at: usize) -> feed::Name<[u8]> {
        let text = NAMES[at].as_bytes();
        if at % 2 == 1 {
            feed::Name::pattern(text)
        } else {
            feed::Name::channel(text)
        }
    }

    /// the place of a channel by its letter
    pub fn place(letter: u8) -> usize {
        let place = NAMES.iter().position(|name| name.as_bytes() == [letter]);
        place.expect("a channel of these tests")
    }
}
