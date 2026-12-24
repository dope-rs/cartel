use dope_fiber::{ask, time};
use dope_manifold::desk;
use o3::data;
use std::{cell, convert, fmt, marker, num, rc};

mod ear;
mod hub;
mod inbox;
mod joined;
mod line;
mod mail;
mod next;
mod stock;
mod topic;

pub use ear::Ear;
pub use hub::Hub;
pub use inbox::Inbox;
pub use joined::Joined;
pub use line::Line;
pub use next::Next;
pub(crate) use stock::Stock;

/// a message as the database of a driver sends it
pub trait Post: Sized {
    type Login;
    type Fault: Copy + fmt::Display + From<desk::Miss>;
    type Report: Clone;
    type Error: From<Self::Fault> + From<ask::Full> + From<time::Elapsed> + From<Gap<Self::Report>>;
    type Text: Ord + ?Sized;
    type View<'l>;
    type Owned;
    const RETRY: desk::Retry;

    fn name(&self) -> (bool, &Self::Text);
    fn size(&self) -> usize;
    fn view(&self) -> Self::View<'_>;
    fn to_owned(view: Self::View<'_>) -> Self::Owned;
}

/// one message, kept once for all who hear it
pub struct Issue<P> {
    count: u64,
    size: usize,
    pub post: P,
}

impl<P: Post> Issue<P> {
    fn new(count: u64, post: P) -> Self {
        /// what a message costs beside its bytes
        const KEPT: usize = 256;
        Self {
            count,
            size: post.size() + KEPT,
            post,
        }
    }
}

/// what a listener has missed
#[derive(Debug, Eq, PartialEq)]
pub enum Gap<R> {
    Lost,
    Missed(num::NonZeroU64),
    Refused(R),
}

/// the server answers what nobody asked
#[derive(Debug, Eq, PartialEq)]
pub struct Unasked;

/// a channel, or a pattern of channels
#[derive(Debug, Eq, PartialEq)]
pub struct Name<T: ?Sized> {
    pub is_glob: bool,
    pub text: rc::Rc<T>,
}

impl<T: ?Sized> Clone for Name<T> {
    fn clone(&self) -> Self {
        Self {
            is_glob: self.is_glob,
            text: self.text.clone(),
        }
    }
}

impl<'a, T: ?Sized + 'a> Name<T>
where
    rc::Rc<T>: From<&'a T>,
{
    pub fn channel(text: &'a T) -> Self {
        Self {
            is_glob: false,
            text: text.into(),
        }
    }

    pub fn pattern(text: &'a T) -> Self {
        Self {
            is_glob: true,
            text: text.into(),
        }
    }
}

/// the next channel that the server is told to begin or to end
pub struct Word<'a, P: Post> {
    pub is_on: bool,
    hub: cell::RefMut<'a, Hub<P>>,
    at: data::line::Key<topic::Topic<P>>,
}

impl<'a, P: Post> Word<'a, P> {
    #[doc(hidden)]
    pub fn next(mut hub: cell::RefMut<'a, Hub<P>>) -> Option<Self> {
        let (at, is_on) = hub.next()?;
        Some(Self { is_on, hub, at })
    }

    pub fn name(&self) -> &Name<P::Text> {
        self.hub.name(self.at)
    }

    pub fn sent(mut self) {
        self.hub.sent(self.at, self.is_on);
    }
}

/// what the server says to such a word
pub enum Said<'a, P: Post> {
    Done {
        is_on: bool,
        name: Option<(bool, &'a P::Text)>,
    },
    Refused(P::Report),
}

type Shared<P> = rc::Rc<cell::RefCell<Hub<P>>>;

/// what a worker keeps for its listeners: the login of the connection and the hub
pub struct Own<P: Post> {
    pub login: P::Login,
    hub: Shared<P>,
}

impl<P: Post> Own<P> {
    pub fn new(login: P::Login) -> Self {
        Self {
            login,
            hub: Shared::default(),
        }
    }
}

/// the pool of the one connection on which a worker hears
pub struct Feed<P>(marker::PhantomData<P>);

impl<P: Post> desk::Pool for Feed<P> {
    type Query = Name<P::Text>;
    type Reply = Result<(), P::Report>;
    type Fault = P::Fault;
    type Pin = convert::Infallible;
    type Own = Own<P>;
    const DEPTH: usize = 64;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = P::RETRY;
    const WARM: bool = false;
    const LEAN: bool = true;
}
