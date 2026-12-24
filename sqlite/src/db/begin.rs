use crate::{
    conn::{control, link},
    db::wait,
};
use dope_fiber::mutex;
use std::{marker, pin, task};

pub trait Mode {
    const CONTROL: control::Control;
}

/// each statement takes the lock that it needs
pub enum Deferred {}

/// the lock of the one writer at once, others go on reading
pub enum Immediate {}

/// and in a rollback journal nobody reads meanwhile
pub enum Exclusive {}

impl Mode for Deferred {
    const CONTROL: control::Control = control::Control::Begin;
}

impl Mode for Immediate {
    const CONTROL: control::Control = control::Control::Immediate;
}

impl Mode for Exclusive {
    const CONTROL: control::Control = control::Control::Exclusive;
}

/// a transaction before its beginning takes one lock at most
///
/// ```compile_fail,E0599
/// fn both<S>(db: sqlite::Database<S>) {
///     let _ = db.begin().immediate().exclusive();
/// }
/// ```
#[must_use = "a transaction begins when it is awaited"]
pub struct Begin<S, M> {
    lock: mutex::Lock<Box<link::Link>>,
    wait: wait::Wait,
    mode: marker::PhantomData<fn() -> (S, M)>,
}

impl<S, M> Begin<S, M> {
    pub(super) const fn new(lock: mutex::Lock<Box<link::Link>>, wait: wait::Wait) -> Self {
        Self {
            lock,
            wait,
            mode: marker::PhantomData,
        }
    }
}

impl<S> Begin<S, Deferred> {
    pub fn immediate(self) -> Begin<S, Immediate> {
        Begin::new(self.lock, self.wait)
    }

    pub fn exclusive(self) -> Begin<S, Exclusive> {
        Begin::new(self.lock, self.wait)
    }
}

impl<S, M: Mode> dope_fiber::Op for Begin<S, M> {
    type Output = Result<crate::Transaction<S>, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        use std::task::ready;
        let this = self.get_mut();
        let mut link = ready!(this.wait.lock(&mut this.lock, turn))?;
        link.tx.undo()?;
        match link.tx.control(M::CONTROL) {
            Err(crate::Error::Busy) => this.wait.pause(turn),
            Err(error) => task::Poll::Ready(Err(error)),
            Ok(()) => task::Poll::Ready(Ok(crate::Transaction::new(&link))),
        }
    }
}
