use crate::{
    api::{self, task::Phase},
    port::{
        self, Instance,
        ready::targets::Route,
        replies::{self, ReplyFailure},
    },
    reply::Error,
};
use cartel_core::reply::{self, usage::Counted};
use dope::core::executor::task::{context::Context, wait};
use o3::mem::slot;
use std::{
    marker::PhantomData,
    mem::{ManuallyDrop, MaybeUninit},
    pin::Pin,
    task::{Poll, ready},
};

type Terminal<'p, 'd, const N: usize> = reply::raw::Receiver<
    &'p reply::raw::Arena<'d, crate::ReplyRow<'d>, Counted, ReplyFailure<'d>, replies::Tag<'d>>,
    N,
>;
type Request<'p, 'd, D, B, M, G, A, const N: usize> =
    Storage<port::raw::Transfer<'p, 'd, D, B, M, G, N>, A>;

/// Phase-tagged request storage. Failed owns the error. Encoded and Receiving own the matching
/// transfer field and the companion `A`. Only this module changes the phase.
pub(in crate::api::task) struct Storage<T, A = ()> {
    phase: Phase,
    value: Values<T>,
    armed: MaybeUninit<A>,
}

union Values<T> {
    active: ManuallyDrop<T>,
    failed: crate::Error,
}

/// Exclusive loan of a storage observed in its Receiving phase.
pub(in crate::api::task) struct Active<'s, S>(&'s mut S);

type Lent<'s, 'd, T, const ID: u8> = Poll<Result<(Active<'s, T>, bool), Option<Error<'d, ID>>>>;

impl<T, A> Storage<T, A> {
    pub(in crate::api::task) fn failed(error: crate::Error) -> Self {
        Self {
            phase: Phase::Failed,
            value: Values { failed: error },
            armed: MaybeUninit::uninit(),
        }
    }

    pub(in crate::api::task) fn phase(&self) -> Phase {
        self.phase
    }

    pub(in crate::api::task) fn unavailable(&mut self) -> crate::Error {
        if matches!(self.phase, Phase::Failed) {
            self.phase = Phase::Empty;
            // SAFETY: Failed owns the initialized error field.
            unsafe { self.value.failed }
        } else {
            crate::Error::Closed
        }
    }

    /// # Safety
    /// The phase is Encoded or Receiving.
    pub(super) unsafe fn armed(&self) -> &A {
        unsafe { self.armed.assume_init_ref() }
    }

    /// # Safety
    /// The phase is Receiving.
    pub(super) unsafe fn active(&mut self) -> Active<'_, Self> {
        Active(self)
    }

    pub(super) fn received(&mut self) -> Option<Active<'_, Self>> {
        matches!(self.phase, Phase::Receiving).then(|| Active(self))
    }
}

impl<'p, 'd, D, B, M: port::raw::Mode<'p, 'd, N>, G: Copy, A, const N: usize>
    Request<'p, 'd, D, B, M, G, A, N>
{
    pub(in crate::api::task) fn encoded(target: D, frame: B, mode: M, armed: A) -> Self {
        Self {
            phase: Phase::Encoded,
            value: Values {
                active: ManuallyDrop::new(port::raw::Transfer {
                    encoded: ManuallyDrop::new((target, frame, mode)),
                }),
            },
            armed: MaybeUninit::new(armed),
        }
    }

    /// Lends the receiving phase and whether `due` observed it expired. A due encoded request is
    /// cancelled with no error; a pending admission retains its frame in this slot.
    pub(in crate::api::task) fn admit<'target, I: Instance, const ID: u8>(
        &mut self,
        port: &'p port::Port<'d, I, ID>,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
        due: impl FnOnce(&A, &mut Context<'_, 'd>) -> bool,
    ) -> Lent<'_, 'd, Self, ID>
    where
        'p: 'target,
        D: Route<'d, ID>,
        B: api::Wire<'d>,
        G: port::raw::Start<'p, 'd, ID, I::Policy, D>,
    {
        if !matches!(self.phase, Phase::Encoded | Phase::Receiving) {
            return Poll::Ready(Err(Some(self.unavailable().into())));
        }
        // SAFETY: Encoded and Receiving own their initialized companion.
        let late = due(unsafe { self.armed() }, cx);
        if matches!(self.phase, Phase::Receiving) {
            return Poll::Ready(Ok((Active(self), late)));
        }
        let failure = if late {
            waiter.unregister();
            None
        } else {
            // SAFETY: Encoded owns the frame, and no field loan survives registration.
            let active = unsafe { &mut *self.value.active };
            match ready!(unsafe { port::raw::register(port, active, cx, waiter) }) {
                Ok(()) => {
                    self.phase = Phase::Receiving;
                    return Poll::Ready(Ok((Active(self), false)));
                }
                Err(error) => Some(error),
            }
        };
        self.end();
        Poll::Ready(Err(failure))
    }

    /// Leaves any live phase. Receiving transfers its fields, and the terminal stays in place.
    pub(in crate::api::task) fn end(
        &mut self,
    ) -> Option<(G, M::Observer, slot::Occupied<'_, Terminal<'p, 'd, N>>, A)> {
        match self.phase {
            Phase::Receiving => Some(Active(self).take()),
            Phase::Encoded => {
                self.phase = Phase::Empty;
                // SAFETY: Encoded owned the frame, mode and companion. Empty relinquishes each once.
                unsafe {
                    ManuallyDrop::drop(&mut (*self.value.active).encoded);
                    self.armed.assume_init_drop();
                }
                None
            }
            _ => None,
        }
    }
}

impl<'s, 'p, 'd, D, B, M: port::raw::Mode<'p, 'd, N>, G: Copy, A, const N: usize>
    Active<'s, Request<'p, 'd, D, B, M, G, A, N>>
{
    pub(in crate::api::task) fn parts(
        &mut self,
    ) -> (&mut port::raw::Receiving<'p, 'd, G, M::Observer, N>, &A) {
        let (value, armed) = (&mut self.0.value, &self.0.armed);
        // SAFETY: Receiving owns the installed registration and its initialized companion.
        unsafe { (&mut *(*value.active).receiving, armed.assume_init_ref()) }
    }

    /// Ends the phase and transfers every field it owned. The terminal stays in place.
    pub(in crate::api::task) fn take(
        self,
    ) -> (G, M::Observer, slot::Occupied<'s, Terminal<'p, 'd, N>>, A) {
        self.0.phase = Phase::Empty;
        // SAFETY: Receiving owned these fields. Empty relinquishes each exactly once.
        unsafe {
            let (target, observer, terminal) = (*(*self.0.value.active).receiving).take();
            (target, observer, terminal, self.0.armed.assume_init_read())
        }
    }
}

impl<'p, 'd, D, B, X: port::raw::Read<'p, 'd>, G, A>
    Active<'_, Request<'p, 'd, D, B, PhantomData<fn() -> X>, G, A, 0>>
{
    pub(super) fn read<const ID: u8>(
        self,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<X::Output, Error<'d, ID>>> {
        // SAFETY: Receiving registered exactly X's shape and owns the terminal until Ready.
        // Ready retired it, so the companion leaves with the phase.
        unsafe {
            let terminal = &mut (*(*self.0.value.active).receiving).terminal;
            let result = ready!(X::read(terminal, cx));
            self.0.phase = Phase::Empty;
            self.0.armed.assume_init_drop();
            Poll::Ready(result)
        }
    }
}
