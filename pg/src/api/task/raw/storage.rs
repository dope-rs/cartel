use crate::{
    api::{self, task::Mode},
    port::{self, Instance, ready::targets::Route, replies::groups::Collector},
    reply::Error,
};
use dope::{
    core::{
        driver::{route::KeyTag, schedule::clock::timer},
        executor::task::{context::Context, wait},
    },
    manifold::{client::conn, network::conn::egress::NonEmpty},
};
use o3::{base::cell::region, depot::arena::pool};
use std::{
    marker::PhantomData,
    mem::ManuallyDrop,
    pin::Pin,
    task::{Poll, ready},
};

type Entry<'p, 'd, const ID: u8> = port::raw::Receiving<
    'p,
    'd,
    conn::Id<'d, KeyTag<ID>>,
    [pool::raw::Shared<'p, region::Value<region::Identity<'d, 1>, Collector>>; 0],
    0,
>;

pub(in crate::api::task) struct Storage<
    'p,
    'd,
    D,
    B,
    const ID: u8,
    const COPY: bool,
    const OPEN: bool,
> {
    phase: super::Phase,
    value:
        super::Values<(D, NonEmpty<B>, PhantomData<fn() -> Mode<COPY, OPEN>>), Entry<'p, 'd, ID>>,
}

pub(in crate::api::task) struct Active<'s, S>(&'s mut S);

impl<'p, 'd, D, B, const ID: u8, const COPY: bool, const OPEN: bool>
    Active<'_, Storage<'p, 'd, D, B, ID, COPY, OPEN>>
{
    pub(in crate::api::task) fn entry(&self) -> &Entry<'p, 'd, ID> {
        // SAFETY: admission lends the installed Receiving field to the observer.
        unsafe { &self.0.value.active.receiving }
    }

    pub(in crate::api::task) fn take(self) -> Entry<'p, 'd, ID> {
        self.0.phase = super::Phase::Empty;
        // SAFETY: this sole loan consumes the installed entry.
        unsafe { ManuallyDrop::take(&mut (*self.0.value.active).receiving) }
    }
}

impl<'p, 'd, D, B, const ID: u8, const COPY: bool, const OPEN: bool>
    Storage<'p, 'd, D, B, ID, COPY, OPEN>
{
    pub(in crate::api::task) fn new(target: D, result: Result<NonEmpty<B>, crate::Error>) -> Self {
        match result {
            Ok(frame) => Self {
                phase: super::Phase::Encoded,
                value: super::Values {
                    active: ManuallyDrop::new(port::raw::Transfer {
                        encoded: ManuallyDrop::new((target, frame, PhantomData)),
                    }),
                },
            },
            Err(error) => Self {
                phase: super::Phase::Failed,
                value: super::Values { failed: error },
            },
        }
    }

    pub(in crate::api::task) fn phase(&self) -> super::Phase {
        self.phase
    }

    fn drop_encoded(&mut self) {
        self.phase = super::Phase::Empty;
        // SAFETY: both callers own the Encoded phase.
        unsafe { ManuallyDrop::drop(&mut (*self.value.active).encoded) };
    }

    pub(in crate::api::task) fn take(&mut self) -> Option<Entry<'p, 'd, ID>> {
        match self.phase {
            super::Phase::Receiving => Some(Active(self).take()),
            super::Phase::Encoded => {
                self.drop_encoded();
                None
            }
            _ => None,
        }
    }

    pub(in crate::api::task) fn admit<'target, I: Instance>(
        &mut self,
        port: &'p port::Port<'d, I, ID>,
        alarm: &mut Result<Option<timer::Alarm<'d>>, timer::Exhausted>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Result<Active<'_, Self>, Error<'d, ID>>>
    where
        'p: 'target,
        D: Route<'d, ID>,
        B: api::Wire<'d>,
    {
        let error = match self.phase {
            super::Phase::Failed => {
                let error = unsafe { self.value.failed };
                self.phase = super::Phase::Empty;
                error.into()
            }
            super::Phase::Empty => crate::Error::Closed.into(),
            super::Phase::Encoded => {
                match ready!(unsafe {
                    port::raw::register::<
                        I,
                        D,
                        B,
                        PhantomData<fn() -> Mode<COPY, OPEN>>,
                        conn::Id<'d, KeyTag<ID>>,
                        ID,
                        0,
                    >(port, &mut *self.value.active, cx, waiter)
                }) {
                    Ok(()) => {
                        self.phase = super::Phase::Receiving;
                        waiter.unregister();
                        return Poll::Ready(Ok(Active(self)));
                    }
                    Err(error) => {
                        self.drop_encoded();
                        error
                    }
                }
            }
            super::Phase::Receiving => return Poll::Ready(Ok(Active(self))),
        };
        *alarm = Ok(None);
        Poll::Ready(Err(error))
    }
}
