mod active;
mod command;
mod policy;
mod query;
mod rows;
mod start;
mod tx;

use crate::{api, catalogs};
use api::stmt::{access::Access, target::Target};
use o3::mem;
use std::ops;

pub(crate) use active::Active;
pub(crate) use command::Command;
pub(crate) use policy::single::Single;
pub use query::Query;
pub(crate) use rows::Rows;
pub(crate) use start::Start;
pub(crate) use tx::Tx;

pub(crate) trait Columns<T> {
    fn columns<const CURRENT: bool, P>(
        _: &api::stmt::Bound<'_, '_, P>,
    ) -> Result<(), crate::Error> {
        Ok(())
    }
}

pub(crate) trait Mode<'query>: Sized {
    type State;
    type Output;
    type Break: policy::Break<Self::Output>;

    fn start(self, config: &crate::config::Config) -> Result<Self::State, crate::Error>;
    fn row<P, A: Access>(
        active: &mut Active<'_, '_, '_, P, A>,
        state: &mut Self::State,
    ) -> Result<ops::ControlFlow<Self::Break>, crate::Error>;
    fn done(state: Self::State) -> Result<Self::Output, crate::Error>;
}

type Lease<'query, 'connection, 'd, P, A> =
    mem::Lease<Active<'query, 'connection, 'd, P, A>, mem::lease::Open>;

#[must_use = "a SQLite request does nothing unless it is driven"]
pub(crate) enum Execute<
    'query,
    'connection: 'query,
    'd: 'connection,
    I: catalogs::Catalog,
    P,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
> {
    Start((Start<'query, 'connection, 'd, I>, P, T, M)),
    Active(Lease<'query, 'connection, 'd, P, T::Access>, M::State),
    Done,
}

impl<'query, 'connection: 'query, 'd: 'connection, I, P, T, M>
    Execute<'query, 'connection, 'd, I, P, T, M>
where
    I: catalogs::Catalog,
    P: api::Bind,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
{
    pub(crate) const fn new(
        start: Start<'query, 'connection, 'd, I>,
        target: T,
        params: P,
        factory: M,
    ) -> Self {
        Self::Start((start, params, target, factory))
    }
}

mod raw {
    use super::{Access, Columns, Execute, Mode, Target, policy::Break as _};
    use crate::{api, catalogs};
    use dope_fiber::{abi, context};
    use o3::mem;
    use std::{mem::MaybeUninit, ops::ControlFlow, ptr, task};

    enum End<B> {
        Done,
        Break(B),
        Rejected(crate::Error),
        Failed(crate::Error),
    }

    impl<'query, 'd, I, P, T, M> abi::Fiber<'d> for Execute<'query, '_, 'd, I, P, T, M>
    where
        I: catalogs::Catalog,
        P: api::Bind,
        T: Target<I>,
        M: Mode<'query> + Columns<T>,
    {
        type Output = Result<<T::Access as Access>::Output<M::Output>, crate::Error>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
            let (this, mut context) = call.into_parts();
            let this = this.get_mut();
            let _scope;
            let mut fresh_lease = MaybeUninit::uninit();
            let mut fresh_state = MaybeUninit::uninit();
            let (active, state, first) = match this {
                Self::Start(input) => {
                    _scope = input.0.work.heap.enter();
                    let cleaned = task::ready!(input.0.poll(context.as_mut()));
                    // SAFETY: the exclusive match identifies the whole movable payload.
                    // Install Done before using it or running any user or native cleanup.
                    let (start, params, target, factory) = unsafe {
                        let input = ptr::read(input);
                        ptr::write(this, Self::Done);
                        input
                    };
                    let mut active = start.prepare(cleaned, params, target)?;
                    let state = match <M as Columns<T>>::columns::<false, _>(&active.bound) {
                        Ok(()) => factory.start(active.config()),
                        Err(error) => Err(error),
                    };
                    let state = match state {
                        Ok(state) => state,
                        Err(error) => {
                            active.guard.reject(
                                active.bound.prepared(),
                                active.transaction,
                                &active.access,
                            );
                            return task::Poll::Ready(Err(error));
                        }
                    };
                    let lease = fresh_lease.write(mem::Lease::open(active, ()));
                    (lease.parts_mut().0, fresh_state.write(state), Some(Ok(())))
                }
                Self::Active(lease, state) => {
                    let active = lease.parts_mut().0;
                    // Only pre-row contention parks the native retry slot. A scheduler
                    // yield follows a consumed row whose live native shape is already checked.
                    let first = if active.waiting() {
                        Some(task::ready!(active.poll_retry(context.as_mut())))
                    } else {
                        None
                    };
                    _scope = active.guard.work().heap.enter();
                    (active, state, first)
                }
                Self::Done => return task::Poll::Pending,
            };
            let end = 'ended: {
                'suspend: {
                    let mut step = match first {
                        Some(resumed) => {
                            if let Err(error) = resumed {
                                break 'ended End::Failed(error);
                            }
                            let step = match active.step::<true>(context.as_mut()) {
                                task::Poll::Ready(Ok(step)) => step,
                                task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                                task::Poll::Pending => break 'suspend,
                            };
                            if let Err(error) = <M as Columns<T>>::columns::<true, _>(&active.bound)
                            {
                                break 'ended End::Rejected(error);
                            }
                            step
                        }
                        None => match active.step::<false>(context.as_mut()) {
                            task::Poll::Ready(Ok(step)) => step,
                            task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                            task::Poll::Pending => break 'suspend,
                        },
                    };
                    while matches!(step, api::stmt::Step::Row) {
                        match M::row(active, state) {
                            Ok(ControlFlow::Break(output)) => break 'ended End::Break(output),
                            Err(error) => break 'ended End::Rejected(error),
                            Ok(ControlFlow::Continue(())) => {}
                        }
                        let context::Continue::Permit(_permit) = context.as_ref().try_continue()
                        else {
                            break 'suspend;
                        };
                        step = match active.step::<false>(context.as_mut()) {
                            task::Poll::Ready(Ok(step)) => step,
                            task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                            task::Poll::Pending => break 'suspend,
                        };
                    }
                    break 'ended End::Done;
                }
                if matches!(this, Self::Done) {
                    // SAFETY: only the consumed Start owns local fields to park in its Done slot.
                    unsafe {
                        let lease = fresh_lease.assume_init();
                        let state = fresh_state.assume_init();
                        ptr::write(this, Self::Active(lease, state));
                    }
                }
                return task::Poll::Pending;
            };
            let active = ptr::from_mut(active);
            let state = ptr::from_mut(state);
            let mode;
            let _retry;
            let guard;
            let access;
            let transaction;
            let mut bound;
            // SAFETY: the local slots or the parked lease exclusively own these fields.
            // The local slots have no destructor. Read each live field once.
            unsafe {
                mode = ptr::read(state);
                _retry = ptr::read(&raw const (*active).retry);
                guard = ptr::read(&raw const (*active).guard);
                access = ptr::read(&raw const (*active).access);
                transaction = (*active).transaction;
                bound = ptr::read(&raw const (*active).bound);
                if matches!(this, Self::Active(..)) {
                    // SAFETY: these addresses belong to the exclusively polled suspended variant.
                    // The lease item is unit. Replace the arm before running any destructor.
                    ptr::write(this, Self::Done);
                }
            }
            let result = match end {
                End::Done => M::done(mode),
                End::Break(output) => Ok(output.complete()),
                End::Rejected(error) => Err(error),
                End::Failed(error) => {
                    if !matches!(error, crate::Error::WorkExhausted) {
                        bound.prepared().clear_for(&access);
                        return task::Poll::Ready(Err(error));
                    }
                    Err(error)
                }
            };
            task::Poll::Ready(match result {
                Ok(value) => {
                    let work = guard.work();
                    if let Err(fault) = bound.prepared().reset(&access, transaction, work) {
                        return task::Poll::Ready(Err(fault.charged(work).error()));
                    }
                    Ok(access.complete(&guard, value))
                }
                Err(error) => {
                    guard.reject(bound.prepared(), transaction, &access);
                    Err(error)
                }
            })
        }
    }
}

impl<'query, I, P, T, M> Unpin for Execute<'query, '_, '_, I, P, T, M>
where
    I: catalogs::Catalog,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
{
}
