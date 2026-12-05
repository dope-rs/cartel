mod active;
pub(in crate::engine) mod raw;
mod rows;
mod tx;

use crate::{api, catalogs, conn, retry, sys};
use api::stmt::control::Program;
use dope_core::executor::task::{
    Fiber,
    context::{Continue, PollCall},
};
use std::{marker, mem::MaybeUninit, ptr, task};

pub use rows::{Collect, Command, First, Value};
pub(crate) use tx::Tx;

/// Dense, catalog-branded statement selector.
#[doc(hidden)]
pub struct Statement<I: catalogs::Catalog, const SLOT: usize>(marker::PhantomData<I>);

impl<I: catalogs::Catalog, const SLOT: usize> Statement<I, SLOT> {
    /// Admits this catalog slot at compile time.
    pub const fn of() -> Self {
        const { assert!(SLOT < I::STATEMENTS.len(), "statement") };
        Self(marker::PhantomData)
    }

    pub fn run<'call, 'd: 'call, O: raw::Output, const N: usize>(
        self,
        source: &'call mut impl api::Source<'d, N, Catalog = I>,
        output: O::Input,
        params: impl api::Query<Self, O::Row>,
    ) -> impl Fiber<'d, Output = Result<O::Result, crate::Error>>
    where
        I: 'd,
    {
        Task::<I, _, _, O, N>::new(source.native(), self, params, output)
    }
}

#[must_use = "a SQLite request does nothing unless it is driven"]
pub(crate) struct Task<
    'call,
    'd: 'call,
    I: catalogs::Catalog,
    P,
    C: Program<I>,
    O: raw::Output,
    const N: usize,
> {
    native: conn::Native<'call, 'd, I, N>,
    phase: Phase<P, O>,
    program: marker::PhantomData<C>,
}

enum Phase<P, O: raw::Output> {
    Input(P, O::Input),
    Active(O),
    Done,
}

impl<'call, 'd: 'call, I, P, C, O, const N: usize> Task<'call, 'd, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: raw::Output,
{
    pub(crate) fn new(
        native: conn::Native<'call, 'd, I, N>,
        _: C,
        params: P,
        input: O::Input,
    ) -> Self {
        Self {
            native,
            phase: Phase::Input(params, input),
            program: marker::PhantomData,
        }
    }
}

enum End {
    Done,
    Rejected(crate::Error),
    Failed(crate::Error),
}

impl<'call, 'd, I, P, C, O, const N: usize> Fiber<'d> for Task<'call, 'd, I, P, C, O, N>
where
    I: catalogs::Catalog,
    P: api::Query<C, O::Row>,
    C: Program<I>,
    O: raw::Output,
{
    type Output = Result<O::Result, crate::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let Self { native, phase, .. } = this.get_mut();
        let source = native.source;
        let work = &source.work;
        let config = &source.settings.config;
        let tx = native.transaction;
        let (retry, slots) = raw::execution(native);
        let scope;
        let mut fresh = MaybeUninit::uninit();
        let state;
        let stmt;
        let end = 'ended: {
            'suspend: {
                let mut step;
                'first: {
                    match phase {
                        Phase::Input(input, output) => {
                            scope = work.heap.enter();
                            let cleanup = work.cleanup(slots, config.work.cleanup);
                            // SAFETY: Input owns these unpinned values; terminal phase precedes their Drop.
                            let (params, output) = unsafe {
                                let params = ptr::read(input);
                                let output = ptr::read(output);
                                ptr::write(phase, Phase::Done);
                                (params, output)
                            };
                            cleanup?;
                            if !C::CONTROL {
                                tx.check()?;
                            }
                            if let Err(error) = work.admit(config.work.call.progress) {
                                retry.finish();
                                return task::Poll::Ready(Err(error));
                            }
                            stmt = slots.select::<C>();
                            let bound = stmt.bind(params.bindings(), config, C::PARAMETERS);
                            drop(params);
                            if let Err(error) = bound {
                                active::finish(work, retry);
                                return task::Poll::Ready(Err(error));
                            }
                            let started = match O::COLUMNS {
                                Some(expected) => stmt.check_cols::<false>(expected, C::COLUMNS),
                                None => Ok(()),
                            };
                            let started = match started {
                                Ok(()) => O::start(output, config),
                                Err(error) => Err(error),
                            };
                            let started = match started {
                                Ok(started) => started,
                                Err(error) => {
                                    active::reject::<I, C, N>(stmt, tx, work);
                                    active::finish(work, retry);
                                    return task::Poll::Ready(Err(error));
                                }
                            };
                            state = fresh.write(started);
                        }
                        Phase::Active(current) => {
                            stmt = slots.select::<C>();
                            state = current;
                            if !matches!(retry.wait(), retry::Wait::Pending) {
                                scope = work.heap.enter();
                                step = match active::step::<false, I, C, N>(
                                    stmt,
                                    tx,
                                    retry,
                                    work,
                                    &config.work.call.contention,
                                    context,
                                ) {
                                    task::Poll::Ready(Ok(step)) => step,
                                    task::Poll::Ready(Err(error)) => {
                                        break 'ended End::Failed(error);
                                    }
                                    task::Poll::Pending => break 'suspend,
                                };
                                break 'first;
                            }
                            let (now, wake) = active::sample(context);
                            match retry.poll(now, wake) {
                                task::Poll::Pending => return task::Poll::Pending,
                                task::Poll::Ready(Err(error)) => {
                                    scope = work.heap.enter();
                                    break 'ended End::Failed(error);
                                }
                                task::Poll::Ready(Ok(())) => {}
                            }
                            scope = work.heap.enter();
                        }
                        Phase::Done => return task::Poll::Pending,
                    }
                    step = match active::step::<true, I, C, N>(
                        stmt,
                        tx,
                        retry,
                        work,
                        &config.work.call.contention,
                        context,
                    ) {
                        task::Poll::Ready(Ok(step)) => step,
                        task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                        task::Poll::Pending => break 'suspend,
                    };
                    if let Some(expected) = O::COLUMNS
                        && let Err(error) = stmt.check_cols::<true>(expected, C::COLUMNS)
                    {
                        break 'ended End::Rejected(error);
                    }
                }
                while matches!(step, sys::Step::Row) {
                    // SAFETY: state is initialized. An error terminalizes it without another row/finish.
                    if let Err(error) = unsafe { O::row(stmt, state, config) } {
                        break 'ended End::Rejected(error);
                    }
                    let Continue::Permit(_permit) = context.try_continue() else {
                        break 'suspend;
                    };
                    step = match active::step::<false, I, C, N>(
                        stmt,
                        tx,
                        retry,
                        work,
                        &config.work.call.contention,
                        context,
                    ) {
                        task::Poll::Ready(Ok(step)) => step,
                        task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                        task::Poll::Pending => break 'suspend,
                    };
                }
                break 'ended End::Done;
            }
            if matches!(phase, Phase::Done) {
                // SAFETY: the first poll reached suspension with the output initialized locally.
                *phase = Phase::Active(unsafe { fresh.assume_init() });
            }
            return task::Poll::Pending;
        };
        // SAFETY: the output is initialized locally or in Active. Its value is taken
        // once and no longer belongs to the phase after terminalization.
        let state = unsafe {
            let state = ptr::read(state);
            ptr::write(phase, Phase::Done);
            state
        };
        let result = match end {
            End::Done => {
                // SAFETY: every row succeeded; the final result store is initialized.
                unsafe { O::finish(state) }
            }
            End::Rejected(error) => Err(error),
            End::Failed(error) => {
                if !matches!(error, crate::Error::WorkExhausted) {
                    stmt.clear_for::<I, C>();
                    active::finish(work, retry);
                    return task::Poll::Ready(Err(error));
                }
                Err(error)
            }
        };
        let result = match result {
            Ok(value) => match stmt.reset::<I, C, N>(tx, work) {
                Ok(()) => Ok(value),
                Err(fault) => Err(fault.charged(work).error()),
            },
            Err(error) => {
                active::reject::<I, C, N>(stmt, tx, work);
                Err(error)
            }
        };
        active::finish(work, retry);
        drop(scope);
        task::Poll::Ready(result)
    }
}

impl<I, P, C, O, const N: usize> Drop for Task<'_, '_, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: raw::Output,
{
    fn drop(&mut self) {
        let Phase::Active(_) = self.phase else {
            return;
        };
        let source = self.native.source;
        let work = &source.work;
        let tx = self.native.transaction;
        let (retry, slots) = raw::execution(&mut self.native);
        let stmt = slots.select::<C>();
        let scope = work.heap.enter();
        if matches!(retry.wait(), retry::Wait::Pending) {
            stmt.clear_for::<I, C>();
            drop(scope);
            active::finish(work, retry);
        } else {
            active::reject::<I, C, N>(stmt, tx, work);
            active::finish(work, retry);
            drop(scope);
        }
    }
}

impl<I, P, C, O, const N: usize> Unpin for Task<'_, '_, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: raw::Output,
{
}
