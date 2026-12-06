mod rows;

use crate::{api, catalogs, conn, retry, sys};
use api::{exec::active, stmt::control::Program};
use dope_core::executor::task::{
    Fiber,
    context::{Continue, PollCall},
};
use std::{marker, mem::MaybeUninit, ptr, task};

pub(super) use rows::Output;

#[must_use = "a SQLite request does nothing unless it is driven"]
pub(crate) struct Task<
    'call,
    'd: 'call,
    I: catalogs::Catalog,
    P,
    C: Program<I>,
    O: Output,
    const N: usize,
> {
    native: conn::Native<'call, 'd, I, N>,
    phase: Phase<P, O>,
    program: marker::PhantomData<C>,
}

enum Phase<P, O: Output> {
    Input(P, O::Input),
    Active(O),
    Done,
}

impl<'call, 'd: 'call, I, P, C, O, const N: usize> Task<'call, 'd, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: Output,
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
    O: Output,
{
    type Output = Result<O::Result, crate::Error>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let Self { native, phase, .. } = this.get_mut();
        let source = native.source;
        let work = &source.work;
        let config = &source.settings.config;
        let tx = native.transaction;
        let (retry, slots) = conn::ffi::execution(native);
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
                                work.finish(retry);
                                return task::Poll::Ready(Err(error));
                            }
                            let started = 'start: {
                                if let Some(expected) = O::COLUMNS
                                    && let Err(error) =
                                        stmt.check_cols::<false>(expected, C::COLUMNS)
                                {
                                    break 'start Err(error);
                                }
                                O::start(output, config)
                            };
                            state = match started {
                                Ok(output) => fresh.write(output),
                                Err(error) => {
                                    active::reject::<I, C, N>(stmt, tx, work);
                                    work.finish(retry);
                                    return task::Poll::Ready(Err(error));
                                }
                            };
                        }
                        Phase::Active(current) => {
                            state = current;
                            if !matches!(retry.wait(), retry::Wait::Pending) {
                                scope = work.heap.enter();
                                stmt = slots.select::<C>();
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
                            let woke = task::ready!(retry.poll(now, wake));
                            scope = work.heap.enter();
                            stmt = slots.select::<C>();
                            if let Err(error) = woke {
                                break 'ended End::Failed(error);
                            }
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
                    work.finish(retry);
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
        work.finish(retry);
        drop(scope);
        task::Poll::Ready(result)
    }
}

impl<I, P, C, O, const N: usize> Drop for Task<'_, '_, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: Output,
{
    fn drop(&mut self) {
        let Phase::Active(_) = self.phase else {
            return;
        };
        let source = self.native.source;
        let work = &source.work;
        let tx = self.native.transaction;
        let (retry, slots) = conn::ffi::execution(&mut self.native);
        if matches!(retry.wait(), retry::Wait::Pending) {
            if !C::CONTROL {
                let _scope = work.heap.enter();
                slots.select::<C>().clear_for::<I, C>();
            }
            work.finish(retry);
        } else {
            let _scope = work.heap.enter();
            active::reject::<I, C, N>(slots.select::<C>(), tx, work);
            work.finish(retry);
        }
    }
}

impl<I, P, C, O, const N: usize> Unpin for Task<'_, '_, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: Output,
{
}
