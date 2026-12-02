mod active;
mod query;
mod rows;
mod tx;

use crate::{api, catalogs, conn};
use api::stmt::control::Program;
use std::marker;

pub(crate) use rows::Output;
pub use rows::{Collect, Command, First, Value};
pub(crate) use tx::Tx;

#[must_use = "a SQLite request does nothing unless it is driven"]
pub(crate) struct Task<
    'params,
    'call,
    'd: 'call,
    I: catalogs::Catalog,
    Q: api::Query<I, SLOT>,
    C: Program<I>,
    O: Output<Row = Q::Row>,
    const SLOT: usize,
    const N: usize,
> {
    native: conn::Native<'call, 'd, I, N>,
    phase: Phase<'call, Q::Params<'params>, O>,
    program: marker::PhantomData<C>,
}

enum Phase<'call, P, O: Output> {
    Input(P, O::Input),
    Active(std::ptr::NonNull<api::stmt::Prepared<'call>>, O),
    Done,
}

impl<'params, 'call, 'd: 'call, I, Q, C, O, const SLOT: usize, const N: usize>
    Task<'params, 'call, 'd, I, Q, C, O, SLOT, N>
where
    I: catalogs::Catalog,
    Q: api::Query<I, SLOT>,
    C: Program<I>,
    O: Output<Row = Q::Row>,
{
    pub(crate) fn new(
        native: conn::Native<'call, 'd, I, N>,
        _: C,
        params: Q::Params<'params>,
        input: O::Input,
    ) -> Self {
        Self {
            native,
            phase: Phase::Input(params, input),
            program: marker::PhantomData,
        }
    }
}

mod raw {
    use super::{Output, Phase, Program, Task, active};
    use crate::{api, catalogs, retry};
    use dope_core::executor::task::{Continue, Fiber, PollCall};
    use std::{mem::MaybeUninit, ptr, task};

    enum End {
        Done,
        Rejected(crate::Error),
        Failed(crate::Error),
    }

    impl<'params, 'call, 'd, I, Q, C, O, const SLOT: usize, const N: usize> Fiber<'d>
        for Task<'params, 'call, 'd, I, Q, C, O, SLOT, N>
    where
        I: catalogs::Catalog,
        Q: api::Query<I, SLOT>,
        C: Program<I>,
        O: Output<Row = Q::Row>,
    {
        type Output = Result<O::Result, crate::Error>;

        fn poll(call: PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
            let (this, context) = call.into_parts();
            let Self { native, phase, .. } = this.get_mut();
            let source = native.source.as_ptr();
            // SAFETY: Native owns these disjoint execution fields for this call.
            // Work/config remain shared; neither the State nor Local aggregate is mutably borrowed.
            let (work, config, retry) = unsafe {
                (
                    &(*source).work,
                    &(*source).config,
                    &mut *(*source).retry.get(),
                )
            };
            let transaction = native.transaction;
            let scope;
            let mut fresh = MaybeUninit::uninit();
            let state;
            let statement;
            let end = 'ended: {
                'suspend: {
                    let mut step;
                    'first: {
                        match phase {
                            Phase::Input(input, output) => {
                                // SAFETY: this fresh native grant alone owns the completed registry.
                                let statements =
                                    unsafe { &mut (*(*source).local.get()).statements };
                                scope = work.heap.enter();
                                let cleanup =
                                    work.cleanup(statements.controls(), config.work.cleanup);
                                // SAFETY: Input owns these unpinned values; terminal phase precedes their Drop.
                                let (params, output) = unsafe {
                                    let params = ptr::read(input);
                                    let output = ptr::read(output);
                                    ptr::write(phase, Phase::Done);
                                    (params, output)
                                };
                                cleanup?;
                                if !C::CONTROL {
                                    transaction.check()?;
                                }
                                if let Err(error) = work.admit(config.work.call.progress) {
                                    retry.finish();
                                    return task::Poll::Ready(Err(error));
                                }
                                statement = statements.select::<C>();
                                let bound = statement.bind(Q::bind(&params), config, C::PARAMETERS);
                                drop(params);
                                if let Err(error) = bound {
                                    active::finish(work, retry);
                                    return task::Poll::Ready(Err(error));
                                }
                                let started = match O::COLUMNS {
                                    Some(expected) => {
                                        statement.check_columns::<false>(expected, C::COLUMNS)
                                    }
                                    None => Ok(()),
                                };
                                let started = match started {
                                    Ok(()) => O::start(output, config),
                                    Err(error) => Err(error),
                                };
                                let started = match started {
                                    Ok(started) => started,
                                    Err(error) => {
                                        active::reject::<I, C, N>(statement, transaction, work);
                                        active::finish(work, retry);
                                        return task::Poll::Ready(Err(error));
                                    }
                                };
                                state = fresh.write(started);
                            }
                            Phase::Active(selected, current) => {
                                // SAFETY: this is the original selected slot retained by Native.
                                statement = unsafe { selected.as_mut() };
                                state = current;
                                if !matches!(retry.wait(), retry::Wait::Pending) {
                                    scope = work.heap.enter();
                                    step = match active::step::<false, I, C, N>(
                                        statement,
                                        transaction,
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
                            statement,
                            transaction,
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
                            && let Err(error) =
                                statement.check_columns::<true>(expected, C::COLUMNS)
                        {
                            break 'ended End::Rejected(error);
                        }
                    }
                    while matches!(step, api::stmt::Step::Row) {
                        // SAFETY: state is initialized. An error terminalizes it without another row/finish.
                        if let Err(error) = unsafe { O::row(statement, state, config) } {
                            break 'ended End::Rejected(error);
                        }
                        let Continue::Permit(_permit) = context.try_continue() else {
                            break 'suspend;
                        };
                        step = match active::step::<false, I, C, N>(
                            statement,
                            transaction,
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
                    // SAFETY: Native retains this original database and exclusive slot for 'call.
                    // Only the short reference ends here; the referent is outside Phase.
                    let selected =
                        ptr::NonNull::from(statement).cast::<api::stmt::Prepared<'call>>();
                    unsafe { ptr::write(phase, Phase::Active(selected, fresh.assume_init())) };
                }
                return task::Poll::Pending;
            };
            let statement = ptr::from_mut(statement);
            let state = ptr::from_mut(state);
            // SAFETY: state is owned locally or in Active. Prepared remains in the original
            // storage retained by Native; replacing Phase neither moves nor drops that referent.
            let (state, statement) = unsafe {
                let state = ptr::read(state);
                ptr::write(phase, Phase::Done);
                (state, &mut *statement)
            };
            let result = match end {
                End::Done => {
                    // SAFETY: every row succeeded; the final result store is initialized.
                    unsafe { O::finish(state) }
                }
                End::Rejected(error) => Err(error),
                End::Failed(error) => {
                    if !matches!(error, crate::Error::WorkExhausted) {
                        statement.clear_for::<I, C>();
                        active::finish(work, retry);
                        return task::Poll::Ready(Err(error));
                    }
                    Err(error)
                }
            };
            let result = match result {
                Ok(value) => match statement.reset::<I, C, N>(transaction, work) {
                    Ok(()) => Ok(value),
                    Err(fault) => Err(fault.charged(work).error()),
                },
                Err(error) => {
                    active::reject::<I, C, N>(statement, transaction, work);
                    Err(error)
                }
            };
            active::finish(work, retry);
            drop(scope);
            task::Poll::Ready(result)
        }
    }

    impl<I, Q, C, O, const SLOT: usize, const N: usize> Drop for Task<'_, '_, '_, I, Q, C, O, SLOT, N>
    where
        I: catalogs::Catalog,
        Q: api::Query<I, SLOT>,
        C: Program<I>,
        O: Output<Row = Q::Row>,
    {
        fn drop(&mut self) {
            let Phase::Active(selected, _) = &mut self.phase else {
                return;
            };
            let source = self.native.source.as_ptr();
            // SAFETY: Native retains this original slot and the disjoint Work/retry fields.
            let (work, retry, statement) = unsafe {
                (
                    &(*source).work,
                    &mut *(*source).retry.get(),
                    selected.as_mut(),
                )
            };
            let scope = work.heap.enter();
            if matches!(retry.wait(), retry::Wait::Pending) {
                statement.clear_for::<I, C>();
                drop(scope);
                active::finish(work, retry);
            } else {
                active::reject::<I, C, N>(statement, self.native.transaction, work);
                active::finish(work, retry);
                drop(scope);
            }
        }
    }
}

impl<I, Q, C, O, const SLOT: usize, const N: usize> Unpin for Task<'_, '_, '_, I, Q, C, O, SLOT, N>
where
    I: catalogs::Catalog,
    Q: api::Query<I, SLOT>,
    C: Program<I>,
    O: Output<Row = Q::Row>,
{
}
