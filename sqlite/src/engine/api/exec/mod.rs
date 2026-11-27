mod active;
mod command;
mod policy;
mod query;
mod rows;
mod start;
mod tx;

use crate::{api, catalogs, retry};
use api::stmt::{access::Access, target::Target};
use std::ops;

pub(crate) use command::Command;
pub(crate) use policy::single::Single;
pub use query::Query;
pub(crate) use rows::Rows;
pub(crate) use start::Start;
pub(crate) use tx::Tx;

pub(crate) trait Columns<T> {
    fn columns<const CURRENT: bool>(_: &api::stmt::Prepared<'_>) -> Result<(), crate::Error> {
        Ok(())
    }
}

pub(crate) trait Mode<'query>: Sized {
    type State;
    type Output;
    type Break: policy::Break<Self::Output>;

    fn start(self, config: &crate::config::Config) -> Result<Self::State, crate::Error>;
    fn row(
        statement: &mut api::stmt::Prepared<'_>,
        state: &mut Self::State,
        config: &crate::config::Config,
    ) -> Result<ops::ControlFlow<Self::Break>, crate::Error>;
    fn done(state: Self::State) -> Result<Self::Output, crate::Error>;
}

#[must_use = "a SQLite request does nothing unless it is driven"]
pub(crate) struct Execute<
    'query,
    'd: 'query,
    I: catalogs::Catalog,
    P,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
    const N: usize,
> {
    retry: retry::raw::Loan<'query, 'd>,
    transaction: Tx<'query, N>,
    phase: Phase<'query, I, P, T, M>,
}

enum Phase<'query, I: catalogs::Catalog, P, T: Target<I>, M: Mode<'query> + Columns<T>> {
    Start((&'query mut api::stmt::Storage<I>, P, T, M)),
    Active(&'query mut api::stmt::Prepared<'query>, T::Access, M::State),
    Done,
}

impl<'query, 'd: 'query, I, P, T, M, const N: usize> Execute<'query, 'd, I, P, T, M, N>
where
    I: catalogs::Catalog,
    P: api::Bind,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
{
    pub(crate) const fn new(
        start: Start<'query, 'd, I, N>,
        target: T,
        params: P,
        factory: M,
    ) -> Self {
        Self {
            retry: start.retry,
            transaction: start.txn,
            phase: Phase::Start((start.statements, params, target, factory)),
        }
    }
}

impl<'query, I, P, T, M, const N: usize> Drop for Execute<'query, '_, I, P, T, M, N>
where
    I: catalogs::Catalog,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
{
    fn drop(&mut self) {
        if let Phase::Active(statement, access, _) = &mut self.phase {
            let work = self.retry.work();
            let scope = work.heap.enter();
            if matches!(self.retry.wait(), retry::Wait::Pending) {
                statement.clear_for(access);
                drop(scope);
                active::finish(&mut self.retry);
            } else {
                active::reject(statement, access, self.transaction, work);
                active::finish(&mut self.retry);
                drop(scope);
            }
        }
    }
}

mod raw {
    use super::{Access, Columns, Execute, Mode, Phase, Target, active, policy::Break as _, start};
    use crate::{api, catalogs, retry};
    use dope_fiber::{abi, context};
    use std::{mem::MaybeUninit, ops::ControlFlow, ptr, task};

    enum End<B> {
        Done,
        Break(B),
        Rejected(crate::Error),
        Failed(crate::Error),
    }

    impl<'query, 'd, I, P, T, M, const N: usize> abi::Fiber<'d> for Execute<'query, 'd, I, P, T, M, N>
    where
        I: catalogs::Catalog,
        P: api::Bind,
        T: Target<I>,
        M: Mode<'query> + Columns<T>,
    {
        type Output = Result<<T::Access as Access>::Output<M::Output>, crate::Error>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
            let (this, mut context) = call.into_parts();
            let Self {
                retry,
                transaction,
                phase,
            } = this.get_mut();
            let transaction = *transaction;
            let _scope;
            let mut fresh_statement = MaybeUninit::uninit();
            let mut fresh_access = MaybeUninit::uninit();
            let mut fresh_state = MaybeUninit::uninit();
            let statement;
            let access;
            let state;
            let end = 'ended: {
                'suspend: {
                    let mut step;
                    'first: {
                        match phase {
                            Phase::Start(input) => {
                                _scope = retry.work().heap.enter();
                                match start::poll(input.0, retry, context.as_mut()) {
                                    task::Poll::Pending => return task::Poll::Pending,
                                    task::Poll::Ready(Err(error)) => {
                                        // SAFETY: the exclusive match owns the entire movable input.
                                        let (_, params, target, factory) =
                                            unsafe { ptr::read(input) };
                                        // SAFETY: the input was consumed; Done has no payload to drop.
                                        unsafe { ptr::write(phase, Phase::Done) };
                                        drop((factory, target, params));
                                        return task::Poll::Ready(Err(error));
                                    }
                                    task::Poll::Ready(Ok(())) => {}
                                }
                                // SAFETY: the exclusive match owns the input. Done precedes user cleanup.
                                let (statements, params, target, factory) = unsafe {
                                    let input = ptr::read(input);
                                    ptr::write(phase, Phase::Done);
                                    input
                                };
                                transaction.check()?;
                                if let Err(error) =
                                    retry.work().admit(retry.config().work.call.progress)
                                {
                                    retry.finish();
                                    return task::Poll::Ready(Err(error));
                                }
                                let permission = match target.access(retry.work(), retry.config()) {
                                    Ok(access) => access,
                                    Err(error) => {
                                        active::finish(retry);
                                        return task::Poll::Ready(Err(error.into()));
                                    }
                                };
                                let selected = target.statement(statements, &permission);
                                if let Err(error) =
                                    selected.bind(params, retry.config(), T::PARAMETERS)
                                {
                                    active::finish(retry);
                                    return task::Poll::Ready(Err(error));
                                }
                                let mode = match <M as Columns<T>>::columns::<false>(selected) {
                                    Ok(()) => factory.start(retry.config()),
                                    Err(error) => Err(error),
                                };
                                let mode = match mode {
                                    Ok(mode) => mode,
                                    Err(error) => {
                                        active::reject(
                                            selected,
                                            &permission,
                                            transaction,
                                            retry.work(),
                                        );
                                        active::finish(retry);
                                        return task::Poll::Ready(Err(error));
                                    }
                                };
                                statement = &mut **fresh_statement.write(selected);
                                access = fresh_access.write(permission);
                                state = fresh_state.write(mode);
                            }
                            Phase::Active(selected, permission, mode) => {
                                statement = &mut **selected;
                                access = permission;
                                state = mode;
                                if !matches!(retry.wait(), retry::Wait::Pending) {
                                    _scope = retry.work().heap.enter();
                                    step = match active::step::<false, _, N>(
                                        statement,
                                        access,
                                        transaction,
                                        retry,
                                        context.as_mut(),
                                    ) {
                                        task::Poll::Ready(Ok(step)) => step,
                                        task::Poll::Ready(Err(error)) => {
                                            break 'ended End::Failed(error);
                                        }
                                        task::Poll::Pending => break 'suspend,
                                    };
                                    break 'first;
                                }
                                let (now, wake) = active::sample(context.as_mut());
                                match retry.poll(now, wake) {
                                    task::Poll::Pending => return task::Poll::Pending,
                                    task::Poll::Ready(Err(error)) => {
                                        _scope = retry.work().heap.enter();
                                        break 'ended End::Failed(error);
                                    }
                                    task::Poll::Ready(Ok(())) => {}
                                }
                                _scope = retry.work().heap.enter();
                            }
                            Phase::Done => return task::Poll::Pending,
                        }
                        step = match active::step::<true, _, N>(
                            statement,
                            access,
                            transaction,
                            retry,
                            context.as_mut(),
                        ) {
                            task::Poll::Ready(Ok(step)) => step,
                            task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                            task::Poll::Pending => break 'suspend,
                        };
                        if let Err(error) = <M as Columns<T>>::columns::<true>(statement) {
                            break 'ended End::Rejected(error);
                        }
                    }
                    while matches!(step, api::stmt::Step::Row) {
                        match M::row(statement, state, retry.config()) {
                            Ok(ControlFlow::Break(output)) => break 'ended End::Break(output),
                            Err(error) => break 'ended End::Rejected(error),
                            Ok(ControlFlow::Continue(())) => {}
                        }
                        let context::Continue::Permit(_permit) = context.as_ref().try_continue()
                        else {
                            break 'suspend;
                        };
                        step = match active::step::<false, _, N>(
                            statement,
                            access,
                            transaction,
                            retry,
                            context.as_mut(),
                        ) {
                            task::Poll::Ready(Ok(step)) => step,
                            task::Poll::Ready(Err(error)) => break 'ended End::Failed(error),
                            task::Poll::Pending => break 'suspend,
                        };
                    }
                    break 'ended End::Done;
                }
                if matches!(phase, Phase::Done) {
                    // SAFETY: only consumed Start owns these initialized local fields.
                    unsafe {
                        ptr::write(
                            phase,
                            Phase::Active(
                                fresh_statement.assume_init(),
                                fresh_access.assume_init(),
                                fresh_state.assume_init(),
                            ),
                        );
                    }
                }
                return task::Poll::Pending;
            };
            let statement_ptr = ptr::from_mut(statement);
            let access_ptr = ptr::from_mut(access);
            let state_ptr = ptr::from_mut(state);
            let mode;
            let access;
            let statement;
            // SAFETY: local fields or the suspended arm own each value exactly once.
            // Done is installed before reset, completion, or any value destructor.
            unsafe {
                mode = ptr::read(state_ptr);
                access = ptr::read(access_ptr);
                if matches!(phase, Phase::Active(..)) {
                    ptr::write(phase, Phase::Done);
                }
                // SAFETY: the exclusive target borrow points into the original statement
                // storage, outside Phase. No operation touched it while replacing Phase.
                statement = &mut *statement_ptr;
            }
            let result = match end {
                End::Done => M::done(mode),
                End::Break(output) => Ok(output.complete()),
                End::Rejected(error) => Err(error),
                End::Failed(error) => {
                    if !matches!(error, crate::Error::WorkExhausted) {
                        statement.clear_for(&access);
                        active::finish(retry);
                        return task::Poll::Ready(Err(error));
                    }
                    Err(error)
                }
            };
            let result = match result {
                Ok(value) => match statement.reset(&access, transaction, retry.work()) {
                    Ok(()) => Ok(access.complete(retry.work(), value)),
                    Err(fault) => Err(fault.charged(retry.work()).error()),
                },
                Err(error) => {
                    active::reject(statement, &access, transaction, retry.work());
                    Err(error)
                }
            };
            active::finish(retry);
            task::Poll::Ready(result)
        }
    }
}

impl<'query, I, P, T, M, const N: usize> Unpin for Execute<'query, '_, I, P, T, M, N>
where
    I: catalogs::Catalog,
    T: Target<I>,
    M: Mode<'query> + Columns<T>,
{
}
