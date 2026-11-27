use crate::api::stmt;
use crate::open::schema::{Autocommit, Setup};
use crate::{catalogs, conn, runtime, sys};
use dope_core::driver::schedule::{clock, ready::wake};
use dope_core::executor::boot;
use std::{mem, pin, task};

mod opening;

use opening::{Opening, Progress};
use runtime::local;

pub(crate) struct Open<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> {
    phase: Result<(conn::Installed<'local, 'd, I, true>, Phase<'local, 'd, S>), crate::open::Error>,
}

enum Phase<'local, 'd: 'local, S: Setup> {
    Opening(Opening<'local, 'd>, Init<S>),
    Prepare(usize),
    Commit(S::Transaction),
    Failing(crate::Error),
}

enum Init<S: Setup> {
    Configure(S),
    Begin(S, S::Transaction),
    Apply(S, S::Transaction),
    Commands,
}

impl<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> Open<'local, 'd, I, S> {
    pub(crate) fn new(
        local: pin::Pin<&'local local::State<'d, I>>,
        report: &'local mut crate::open::Completion,
        setup: S,
    ) -> Self {
        Self {
            phase: Opening::new(local, report)
                .map(|(opening, owner)| (owner, Phase::Opening(opening, Init::Configure(setup)))),
        }
    }
}

impl<S: Setup> Init<S> {
    fn next<I: catalogs::Catalog>(
        &self,
        opening: &mut Opening<'_, '_>,
        state: &mut crate::api::State<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        match self {
            Self::Configure(_) => opening.configure_next(state),
            Self::Begin(..) => {
                let work = state.work();
                let _grant = work.meter.grant();
                state.db.exec(work, "BEGIN IMMEDIATE")?;
                Ok(Progress::Ready)
            }
            Self::Apply(..) => Ok(Progress::Ready),
            Self::Commands => opening.command(state),
        }
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> boot::Root<'d> for Open<'local, 'd, I, S> {
    type Output = Result<conn::Installed<'local, 'd, I>, S::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let (mut owner, mut phase) = match self.phase {
            Ok(phase) => phase,
            Err(error) => return boot::Poll::Ready(Err(error.into())),
        };
        let work = owner.state().work();
        let pending = 'suspend: {
            let wait = match &phase {
                Phase::Opening(_, Init::Apply(..)) | Phase::Failing(_) => task::Poll::Ready(Ok(())),
                _ => owner.state().opening().poll(now, budget.target().into()),
            };
            match wait {
                task::Poll::Pending => break 'suspend phase,
                task::Poll::Ready(Ok(())) => {}
                task::Poll::Ready(Err(error)) => match phase {
                    Phase::Opening(..) => {
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error).into()));
                    }
                    _ => phase = Phase::Failing(error),
                },
            }
            let _scope = work.heap.enter();
            loop {
                phase = match phase {
                    Phase::Opening(mut opening, mut init) => loop {
                        match init.next(&mut opening, owner.state()) {
                            Ok(Progress::Pending) => {}
                            Ok(Progress::Ready) => match init {
                                Init::Configure(setup) => {
                                    let state = owner.state();
                                    if let Some(transaction) = S::TRANSACTION {
                                        state.db.limit(
                                            libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                                            state.config().param_limit(),
                                        );
                                        work.authorizer::<true>(state.db);
                                        init = Init::Begin(setup, transaction);
                                    } else {
                                        work.authorizer::<false>(state.db);
                                        init = Init::Commands;
                                    }
                                }
                                Init::Begin(setup, transaction) => {
                                    init = Init::Apply(setup, transaction);
                                }
                                Init::Apply(setup, transaction) => {
                                    let state = owner.state();
                                    let schema =
                                        crate::open::Schema::new(state.db, work, state.config());
                                    if let Err(error) = setup.apply(transaction, schema) {
                                        return boot::Poll::Ready(Err(error));
                                    }
                                    work.authorizer::<false>(state.db);
                                    init = Init::Commands;
                                }
                                Init::Commands => {
                                    if S::TRANSACTION.is_none() {
                                        let state = owner.state();
                                        state.db.limit(
                                            libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                                            state.config().param_limit(),
                                        );
                                    }
                                    if budget.try_continue().is_none() {
                                        break 'suspend Phase::Prepare(0);
                                    }
                                    break Phase::Prepare(0);
                                }
                            },
                            Err(sys::Failure::Native(fault))
                                if fault.is_busy()
                                    && (S::TRANSACTION.is_none()
                                        || !matches!(init, Init::Commands)) =>
                            {
                                match defer(owner.state(), fault, now, budget.target().into()) {
                                    task::Poll::Ready(Ok(())) => {}
                                    task::Poll::Pending => {
                                        break 'suspend Phase::Opening(opening, init);
                                    }
                                    task::Poll::Ready(Err(error)) => {
                                        return boot::Poll::Ready(Err(crate::open::Error::Step(
                                            error,
                                        )
                                        .into()));
                                    }
                                }
                            }
                            Err(error) => {
                                return boot::Poll::Ready(Err(crate::open::Error::Step(
                                    error.finish(),
                                )
                                .into()));
                            }
                        }
                        if budget.try_continue().is_none() {
                            break 'suspend Phase::Opening(opening, init);
                        }
                    },
                    Phase::Prepare(mut used) => {
                        let state = owner.state();
                        let capacity = state.config().stmt_bytes();
                        match state
                            .statements
                            .prepare(state.db, work, capacity, &mut used)
                        {
                            Ok(true) => {
                                let Some(transaction) = S::TRANSACTION else {
                                    return boot::Poll::Ready(Ok(owner.ready()));
                                };
                                if budget.try_continue().is_none() {
                                    break 'suspend Phase::Commit(transaction);
                                }
                                Phase::Commit(transaction)
                            }
                            Ok(false) => {
                                if budget.try_continue().is_none() {
                                    break 'suspend Phase::Prepare(used);
                                }
                                Phase::Prepare(used)
                            }
                            Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                                match defer(owner.state(), fault, now, budget.target().into()) {
                                    task::Poll::Ready(Ok(())) => {
                                        if budget.try_continue().is_none() {
                                            break 'suspend Phase::Prepare(used);
                                        }
                                        Phase::Prepare(used)
                                    }
                                    task::Poll::Pending => break 'suspend Phase::Prepare(used),
                                    task::Poll::Ready(Err(error)) => Phase::Failing(error),
                                }
                            }
                            Err(failure) => Phase::Failing(failure.finish()),
                        }
                    }
                    Phase::Commit(transaction) => {
                        let result = if !work.charge().available() {
                            Err(crate::Error::WorkExhausted.into())
                        } else {
                            match stmt::control::COMMIT
                                .execute(owner.state().statements.controls(), work)
                            {
                                Ok(()) => Ok(()),
                                Err(fault) => Err(sys::Failure::Native(fault.charged(work))),
                            }
                        };
                        match result {
                            Ok(()) => return boot::Poll::Ready(Ok(owner.ready())),
                            Err(sys::Failure::Native(fault)) if fault.is_busy() => {
                                match defer(owner.state(), fault, now, budget.target().into()) {
                                    task::Poll::Ready(Ok(())) => {
                                        if budget.try_continue().is_none() {
                                            break 'suspend Phase::Commit(transaction);
                                        }
                                        Phase::Commit(transaction)
                                    }
                                    task::Poll::Pending => {
                                        break 'suspend Phase::Commit(transaction);
                                    }
                                    task::Poll::Ready(Err(error)) => Phase::Failing(error),
                                }
                            }
                            Err(failure) => Phase::Failing(failure.finish()),
                        }
                    }
                    Phase::Failing(error) => {
                        while let stmt::Inventory::Populated = owner.state().retire_one() {
                            if budget.try_continue().is_none() {
                                break 'suspend Phase::Failing(error);
                            }
                        }
                        return boot::Poll::Ready(Err(crate::open::Error::Step(error).into()));
                    }
                };
            }
        };
        boot::Poll::Pending(Self {
            phase: Ok((owner, pending)),
        })
    }

    fn cancel(self) {
        drop(self.phase);
    }
}

fn defer<'d, I: catalogs::Catalog>(
    state: &mut crate::api::State<'_, 'd, I>,
    fault: sys::Fault,
    now: clock::Moment<'d>,
    wake: wake::Waker<'d>,
) -> task::Poll<Result<(), crate::Error>> {
    if state.work().available() {
        state.opening().defer::<false>(now, fault, wake)
    } else {
        task::Poll::Ready(Err(fault.busy()))
    }
}

const _: () = assert!(
    mem::size_of::<Open<'static, 'static, catalogs::Empty, Autocommit>>()
        <= 32 * mem::size_of::<usize>()
);
