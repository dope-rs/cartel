use crate::api::stmt;
use crate::open::schema::{Autocommit, Setup};
use crate::{catalogs, conn, runtime, sys};
use dope_runtime::executor::boot;
use std::{mem, pin, task};

mod opening;

use opening::{Opening, Progress};
use runtime::{local, slot};

pub(crate) struct Open<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> {
    phase: Result<(Phase<'local, 'd, I, S>, conn::raw::Vacant<'local, 'd, I>), crate::open::Error>,
}

const _: () = assert!(
    mem::size_of::<Open<'static, 'static, catalogs::Empty, Autocommit>>()
        <= 32 * mem::size_of::<usize>()
);

enum Phase<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> {
    Opening(Opening<'local, 'd, I>, Init<S>),
    Catalog(
        stmt::Catalog<'local, I, S::Transaction>,
        slot::Owner<'local, 'd, I>,
    ),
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
        let phase = Opening::new(local, report)
            .map(|(opening, vacant)| (Phase::Opening(opening, Init::Configure(setup)), vacant));
        Self { phase }
    }
}

impl<S: Setup> Init<S> {
    fn next<I: catalogs::Catalog>(
        &self,
        opening: &mut Opening<'_, '_, I>,
    ) -> Result<Progress, sys::Failure> {
        match self {
            Self::Configure(_) => opening.configure_next(),
            Self::Begin(..) => {
                let _grant = opening.resources.call.guard.work().meter.grant();
                opening.resources.call.exec("BEGIN IMMEDIATE")?;
                Ok(Progress::Ready)
            }
            Self::Apply(..) => Ok(Progress::Ready),
            Self::Commands => opening.command(),
        }
    }
}

impl<'local, 'd: 'local, I: catalogs::Catalog, S: Setup> boot::Root<'d> for Open<'local, 'd, I, S> {
    type Output = Result<conn::Installed<'local, 'd, I>, S::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let (mut phase, vacant) = match self.phase {
            Ok(phase) => phase,
            Err(error) => return boot::Poll::Ready(Err(error.into())),
        };
        let pending = 'suspend: {
            let wake = budget.target().into();
            let wait = match &mut phase {
                Phase::Opening(_, Init::Apply(..))
                | Phase::Catalog(stmt::Catalog::Failing(..), _) => task::Poll::Ready(Ok(())),
                Phase::Opening(opening, _) => opening.resources.retry().1.poll(now, wake),
                Phase::Catalog(_, owner) => owner.retry().1.poll(now, wake),
            };
            let resumed = match wait {
                task::Poll::Pending => break 'suspend phase,
                task::Poll::Ready(result) => result,
            };
            let _scope = match &phase {
                Phase::Opening(opening, _) => opening.resources.call.guard.work(),
                Phase::Catalog(_, owner) => owner.guard.work(),
            }
            .heap
            .enter();
            let (catalog, mut owner) = 'catalog: {
                match phase {
                    Phase::Catalog(catalog, owner) => {
                        let catalog = match resumed {
                            Ok(()) => catalog,
                            Err(error) => catalog.failed(error),
                        };
                        (catalog, owner)
                    }
                    Phase::Opening(mut opening, mut init) => {
                        if let Err(error) = resumed {
                            return boot::Poll::Ready(Err(crate::open::Error::Step(error).into()));
                        }
                        loop {
                            match init.next(&mut opening) {
                                Ok(Progress::Pending) => {}
                                Ok(Progress::Ready) => {
                                    match mem::replace(&mut init, Init::Commands) {
                                        Init::Configure(setup) => {
                                            if let Some(transaction) = S::TRANSACTION {
                                                opening.resources.parameters();
                                                opening.resources.authorize::<true>();
                                                init = Init::Begin(setup, transaction);
                                            } else {
                                                opening.resources.authorize::<false>();
                                            }
                                        }
                                        Init::Begin(setup, transaction) => {
                                            init = Init::Apply(setup, transaction)
                                        }
                                        Init::Apply(setup, transaction) => {
                                            if let Err(error) =
                                                setup.apply(transaction, opening.resources.schema())
                                            {
                                                return boot::Poll::Ready(Err(error));
                                            }
                                            opening.resources.authorize::<false>();
                                        }
                                        Init::Commands => {
                                            if S::TRANSACTION.is_none() {
                                                opening.resources.parameters();
                                            }
                                            let (catalog, owner) = opening.resources.prepare();
                                            if budget.try_continue().is_none() {
                                                break 'suspend Phase::Catalog(catalog, owner);
                                            }
                                            break 'catalog (catalog, owner);
                                        }
                                    }
                                }
                                Err(sys::Failure::Native(fault))
                                    if fault.is_busy()
                                        && (S::TRANSACTION.is_none()
                                            || !matches!(init, Init::Commands)) =>
                                {
                                    match slot::defer(
                                        fault,
                                        opening.resources.retry(),
                                        now,
                                        budget.target().into(),
                                    ) {
                                        task::Poll::Ready(Ok(())) => {}
                                        task::Poll::Pending => {
                                            break 'suspend Phase::Opening(opening, init);
                                        }
                                        task::Poll::Ready(Err(error)) => {
                                            return boot::Poll::Ready(Err(
                                                crate::open::Error::Step(error).into(),
                                            ));
                                        }
                                    }
                                }
                                Err(error) => {
                                    return boot::Poll::Ready(Err(
                                        crate::open::Error::Step(error.finish()).into()
                                    ));
                                }
                            }
                            if budget.try_continue().is_none() {
                                break 'suspend Phase::Opening(opening, init);
                            }
                        }
                    }
                }
            };
            match catalog.poll::<S>(&mut owner, budget, now) {
                boot::Poll::Pending(catalog) => Phase::Catalog(catalog, owner),
                boot::Poll::Ready(Ok(engine)) => {
                    return boot::Poll::Ready(Ok(vacant.insert(owner.ready(engine))));
                }
                boot::Poll::Ready(Err(error)) => {
                    return boot::Poll::Ready(Err(crate::open::Error::Step(error).into()));
                }
            }
        };
        boot::Poll::Pending(Self {
            phase: Ok((pending, vacant)),
        })
    }

    fn cancel(self) {
        drop(self.phase);
    }
}
