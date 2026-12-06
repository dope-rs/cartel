use crate::api::work::{Permission, Work};
use crate::{Installation, Schema, catalogs, config, conn, retry::Slot, sys};
use dope_core::{
    driver::schedule::clock,
    executor::{boot, root},
};
use std::task;

pub(crate) enum Open<
    'local,
    'd: 'local,
    I: catalogs::Catalog,
    const DECLARED: bool,
    const MANUAL: bool = false,
> {
    Starting(super::Start<'local, 'd, I>),
    Active(Installation<'local, 'd, I>, Phase<'d>),
}

pub(crate) enum Phase<'sql> {
    Version,
    Migrate(sys::Commands<'sql>),
    Commands,
    Prepare(usize),
    Commit,
    Failing,
}

impl Phase<'_> {
    fn failing(report: &mut crate::open::Completion, error: crate::Error) -> Self {
        report.failure = Some(crate::open::Failure::Interrupted {
            cause: error,
            cleanup: None,
        });
        Self::Failing
    }
}

pub(super) fn retry<'d>(
    error: sys::Failure,
    safe: bool,
    work: &Work,
    slot: &mut Slot<'d>,
    config: &config::Config,
    budget: root::Budget<'_, 'd>,
    now: clock::Moment<'d>,
) -> Result<(), crate::Error> {
    match error {
        sys::Failure::Native(fault) if safe && fault.is_busy() && work.has_budget() => slot.defer(
            &config.work.open.contention,
            now,
            fault,
            budget.target().into(),
        ),
        error => Err(error.finish()),
    }
}

impl<'local, 'd, I: catalogs::Catalog, const DECLARED: bool, const MANUAL: bool> boot::Root<'d>
    for Open<'local, 'd, I, DECLARED, MANUAL>
{
    type Output = Result<crate::Installed<'local, 'd, I>, crate::open::Error>;

    fn poll(self, context: boot::Context<'_, 'd>) -> boot::Poll<Self, Self::Output> {
        let (budget, clock) = context.into_poll();
        let now = clock.now();
        let source = match &self {
            Self::Starting(start) => start.source(),
            Self::Active(install, _) => install.owner.source,
        };
        let work = &source.work;
        let _scope = work.heap.enter();
        let config = &source.settings.config;
        let schema = I::SCHEMA;
        let atomic = const { MANUAL || I::SCHEMA.is_some() };
        let (mut install, mut phase) = match self {
            Self::Starting(start) => {
                let install = match start.advance(
                    atomic.then_some(if DECLARED || MANUAL {
                        sys::Sql::IMMEDIATE
                    } else {
                        sys::Sql::BEGIN
                    }),
                    budget,
                    now,
                ) {
                    boot::Poll::Pending(start) => {
                        return boot::Poll::Pending(Self::Starting(start));
                    }
                    boot::Poll::Ready(Err(error)) => return boot::Poll::Ready(Err(error)),
                    boot::Poll::Ready(Ok(install)) => install,
                };
                let phase = if schema.is_some() {
                    Phase::Version
                } else {
                    Phase::Commands
                };
                if budget.try_continue().is_none() {
                    return boot::Poll::Pending(Self::Active(install, phase));
                }
                (install, phase)
            }
            Self::Active(install, mut phase) => {
                // SAFETY: the sole installation has not published any client.
                let slot = unsafe { &mut (*source.execution.get()).retry };
                if !matches!(phase, Phase::Failing) {
                    match slot.poll(now, budget.target().into()) {
                        task::Poll::Pending => {
                            return boot::Poll::Pending(Self::Active(install, phase));
                        }
                        task::Poll::Ready(Ok(())) => {}
                        task::Poll::Ready(Err(error)) => {
                            phase = Phase::failing(install.owner.report, error);
                        }
                    }
                }
                (install, phase)
            }
        };
        // SAFETY: the pinned storage retains the native database and its sole unpublished catalog.
        let native = unsafe { install.db.as_ref() };
        let local = unsafe { &mut *source.execution.get() };
        loop {
            let outcome = match phase {
                Phase::Version | Phase::Migrate(_) => {
                    let Some(schema) = schema else {
                        unreachable!("schema")
                    };
                    if let Phase::Migrate(ddl) = phase {
                        match ddl.split_first() {
                            Some((sql, rest)) => {
                                native.execute(work, sql).map(|()| Phase::Migrate(rest))
                            }
                            None => {
                                let _grant = work.grant(Permission::Schema);
                                native
                                    .execute(work, schema.stamp())
                                    .map(|()| Phase::Commands)
                            }
                        }
                    } else {
                        let _grant = work.grant(Permission::Schema);
                        match native.integer(work, Schema::READ) {
                            Ok(0) if DECLARED => Ok(Phase::Migrate(schema.ddl)),
                            Ok(value) if value == i64::from(schema.version.get()) => {
                                Ok(Phase::Commands)
                            }
                            Ok(actual) => {
                                return boot::Poll::Ready(Err(
                                    crate::open::Error::UnsupportedVersion { actual },
                                ));
                            }
                            Err(error) => Err(error),
                        }
                    }
                }
                Phase::Commands => {
                    let (result, rest) = match install.commands.split_first() {
                        Some((sql, rest)) => (native.execute(work, sql), rest),
                        None => (Ok(()), install.commands),
                    };
                    result.map(|()| {
                        if rest.is_empty() {
                            native.limit(
                                libsqlite3_sys::SQLITE_LIMIT_VARIABLE_NUMBER,
                                config.param_limit(),
                            );
                            Phase::Prepare(0)
                        } else {
                            install.commands = rest;
                            Phase::Commands
                        }
                    })
                }
                Phase::Prepare(mut used) => {
                    match local.statements.prepare(native, work, config, &mut used) {
                        Ok(true) if atomic => Ok(Phase::Commit),
                        Ok(true) => break,
                        Ok(false) => Ok(Phase::Prepare(used)),
                        Err(error) => Err(error),
                    }
                }
                Phase::Commit => match work.charge().output(()).and_then(|()| {
                    local
                        .statements
                        .control::<1>(work)
                        .map_err(|fault| sys::Failure::Native(fault.charged(work)))
                }) {
                    Ok(()) => break,
                    Err(error) => Err(error),
                },
                Phase::Failing => {
                    if !local
                        .statements
                        .last()
                        .is_some_and(|last| last.retire(work) != 0)
                    {
                        let Some(crate::open::Failure::Interrupted { cause, .. }) =
                            install.owner.report.failure.take()
                        else {
                            unreachable!("failure")
                        };
                        return boot::Poll::Ready(Err(cause.into()));
                    }
                    if budget.try_continue().is_none() {
                        return boot::Poll::Pending(Self::Active(install, phase));
                    }
                    continue;
                }
            };
            match outcome {
                Ok(next) => phase = next,
                Err(error) => {
                    let safe = !atomic
                        || matches!(phase, Phase::Version | Phase::Prepare(_) | Phase::Commit);
                    match retry(error, safe, work, &mut local.retry, config, budget, now) {
                        Ok(()) => return boot::Poll::Pending(Self::Active(install, phase)),
                        Err(error) => {
                            phase = Phase::failing(install.owner.report, error);
                            continue;
                        }
                    }
                }
            }
            if budget.try_continue().is_none() {
                return boot::Poll::Pending(Self::Active(install, phase));
            }
        }
        work.finish(&mut local.retry);
        boot::Poll::Ready(Ok(conn::ffi::ready(install.owner)))
    }
}
