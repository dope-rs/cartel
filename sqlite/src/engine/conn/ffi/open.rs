use crate::api::work::{Permission, Work};
use crate::{Schema, catalogs, config, conn, retry::Retry, sys};
use dope_core::{
    driver::schedule::clock,
    executor::{boot, root},
};
use std::task;

pub(crate) enum Open<'local, 'd: 'local, I: catalogs::Catalog, const DECLARED: bool> {
    Starting(super::Start<'local, 'd, I>),
    Active(super::Installation<'local, 'd, I>, Phase<'d>),
}

pub(crate) enum Phase<'sql> {
    Version(&'sql Schema<'sql>),
    Migrate(&'sql Schema<'sql>, sys::Commands<'sql>),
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
    slot: &Retry<'d>,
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

impl<'local, 'd, I: catalogs::Catalog, const DECLARED: bool> boot::Root<'d>
    for Open<'local, 'd, I, DECLARED>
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
        let config = &source.config;
        let atomic = const { I::SCHEMA.is_some() };
        let (mut install, mut phase) = match self {
            Self::Starting(start) => {
                let install = match start.advance(
                    atomic.then_some(if DECLARED {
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
                let phase = I::SCHEMA.map_or(Phase::Commands, Phase::Version);
                if budget.try_continue().is_none() {
                    return boot::Poll::Pending(Self::Active(install, phase));
                }
                (install, phase)
            }
            Self::Active(install, mut phase) => {
                if !matches!(phase, Phase::Failing) {
                    match source.retry.poll(now, budget.target().into()) {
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
        let native = match conn::ffi::db(source) {
            Ok(native) => native,
            Err(error) => return boot::Poll::Ready(Err(error.into())),
        };
        let mut slots = install.claim.slots();
        loop {
            let outcome = match phase {
                Phase::Migrate(schema, ddl) => match ddl.split_first() {
                    Some((sql, rest)) => native
                        .execute(work, sql)
                        .map(|()| Phase::Migrate(schema, rest)),
                    None => {
                        let _grant = work.grant(Permission::Schema);
                        native.exec(work, schema.stamp()).map(|()| Phase::Commands)
                    }
                },
                Phase::Version(schema) => {
                    let _grant = work.grant(Permission::Schema);
                    match native.integer(work, Schema::READ) {
                        Ok(0) if DECLARED => Ok(Phase::Migrate(schema, schema.ddl)),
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
                Phase::Prepare(mut used) => match slots.prepare(native, work, config, &mut used) {
                    Ok(true) => {
                        if !atomic {
                            break;
                        }
                        Ok(Phase::Commit)
                    }
                    Ok(false) => Ok(Phase::Prepare(used)),
                    Err(error) => Err(error),
                },
                Phase::Commit => match work.charge::<1>().output(()).and_then(|()| {
                    slots
                        .control::<1>(work)
                        .map_err(|fault| sys::Failure::Native(fault.charged(work)))
                }) {
                    Ok(()) => break,
                    Err(error) => Err(error),
                },
                Phase::Failing => {
                    if !slots.last().is_some_and(|last| last.retire(work) != 0) {
                        use crate::open::Failure::{Cleanup, Interrupted};
                        let cause = match install.owner.report.failure.take() {
                            Some(Interrupted { cause, .. } | Cleanup(cause, _)) => cause,
                            None => crate::Error::ConnectionPoisoned,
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
                        || matches!(phase, Phase::Version(_) | Phase::Prepare(_) | Phase::Commit);
                    match retry(error, safe, work, &source.retry, config, budget, now) {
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
        install.claim.finish();
        boot::Poll::Ready(Ok(conn::ffi::ready(install.owner)))
    }
}
