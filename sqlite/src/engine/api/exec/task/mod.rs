mod rows;

use crate::{Error, api, catalogs, config::Config, row, sql, sys};
use api::{
    exec::{Sql, active},
    stmt::control::Program,
    work,
};
use dope_fiber::{
    task::context::Continue::Permit,
    task::{Fiber, PollFn, context, context::Context},
};
use o3::base::Either::{Left, Right};
use std::{
    convert::Infallible,
    mem,
    ops::ControlFlow::{self, Break, Continue},
    ptr::NonNull,
    task::{Poll, ready},
};

pub(super) use rows::Borrow;
pub(in crate::engine::api) use rows::{Output, Scan};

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
    source: (Sql<'call, 'd, I, N>, C),
    phase: Phase<'call, 'd, I, P, O>,
}

enum Phase<'s, 'd, I: catalogs::Catalog, P, O: Output> {
    Input(P, O::Input),
    Active((O, O::Scan), Resume, work::Claim<'s, 'd, I>),
    Done,
    Finished,
}

pub struct Current<'row> {
    stmt: NonNull<libsqlite3_sys::sqlite3_stmt>,
    config: &'row Config,
}

impl Current<'_> {
    pub(in crate::engine) fn into_stmt(self) -> NonNull<libsqlite3_sys::sqlite3_stmt> {
        self.stmt
    }
}

enum Resume {
    Retry,
    Rows,
}

type View<'r, O> = <<O as Output>::Scan as Scan<<O as Output>::Row>>::View<'r>;
type Step<B, C = ()> = Result<ControlFlow<B, C>, Error>;

trait Rows<'r, O: Output> {
    type Item;
    const LEND: bool;
    fn push(out: &mut O, row: View<'r, O>, config: &Config) -> Step<Self::Item>;
}

impl<'r, O: Output> Rows<'r, O> for () {
    type Item = Infallible;
    const LEND: bool = false;
    fn push(out: &mut O, row: View<'r, O>, config: &Config) -> Step<Infallible> {
        out.push(row, config).map(Continue)
    }
}

impl<'r, R: row::Decode> Rows<'r, Borrow<R>> for Borrow<R> {
    type Item = R::Borrowed<'r>;
    const LEND: bool = true;
    fn push(_: &mut Self, row: Self::Item, _: &Config) -> Step<Self::Item> {
        Ok(Break(row))
    }
}

impl<'s, 'd, I, P, C, O, const N: usize> Task<'s, 'd, I, P, C, O, N>
where
    I: catalogs::Catalog,
    P: api::Query<C, O::Row>,
    C: Program<I>,
    O: Output,
{
    pub(crate) fn new(sql: Sql<'s, 'd, I, N>, program: C, params: P, input: O::Input) -> Self {
        Self {
            source: (sql, program),
            phase: Phase::Input(params, input),
        }
    }

    /// A lending poll is issued only by next's exclusive, one-shot borrow of this phase.
    fn drive<'r, M: Rows<'r, O>>(
        (sql, program): &'r (Sql<'s, 'd, I, N>, C),
        phase: &mut Phase<'s, 'd, I, P, O>,
        cx: &mut Context<'_, 'd>,
    ) -> Poll<Step<O::Result, M::Item>> {
        let source = sql.source;
        let work = &source.work;
        let config: &'r Config = &source.config;
        let retry = &source.retry;
        let mut checked = Ok(());
        let mut rewound = false;
        let (mut claim, input) = match mem::replace(phase, Phase::Done) {
            Phase::Input(params, input) => (sql.admit::<C>()?, Left((params, input))),
            Phase::Active(state, resume, claim) => {
                if matches!(resume, Resume::Retry) {
                    let (now, wake) = active::sample(cx);
                    let Poll::Ready(result) = retry.poll(now, wake) else {
                        *phase = Phase::Active(state, resume, claim);
                        return Poll::Pending;
                    };
                    checked = result;
                    rewound = true;
                }
                (claim, Right((state, resume)))
            }
            Phase::Finished => {
                *phase = Phase::Finished;
                return O::EOF.map(|value| Ok(Break(value)));
            }
            Phase::Done if O::EOF.is_ready() => return Poll::Ready(Err(Error::CursorClosed)),
            Phase::Done => return Poll::Pending,
        };
        let mut slots = claim.ready();
        let stmt = slots.select(program);
        let (mut state, mut resume) = match input {
            Right(ready) => ready,
            Left((params, output)) => {
                let bound = stmt.bind::<I, C, _>(params.bindings(), config);
                drop(params);
                let started = bound.and_then(|()| {
                    stmt.check_cols::<false>(O::Scan::COLUMNS, C::COLUMNS)
                        .and_then(|()| O::start(output, config))
                        .inspect_err(|_error| stmt.clear_for::<I, C>())
                });
                let state = match started {
                    Ok(state) => state,
                    Err(error) => {
                        drop(slots);
                        claim.finish();
                        return Poll::Ready(Err(error));
                    }
                };
                (state, Resume::Retry)
            }
        };
        let first = matches!(resume, Resume::Retry);
        let end = (|| {
            checked?;
            let stop = O::EOF.is_ready() && !M::LEND && C::READ_FIRST;
            if stop && !first {
                return Ok(Continue(sys::Step::Done));
            }
            let mut native = stmt.step::<I, C, N>(sql.tx, work);
            if first
                && let Err(fault) = native
                && fault.is_busy()
                && work.has_budget()
            {
                rewound = true;
                let (now, wake) = active::sample(cx);
                retry.defer(&config.work.call.contention, now, fault, wake)?;
                return Ok(Break(Poll::Pending));
            }
            let step = |native: Result<sys::Step, sys::Fault>, rewound: &mut bool| {
                *rewound = native.is_err();
                work.native(native)
            };
            let mut current = step(native, &mut rewound)?;
            if first {
                stmt.check_cols::<true>(O::Scan::COLUMNS, C::COLUMNS)?;
                resume = Resume::Rows;
                if stop {
                    return Ok(Continue(sys::Step::Done));
                }
            }
            while matches!(current, sys::Step::Row) && !(C::READ_FIRST && O::FIRST) {
                let row = Current {
                    stmt: stmt.as_non_null(),
                    config,
                };
                let value = state.1.read::<false>(row)?;
                if let Break(row) = M::push(&mut state.0, value, config)? {
                    return Ok(Break(Poll::Ready(Continue(row))));
                }
                let Permit(_) = cx.try_continue() else {
                    return Ok(Break(Poll::Pending));
                };
                native = stmt.step::<I, C, N>(sql.tx, work);
                current = step(native, &mut rewound)?;
            }
            Ok(Continue(current))
        })();
        let end = match end {
            Ok(Break(poll)) => {
                drop(slots);
                *phase = Phase::Active(state, resume, claim);
                return poll.map(Ok);
            }
            Ok(Continue(step)) => Ok(step),
            Err(error) => Err(error),
        };
        let (mut output, mut scan) = state;
        let result = 'settle: {
            let result = match end {
                Ok(sys::Step::Done) => output.finish(stmt),
                Ok(sys::Step::Row) => {
                    let row = Current {
                        stmt: stmt.as_non_null(),
                        config,
                    };
                    scan.read::<true>(row)
                        .and_then(|v| output.push(v, config))
                        .and_then(|()| output.finish(stmt))
                }
                Err(error) if rewound => {
                    stmt.clear_for::<I, C>();
                    break 'settle Err(error);
                }
                Err(error) => Err(error),
            };
            if let Err(fault) = stmt.reset::<I, C, N>(sql.tx, work) {
                let cleanup = fault.charged(work).error();
                if result.is_ok() {
                    break 'settle Err(cleanup);
                }
                work.health.defer(cleanup);
            }
            result
        };
        drop(slots);
        claim.finish();
        if O::EOF.is_ready() && result.is_ok() {
            *phase = Phase::Finished;
        }
        Poll::Ready(result.map(Break))
    }
}

impl<I: catalogs::Catalog, P, C: Program<I>, O: Output, const N: usize> Unpin
    for Task<'_, '_, I, P, C, O, N>
{
}

impl<'d, I: catalogs::Catalog, P: api::Query<C, O::Row>, C: Program<I>, O: Output, const N: usize>
    Fiber<'d> for Task<'_, 'd, I, P, C, O, N>
{
    type Output = Result<O::Result, Error>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        let event = Self::drive::<()>(&this.source, &mut this.phase, cx);
        event.map_ok(|event| match event {
            Break(value) => value,
            Continue(row) => match row {},
        })
    }
}

impl<
    'r,
    'd,
    I: catalogs::Catalog,
    P: api::Query<C, R>,
    C: Program<I>,
    R: row::Decode,
    const N: usize,
> sql::Cursor<'r, 'd> for Task<'_, 'd, I, P, C, Borrow<R>, N>
{
    type Row = R::Borrowed<'r>;
    type Error = Error;

    fn next(&'r mut self) -> impl Fiber<'d, Output = Result<Option<Self::Row>, Error>> {
        let source = &self.source;
        let mut loan = Some(&mut self.phase);
        PollFn::new(move |cx| {
            let Some(phase) = loan.as_deref_mut() else {
                return Poll::Pending;
            };
            let result = ready!(Self::drive::<Borrow<R>>(source, phase, cx));
            loan = None;
            Poll::Ready(result.map(ControlFlow::continue_value))
        })
    }

    fn finish(self) -> impl Fiber<'d, Output = Result<(), Error>> {
        self
    }
}

impl<I, P, C, O, const N: usize> Drop for Task<'_, '_, I, P, C, O, N>
where
    I: catalogs::Catalog,
    C: Program<I>,
    O: Output,
{
    fn drop(&mut self) {
        let Phase::Active(_state, resume, mut claim) = mem::replace(&mut self.phase, Phase::Done)
        else {
            return;
        };
        let (sql, program) = &self.source;
        let work = &sql.source.work;
        let tx = sql.tx;
        if matches!(resume, Resume::Retry) {
            if C::PARAMETERS != 0 {
                claim.ready().select(program).clear_for::<I, C>();
            }
        } else if let Err(fault) = claim.ready().select(program).reset::<I, C, N>(tx, work) {
            work.health.defer(fault.charged(work).error());
        }
        claim.finish();
    }
}
