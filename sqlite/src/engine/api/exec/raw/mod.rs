mod rows;

use crate::{Error, api, catalogs, row, sql, sys};
use api::{
    exec::{Sql, active},
    stmt::control::Program,
    work,
};
use dope_core::executor::task::context::Continue::Permit;
use dope_core::executor::task::{
    Fiber, PollFn,
    context::{self, Context},
};
use o3::base::Either::{Left, Right};
use std::{
    convert::Infallible,
    marker, mem,
    ops::ControlFlow::{self, Break, Continue},
    ptr,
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
    sql: Sql<'call, 'd, I, N>,
    phase: Phase<'call, 'd, I, P, O>,
    program: marker::PhantomData<C>,
}

enum Phase<'s, 'd, I: catalogs::Catalog, P, O: Output> {
    Input(P, O::Input),
    Active((O, O::Scan), Resume, work::Claim<'s, 'd, I>),
    Done,
    Finished,
}

enum Resume {
    Retry,
    Rows,
}

type View<'r, O> = <<O as Output>::Scan as Scan<<O as Output>::Row>>::View<'r>;

impl<'s, 'd, I, P, C, O, const N: usize> Task<'s, 'd, I, P, C, O, N>
where
    I: catalogs::Catalog,
    P: api::Query<C, O::Row>,
    C: Program<I>,
    O: Output,
{
    pub(crate) fn new(sql: Sql<'s, 'd, I, N>, _: C, params: P, input: O::Input) -> Self {
        Self {
            sql,
            phase: Phase::Input(params, input),
            program: marker::PhantomData,
        }
    }

    /// A lending poll is issued only by next's exclusive, one-shot borrow of this phase.
    fn drive<'r, L, const LEND: bool>(
        sql: &'r Sql<'s, 'd, I, N>,
        phase: &mut Phase<'s, 'd, I, P, O>,
        cx: &mut Context<'_, 'd>,
        lend: impl Fn(View<'r, O>) -> Result<L, View<'r, O>>,
    ) -> Poll<Result<ControlFlow<O::Result, L>, Error>> {
        let source = sql.source;
        let work = &source.work;
        let config = &source.config;
        let (mut claim, input) = match mem::replace(phase, Phase::Done) {
            Phase::Input(params, input) => (sql.admit::<C>()?, Left((params, input))),
            Phase::Active(state, resume, claim) => (claim, Right((state, resume))),
            Phase::Finished => {
                *phase = Phase::Finished;
                return O::EOF.map(|value| Ok(Break(value)));
            }
            Phase::Done if O::EOF.is_ready() => return Poll::Ready(Err(Error::CursorClosed)),
            Phase::Done => return Poll::Pending,
        };
        let retry = &source.retry;
        let pending = matches!(input, Right((_, Resume::Retry)));
        let stmt = claim.select::<C>();
        let (mut state, mut resume, checked) = match input {
            Right((state, resume)) => {
                let checked = if pending {
                    let (now, wake) = active::sample(cx);
                    let Poll::Ready(result) = retry.poll(now, wake) else {
                        *phase = Phase::Active(state, resume, claim);
                        return Poll::Pending;
                    };
                    result
                } else {
                    Ok(())
                };
                (state, resume, checked)
            }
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
                        claim.finish();
                        return Poll::Ready(Err(error));
                    }
                };
                (state, Resume::Retry, Ok(()))
            }
        };
        let first = matches!(resume, Resume::Retry);
        let mut rewound = pending;
        let end = (|| {
            checked?;
            let stop = O::EOF.is_ready() && !LEND && C::READ_FIRST;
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
                // SAFETY: first-step admission holds for this VM. Only the one-shot
                // exclusive next loan returns a view, without stepping or resetting it.
                let value = unsafe { state.1.read::<false>(&mut *ptr::from_mut(stmt), config) };
                let value = match value.map(&lend) {
                    Ok(Ok(row)) => return Ok(Break(Poll::Ready(Continue(row)))),
                    Ok(Err(view)) => Ok(view),
                    Err(error) => Err(error),
                };
                value.and_then(|v| state.0.push(v, config))?;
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
                    // SAFETY: this admitted first row has a nonzero scan budget.
                    unsafe { scan.read::<true>(stmt, config) }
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
        let event = Self::drive::<Infallible, false>(&this.sql, &mut this.phase, cx, Err);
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
    R: row::raw::Decode,
    const N: usize,
> sql::Cursor<'r, 'd> for Task<'_, 'd, I, P, C, Borrow<R>, N>
{
    type Row = R::Borrowed<'r>;
    type Error = Error;

    fn next(&'r mut self) -> impl Fiber<'d, Output = Result<Option<Self::Row>, Error>> {
        let sql = &self.sql;
        let mut loan = Some(&mut self.phase);
        PollFn::new(move |cx| {
            let Some(phase) = loan.as_deref_mut() else {
                return Poll::Pending;
            };
            let result = ready!(Self::drive::<_, true>(sql, phase, cx, Ok));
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
        let work = &self.sql.source.work;
        let tx = self.sql.tx;
        if matches!(resume, Resume::Retry) {
            if C::PARAMETERS != 0 {
                claim.select::<C>().clear_for::<I, C>();
            }
        } else if let Err(fault) = claim.select::<C>().reset::<I, C, N>(tx, work) {
            work.health.defer(fault.charged(work).error());
        }
        claim.finish();
    }
}
