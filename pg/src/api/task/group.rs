use crate::port::Instance;
use crate::{
    api::{
        results::{GroupFailure, GroupResult, Row, group::Outcome},
        task::raw::{Group, Phase},
    },
    port::{
        pool::slot::raw::Receiving as Registered,
        replies::{self, groups},
    },
    reply::{Error, group::Ledger},
};
use cartel_core::deadline;
use dope::core::executor::task as fiber;
use dope::{core::driver::route::KeyTag, manifold::client::conn};
use o3::{base::cell::region, depot::array::init};
use std::{
    mem::{ManuallyDrop, MaybeUninit},
    ops::ControlFlow,
    task::{Poll, ready},
};

type Output<'port, 'd, T, const ID: u8, const N: usize> = GroupResult<'port, 'd, T, N, ID>;
type Command<'port, 'd, T> = Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>>;
type Receiving<'port, 'd, const ID: u8, const N: usize> =
    Registered<'port, 'd, conn::Id<'d, KeyTag<ID>>, groups::Owner<'port, 'd>, N>;

impl<'d> From<replies::ReplyFailure<'d>>
    for Outcome<std::convert::Infallible, replies::ReplyFailure<'d>>
{
    fn from(cause: replies::ReplyFailure<'d>) -> Self {
        match cause {
            error @ replies::ReplyFailure::Server(_) => Self::Failed(error),
            replies::ReplyFailure::GroupServer => Self::Server,
            replies::ReplyFailure::Failed(crate::Error::Skipped) => Self::Skipped,
            error @ replies::ReplyFailure::Failed(_) => Self::Interrupted(error),
        }
    }
}

impl From<o3::mem::rc::Error> for Outcome<std::convert::Infallible, replies::ReplyFailure<'_>> {
    fn from(cause: o3::mem::rc::Error) -> Self {
        Self::Failed(replies::ReplyFailure::Failed(crate::Error::ResponseRetain(
            cause,
        )))
    }
}

mod raw {
    use super::*;
    use std::ptr;

    fn take<'port, 'd, T>(
        command: replies::Registration<'port, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Outcome<Row<'port, 'd, T>, replies::ReplyFailure<'d>> {
        let outcome = match command
            .poll_first::<Outcome<std::convert::Infallible, replies::ReplyFailure<'d>>>(token, None)
        {
            Poll::Pending => Outcome::Unobserved,
            Poll::Ready(Ok(Some(node))) => {
                Outcome::Completed(Row::from(replies::Payload::from_node(node)))
            }
            Poll::Ready(Ok(None)) => {
                Outcome::Failed(replies::ReplyFailure::Failed(crate::Error::NotFound))
            }
            Poll::Ready(Err(error)) => match error {
                Outcome::Completed(never) => match never {},
                Outcome::Failed(error) => Outcome::Failed(error),
                Outcome::Interrupted(error) => Outcome::Interrupted(error),
                Outcome::Server => Outcome::Server,
                Outcome::Skipped => Outcome::Skipped,
                Outcome::Unobserved => Outcome::Unobserved,
            },
        };
        command.retire();
        outcome
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        T,
        const ID: u8,
        const N: usize,
        D: crate::api::Route<'d, ID>,
    > fiber::Fiber<'d> for Group<'app, 'port, 'd, I, T, D, ID, N>
    {
        type Output = Output<'port, 'd, T, ID, N>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, cx) = call.into_parts();
            let this = this.project();
            let port = *this.port;
            let waiter = this.waiter.as_ref();
            let receiving: &mut Receiving<'port, 'd, ID, N>;
            let lane;
            let mut sync = None;
            let cause = 'response: {
                'admitted: {
                    let error = match *this.phase {
                        Phase::Failed => {
                            // SAFETY: the matched constructor-error phase contains only this Copy error.
                            let error = unsafe { this.value.failed };
                            *this.phase = Phase::Empty;
                            Error::from(error)
                        }
                        Phase::Encoded => {
                            let error = 'encoded: {
                                // SAFETY: Encoded owns its initialized alarm.
                                if deadline::poll(
                                    unsafe { this.alarm.assume_init_ref() },
                                    Some(&port.deadline.window),
                                    cx,
                                )
                                .is_ready()
                                {
                                    waiter.unregister();
                                    *this.phase = Phase::Empty;
                                    unsafe { ManuallyDrop::drop(&mut this.value.active.encoded) };
                                    break 'encoded crate::Error::RequestTimeout(
                                        deadline::Elapsed::new(deadline::RequestPhase::Admission),
                                    )
                                    .into();
                                }
                                match ready!(unsafe {
                                    crate::port::pool::slot::raw::register::<
                                        I,
                                        D,
                                        o3::buffer::pool::Span,
                                        _,
                                        conn::Id<'d, KeyTag<ID>>,
                                        ID,
                                        N,
                                    >(
                                        port, &mut *this.value.active, cx, waiter
                                    )
                                }) {
                                    Ok(()) => {
                                        *this.phase = Phase::Receiving;
                                        waiter.unregister();
                                        receiving = unsafe { &mut *this.value.active.receiving };
                                        break 'admitted;
                                    }
                                    Err(error) => {
                                        *this.phase = Phase::Empty;
                                        unsafe {
                                            ManuallyDrop::drop(&mut this.value.active.encoded)
                                        };
                                        error
                                    }
                                }
                            };
                            // Timeout and failed registration have discharged the encoded owner.
                            unsafe { this.alarm.assume_init_drop() };
                            error
                        }
                        _ => {
                            // SAFETY: Group's private transitions and affine polling leave only Receiving.
                            receiving = unsafe { &mut *this.value.active.receiving };
                            if deadline::poll(unsafe { this.alarm.assume_init_ref() }, None, cx)
                                .is_ready()
                            {
                                lane = receiving.3.lane();
                                break 'response Some(crate::Error::RequestTimeout(
                                    deadline::Elapsed::new(deadline::RequestPhase::Response),
                                ));
                            }
                            break 'admitted;
                        }
                    };
                    return Poll::Ready(Err(GroupFailure {
                        outcomes: [const { Outcome::Unobserved }; N],
                        diagnostics: Ledger::empty(),
                        sync: None,
                        cause: Some(error),
                    }));
                }
                lane = receiving.3.lane();
                let wake = cx.completion();
                let result = ready!(receiving.3.poll_unit(cx.region_token(), Some(wake),));
                sync = Some(result.map_err(Error::from));
                // SAFETY: Ready consumes this exact registration; no later await can repeat it.
                unsafe { ptr::read(&receiving.3) }.retire();
                None
            };
            let (id, observer, commands, terminal) = receiving;
            let (token, state) = cx.driver().regions_mut();
            if sync.is_none()
                && let Poll::Ready(result) = terminal.poll_unit(token, None)
            {
                sync = Some(result.map_err(Error::from));
                // SAFETY: only the unobserved Sync remains live here.
                unsafe { ptr::read(terminal) }.retire();
            }
            let mut storage = MaybeUninit::uninit();
            let mut failures = MaybeUninit::<[Command<'port, 'd, T>; N]>::uninit();
            let mut rows = init::Guard::<_, N>::new(&mut storage);
            let collected = loop {
                let vacant = match rows.next() {
                    ControlFlow::Break(full) => break Ok(full),
                    ControlFlow::Continue(vacant) => vacant,
                };
                // SAFETY: this vacancy selects the next unconsumed command in the same N array.
                match take(unsafe { ptr::read(vacant.get_mut(commands)) }, token) {
                    Outcome::Completed(row) => rows = vacant.insert(row),
                    outcome => {
                        let initialized = vacant.as_slice().len() + 1;
                        // SAFETY: the array layouts agree; the two loops fill exactly the remaining slots.
                        let outputs: &mut [MaybeUninit<Command<'port, 'd, T>>; N] =
                            unsafe { &mut *failures.as_mut_ptr().cast() };
                        vacant.get_mut(outputs).write(outcome);
                        for (row, output) in vacant.into_iter().zip(outputs.iter_mut()) {
                            output.write(Outcome::Completed(row));
                        }
                        for (command, output) in commands
                            .iter_mut()
                            .zip(outputs.iter_mut())
                            .skip(initialized)
                        {
                            // SAFETY: the failed prefix consumed only the preceding commands.
                            output.write(take(unsafe { ptr::read(command) }, token));
                        }
                        break Err(());
                    }
                }
            };
            waiter.unregister();
            let diagnostics = groups::Access::snapshot(state, observer, lane);
            if sync.is_none() {
                // SAFETY: a pending Sync was not consumed by either observation above.
                unsafe { ptr::read(terminal) }.retire();
            }
            let id = *id;
            // SAFETY: command and Sync ownership is discharged; this is the sole observer edge.
            let observer = unsafe { ptr::read(observer) };
            *this.phase = Phase::Empty;
            let cause = match cause {
                Some(error) => {
                    // SAFETY: timeout retains the initialized alarm until this original release point.
                    unsafe { this.alarm.assume_init_drop() };
                    groups::Access::release(observer, lane);
                    port.shared.reconnect(id, error);
                    Some(Error::from(error))
                }
                None => {
                    groups::Access::release(observer, lane);
                    // SAFETY: ordinary completion drops the alarm after its observer.
                    unsafe { this.alarm.assume_init_drop() };
                    None
                }
            };
            match collected {
                Ok(rows)
                    if matches!(sync, Some(Ok(())))
                        && cause.is_none()
                        && diagnostics.is_empty() =>
                {
                    return Poll::Ready(Ok(rows.into_array()));
                }
                Ok(rows) => {
                    // SAFETY: the full guard and destination array have the same N positions.
                    let outputs: &mut [MaybeUninit<Command<'port, 'd, T>>; N] =
                        unsafe { &mut *failures.as_mut_ptr().cast() };
                    for (row, output) in rows.into_iter().zip(outputs.iter_mut()) {
                        output.write(Outcome::Completed(row));
                    }
                }
                Err(()) => {}
            }
            Poll::Ready(Err(GroupFailure {
                // SAFETY: either the complete rows or the failed-prefix path initialized every position.
                outcomes: unsafe { failures.assume_init() },
                diagnostics,
                sync,
                cause,
            }))
        }
    }
}
