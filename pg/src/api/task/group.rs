use crate::port::Instance;
use std::{
    convert::Infallible, marker::PhantomData, mem::{self, ManuallyDrop, MaybeUninit},
    ops::ControlFlow, pin::Pin, task::{Poll, ready},
};
use cartel_core::{deadline, reply::recv};
use dope::{
    core::driver::{route::KeyTag, schedule::clock::timer},
    manifold::client::conn,
};
use dope_fiber::{abi, context, wait};
use o3::{
    base::cell::region,
    depot::{arena::pool::{Unique, shared}, array::init},
};
use crate::{
    api::{
        self,
        results::{GroupFailure, GroupResult, Row, group::{Diagnostics, Outcome}},
    },
    port::{replies::{self, groups}, requests},
    reply::{Error, group::Ledger},
};

type Output<'port, 'd, T, const ID: u8, const N: usize> =
    GroupResult<'d, Row<replies::Payload<'port, 'd>, T>, Ledger<'port>, N, ID>;
type Command<'port, 'd, T> =
    Outcome<Row<replies::Payload<'port, 'd>, T>, replies::ReplyFailure<'d>>;
type Encoded<'port, 'd, D> = (
    D, requests::Complete<'d>,
    Unique<'port, shared::Resident<groups::State<'d>>, (), shared::Initialized>,
);
type Receiving<'port, 'd, const ID: u8, const N: usize> = (
    conn::Id<'d, KeyTag<ID>>, groups::Owner<'port, 'd>,
    [replies::Registration<'port, 'd>; N], replies::Registration<'port, 'd>,
);

#[repr(u8)]
enum Phase { Empty = 0, Encoded = Active::Encoded as u8, Receiving = Active::Receiving as u8, Failed = Active::Failed as u8 }
#[repr(u8)]
enum Active { Encoded = 1, Receiving = 2, Failed = 3 }

#[pin_project::pin_project(PinnedDrop)]
pub(in crate::api) struct Group<
    'app, 'port: 'app, 'd: 'port, B: ?Sized,
    I: Instance<Queries: 'd> + 'd, T, const ID: u8, const N: usize,
    D: Copy + Into<Option<api::Target<'d, ID>>>,
> {
    client: api::Context<'app, 'port, 'd, B, I, ID>,
    phase: Phase,
    value: crate::api::task::raw::Values<
        Infallible, Encoded<'port, 'd, D>, Receiving<'port, 'd, ID, N>, crate::Error,
    >,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    schema: PhantomData<fn() -> T>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

impl<
    'app, 'port: 'app, 'd: 'port, B: ?Sized,
    I: Instance<Queries: 'd> + 'd, T, const ID: u8, const N: usize,
    D: Copy + Into<Option<api::Target<'d, ID>>>,
> Group<'app, 'port, 'd, B, I, T, ID, N, D> {
    pub(in crate::api) fn new(
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        next: Result<(
            requests::Complete<'d>,
            Unique<'port, shared::Resident<groups::State<'d>>, (), shared::Initialized>,
        ), crate::Error>,
        clock: impl deadline::Start<'d>,
    ) -> Self {
        const { assert!(N > 0 && N < u32::MAX as usize) };
        match next {
            Err(error) => Self {
                client,
                phase: Phase::Failed,
                value: crate::api::task::raw::Values { failed: error },
                alarm: MaybeUninit::uninit(),
                schema: PhantomData,
                waiter: wait::Waiter::new(),
            },
            Ok((frame, collector)) => match clock.reserve() {
                Ok(alarm) => Self {
                    client,
                    phase: Phase::Encoded,
                    value: crate::api::task::raw::Values {
                        encoded: ManuallyDrop::new((target, frame, collector)),
                    },
                    alarm: MaybeUninit::new(alarm),
                    schema: PhantomData,
                    waiter: wait::Waiter::new(),
                },
                Err(cause) => {
                    drop(frame);
                    drop(collector);
                    Self {
                        client,
                        phase: Phase::Failed,
                        value: crate::api::task::raw::Values { failed: crate::Error::Deadline(cause) },
                        alarm: MaybeUninit::uninit(),
                        schema: PhantomData,
                        waiter: wait::Waiter::new(),
                    }
                }
            },
        }
    }
}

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

impl From<o3::mem::rc::Error>
    for Outcome<std::convert::Infallible, replies::ReplyFailure<'_>>
{
    fn from(cause: o3::mem::rc::Error) -> Self {
        Self::Failed(replies::ReplyFailure::Failed(crate::Error::ResponseRetain(cause)))
    }
}

mod raw {
    use super::*;
    use o3::mem::slot;
    use std::ptr;

    fn take<'port, 'd, T>(
        command: replies::Registration<'port, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Outcome<Row<replies::Payload<'port, 'd>, T>, replies::ReplyFailure<'d>> {
        let outcome = match command.poll_first::<
            Outcome<std::convert::Infallible, replies::ReplyFailure<'d>>,
        >(token, None) {
            Poll::Pending => Outcome::Unobserved,
            Poll::Ready(Ok(Some(node))) =>
                Outcome::Completed(Row::from(replies::Payload::from_node(node))),
            Poll::Ready(Ok(None)) =>
                Outcome::Failed(replies::ReplyFailure::Failed(crate::Error::NotFound)),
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
        'app, 'port: 'app, 'd: 'port, B: ?Sized,
        I: Instance<Queries: 'd> + 'd, T, const ID: u8, const N: usize,
        D: Copy + Into<Option<api::Target<'d, ID>>>,
    > abi::Fiber<'d> for Group<'app, 'port, 'd, B, I, T, ID, N, D> {
        type Output = Output<'port, 'd, T, ID, N>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let client = *this.client;
            let port = client.port;
            let waiter = this.waiter.as_ref();
            // SAFETY: the sealed one-shot PollCall never invokes this task after Ready.
            let active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
            let receiving: &mut Receiving<'port, 'd, ID, N>;
            let lane;
            let mut sync = None;
            let cause = 'response: {
                'admitted: {
                    let error = match active {
                        Active::Failed => {
                            // SAFETY: the matched constructor-error phase contains only this Copy error.
                            let error = unsafe { this.value.failed };
                            *this.phase = Phase::Empty;
                            Error::from(error)
                        }
                        Active::Encoded => {
                            let error = 'encoded: {
                                // SAFETY: Encoded owns its initialized alarm.
                                if deadline::poll(
                                    unsafe { this.alarm.assume_init_ref() },
                                    Some(&port.deadline.window), cx.as_mut(),
                                ).is_ready() {
                                    waiter.unregister();
                                    break 'encoded crate::Error::RequestTimeout(
                                        deadline::Elapsed::new(deadline::RequestPhase::Admission),
                                    ).into();
                                }
                                let (target, frame, collector) = unsafe { &mut *this.value.encoded };
                                let mut admission = match port.admission((*target).into(), cx.as_mut(), waiter) {
                                    Ok(admission) => admission,
                                    Err(error) => break 'encoded error,
                                };
                                loop {
                                    let (id, source, grant, permit, reserved) = match ready!(
                                        port.poll_candidate::<()>(
                                            &mut admission, requests::Boundary::Group, cx.as_mut(), waiter,
                                        )
                                    ) {
                                        Ok(candidate) => candidate,
                                        Err(error) => break 'encoded error,
                                    };
                                    let lane = port.lane(id.lane());
                                    let cause = 'registration: {
                                        let diagnostic = match lane.try_reserve(collector.get_mut().usage()) {
                                            Ok(reserved) => reserved,
                                            Err(cause) => break 'registration recv::attach::Error::Payload(cause),
                                        };
                                        let mut vacancies = MaybeUninit::uninit();
                                        let region = cx.as_mut().region_token();
                                        let (commands, terminal, plan, order) =
                                            match lane.reserve_group::<N>(region, &mut vacancies) {
                                                Ok(admitted) => admitted,
                                                Err(cause) => break 'registration cause,
                                            };
                                        mem::forget(diagnostic);
                                        // SAFETY: all admission succeeded; this matched field is consumed once.
                                        let (observer, owner) = unsafe { ptr::read(collector) }.freeze_pair();
                                        let group = ptr::NonNull::from(&*owner);
                                        let batch = permit.batch();
                                        let mut registrations =
                                            MaybeUninit::<[replies::Registration<'port, 'd>; N]>::uninit();
                                        // SAFETY: the layouts agree; the concrete Full iterator writes all N destinations.
                                        let destinations: &mut [MaybeUninit<replies::Registration<'port, 'd>>; N] =
                                            unsafe { &mut *registrations.as_mut_ptr().cast() };
                                        let mut chain = o3::depot::arena::linked::fifo::ends::Exclusive::empty();
                                        let mut previous = None;
                                        for (index, (vacant, destination)) in
                                            commands.into_iter().zip(destinations.iter_mut()).enumerate()
                                        {
                                            let tag = replies::Tag {
                                                batch,
                                                kind: if index + 1 == N {
                                                    replies::Kind::Last(index as u32, group)
                                                } else {
                                                    replies::Kind::Group(index as u32, group)
                                                },
                                            };
                                            // SAFETY: each original vacancy is installed once under this unchanged plan.
                                            let (registration, next) = unsafe {
                                                lane.install_group(
                                                    vacant, &plan, recv::Accepted::First, tag,
                                                    &mut chain, previous.take(),
                                                )
                                            };
                                            destination.write(registration);
                                            previous = Some(next);
                                        }
                                        // SAFETY: this is the separately reserved final slot of the same plan.
                                        let (sync, _) = unsafe {
                                            lane.install_group(
                                                terminal, &plan, recv::Accepted::Unit,
                                                replies::Tag {
                                                    batch,
                                                    kind: replies::Kind::Sync(owner.into_raw()),
                                                },
                                                &mut chain, previous,
                                            )
                                        };
                                        // SAFETY: the disjoint chain now owns all N commands and its final Sync.
                                        unsafe { lane.append_group(plan, order, &mut chain) };
                                        // SAFETY: both concrete iterators have exactly N positions; every destination was written.
                                        let commands = unsafe { registrations.assume_init() };
                                        let depth = lane.depth(region);
                                        *this.phase = Phase::Empty;
                                        // SAFETY: this same Encoded field still owns the initialized frame.
                                        let frame = unsafe {
                                            slot::Vacant::new(
                                                &mut *ptr::from_mut(frame).cast::<MaybeUninit<requests::Complete<'d>>>(),
                                            ).assume_init()
                                        };
                                        port.publish_request(source, permit, reserved, frame, depth, region, waiter);
                                        this.value.receiving = ManuallyDrop::new((id, observer, commands, sync));
                                        *this.phase = Phase::Receiving;
                                        receiving = unsafe { &mut *this.value.receiving };
                                        break 'admitted;
                                    };
                                    drop(reserved);
                                    drop(permit);
                                    if let Err(error) = admission.reject(id, source, grant, cause, waiter) {
                                        break 'encoded error;
                                    }
                                }
                            };
                            *this.phase = Phase::Empty;
                            // SAFETY: every rejected candidate leaves both original fields initialized.
                            unsafe {
                                ManuallyDrop::drop(&mut this.value.encoded);
                                this.alarm.assume_init_drop();
                            }
                            error
                        }
                        Active::Receiving => {
                            // SAFETY: this matched phase owns these fields and its alarm.
                            receiving = unsafe { &mut *this.value.receiving };
                            if deadline::poll(
                                unsafe { this.alarm.assume_init_ref() }, None, cx.as_mut(),
                            ).is_ready() {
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
                        diagnostics: Ledger::empty(), sync: None, cause: Some(error),
                    }));
                }
                lane = receiving.3.lane();
                let wake = cx.as_ref().completion();
                let result = ready!(receiving.3.poll_unit(
                    cx.as_mut().region_token(), Some(wake),
                ));
                sync = Some(result.map_err(Error::from));
                // SAFETY: Ready consumes this exact registration; no later await can repeat it.
                unsafe { ptr::read(&receiving.3) }.retire();
                None
            };
            let (id, observer, commands, terminal) = receiving;
            let (token, state) = cx.driver().into_regions();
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
                        for (command, output) in
                            commands.iter_mut().zip(outputs.iter_mut()).skip(initialized)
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
            *this.phase = Phase::Empty;
            // SAFETY: command and Sync ownership is discharged; this is the sole observer edge.
            let observer = unsafe { ptr::read(observer) };
            let cause = match cause {
                Some(error) => {
                    // SAFETY: timeout retains the initialized alarm until this original release point.
                    unsafe { this.alarm.assume_init_drop() };
                    groups::Access::release(observer, lane);
                    port.shared.reconnect(*id, error);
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
                Ok(rows) if matches!(sync, Some(Ok(())))
                    && cause.is_none() && diagnostics.is_empty() =>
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
                diagnostics, sync, cause,
            }))
        }
    }

    #[pin_project::pinned_drop]
    impl<
        'app, 'port: 'app, 'd: 'port, B: ?Sized,
        I: Instance<Queries: 'd> + 'd, T, const ID: u8, const N: usize,
        D: Copy + Into<Option<api::Target<'d, ID>>>,
    > PinnedDrop for Group<'app, 'port, 'd, B, I, T, ID, N, D> {
        fn drop(self: Pin<&mut Self>) {
            let this = self.project();
            match *this.phase {
                Phase::Encoded => {
                    *this.phase = Phase::Empty;
                    // SAFETY: this phase owns the original encoded tuple and its initialized alarm.
                    unsafe {
                        ManuallyDrop::drop(&mut this.value.encoded);
                        this.alarm.assume_init_drop();
                    }
                }
                Phase::Receiving => {
                    // SAFETY: this phase owns every registration and its observer.
                    let (_, observer, commands, terminal) = unsafe { &mut *this.value.receiving };
                    let lane = terminal.lane();
                    *this.phase = Phase::Empty;
                    groups::Access::release(unsafe { ptr::read(observer) }, lane);
                    // SAFETY: pending Drop preserves observer, alarm, commands, Sync order.
                    unsafe { this.alarm.assume_init_drop() };
                    for command in commands {
                        unsafe { ptr::read(command) }.retire();
                    }
                    unsafe { ptr::read(terminal) }.retire();
                }
                Phase::Empty | Phase::Failed => {}
            }
        }
    }
}
