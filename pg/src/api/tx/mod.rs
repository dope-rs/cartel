use crate::api::{
    self,
    request::{self, Quoted},
    sql,
    task::{
        self,
        lease::{Lease, Target},
    },
};
use crate::port::replies::groups::Collector;
use crate::port::{self, Instance, Key, Route, requests};
use crate::reply::Error;
use cartel_core::deadline;
use dope::core::client::Bound;
use dope::core::driver::schedule::clock::timer;
use dope::core::executor::task::{Fiber, context::PollCall, wait};
use dope::manifold::network::conn::egress::NonEmpty;
use o3::base::cell::region;
use o3::buffer::pool::Span;
use o3::depot::arena::pool;
use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    pin::Pin,
    ptr,
    task::{Poll, ready},
};

pub mod control;

type Held<'app, 'port, 'd, I, const ID: u8> =
    Lease<'app, 'port, 'd, I, port::Transaction<'d, ID>, ID>;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum Isolation {
    #[default]
    Default,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum AccessMode {
    #[default]
    Default,
    ReadWrite,
    ReadOnly,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Deferral {
    #[default]
    Default,
    Deferred,
}

pub struct Builder<'app, 'port: 'app, 'd: 'port, I, const ID: u8 = 0>
where
    I: Instance<Queries: 'd> + 'd,
{
    port: &'port port::Port<'d, I, ID>,
    bound: Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
    isolation: Isolation,
    access_mode: AccessMode,
    deferral: Deferral,
    timeout: Option<sql::Timeout>,
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Builder<'app, 'port, 'd, I, ID>
{
    pub fn new(client: api::Client<'app, 'port, 'd, I, ID>) -> Self {
        Self {
            port: client.port,
            bound: client.bound,
            isolation: Isolation::Default,
            access_mode: AccessMode::Default,
            deferral: Deferral::Default,
            timeout: None,
        }
    }

    pub fn isolation(mut self, level: Isolation) -> Self {
        self.isolation = level;
        self
    }

    pub fn read_only(mut self) -> Self {
        self.access_mode = AccessMode::ReadOnly;
        self
    }

    pub fn read_write(mut self) -> Self {
        self.access_mode = AccessMode::ReadWrite;
        self
    }

    pub fn deferrable(mut self) -> Self {
        self.deferral = Deferral::Deferred;
        self
    }

    pub fn timeout(mut self, time: sql::Timeout) -> Self {
        self.timeout = Some(time);
        self
    }

    pub fn begin(
        self,
    ) -> impl Fiber<'d, Output = Result<Guard<Held<'app, 'port, 'd, I, ID>>, Error<'d, ID>>> {
        let Self {
            port,
            bound,
            isolation: level,
            access_mode: mode,
            deferral,
            timeout,
        } = self;
        dope_fiber::fiber!('d => async move {
            let begin = request::Request::begin(level, mode, deferral);
            let target = task::raw::begin(port, bound, begin).await?;
            let lease = Lease::new(port, bound, target);
            if port.shared.held(lease.target()).is_none() {
                let error = crate::Error::Protocol(crate::protocol::Reason::TransactionLease);
                lease.abort(error);
                return Err(error.into());
            }
            let guard = Guard { lease, name: () };
            if let Some(time) = timeout {
                let port = guard.lease.port;
                let bound = guard.lease.bound.borrow();
                let target = guard.lease.target();
                let request = request::Request::timeout(time);
                task::raw::request::<I, _, api::ExtractUnit<ID>, false, ID>(
                    port, bound, target, request, (), port.deadline,
                ).await?;
            }
            Ok(guard)
        })
    }
}

#[must_use = "finish the operation to preserve its connection"]
pub struct Guard<L, N = ()> {
    lease: L,
    name: N,
}

/// The operation or transaction finalization failed, retaining both causes
/// when rollback also fails.
#[derive(Debug)]
pub enum FinishError<E, F> {
    Operation(E),
    Commit(F),
    Rollback { operation: E, rollback: F },
}

const _: () = assert!(mem::size_of::<Deferral>() == mem::size_of::<bool>());
const _: () = assert!(mem::align_of::<Deferral>() == mem::align_of::<bool>());

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8, T, N>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, N>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub fn query(&self) -> api::Client<'_, 'port, 'd, I, ID, T> {
        api::Client {
            port: self.lease.port,
            bound: self.lease.bound.borrow(),
            target: self.lease.target(),
            input: (),
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>>
{
    pub fn commit(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, End::Commit)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        finish(self.lease, End::Rollback)
    }

    /// Commits success or rolls back failure after the operation releases its guard borrow.
    /// Shares `commit` and `rollback` settlement and cancellation, retaining both errors
    /// when an unsuccessful operation is followed by an unsuccessful rollback.
    pub fn finish<T, E>(
        self,
        outcome: Result<T, E>,
    ) -> impl Fiber<'d, Output = Result<T, FinishError<E, Error<'d, ID>>>> {
        let end = match &outcome {
            Ok(_) => End::Commit,
            Err(_) => End::Rollback,
        };
        let finish = finish(self.lease, end);
        dope_fiber::fiber!('d => async move {
            match (outcome, finish.await) {
                (Ok(value), Ok(())) => Ok(value),
                (Ok(_), Err(error)) => Err(FinishError::Commit(error)),
                (Err(error), Ok(())) => Err(FinishError::Operation(error)),
                (Err(operation), Err(rollback)) => {
                    Err(FinishError::Rollback { operation, rollback })
                }
            }
        })
    }

    pub fn savepoint<'tx>(
        &'tx mut self,
        name: crate::Identifier,
    ) -> impl Fiber<
        'd,
        Output = Result<Guard<Held<'tx, 'port, 'd, I, ID>, crate::Identifier>, Error<'d, ID>>,
    > {
        let port = self.lease.port;
        let bound = self.lease.bound.borrow();
        let target = self.lease.target();
        dope_fiber::fiber!('d => async move {
            let request = request::Quoted::Savepoint.request(&name);
            let selected = task::raw::request::<I, _, api::ExtractUnit<ID>, true, ID>(
                port, bound, target, request, (), port.deadline,
            ).await?;
            Ok(Guard::named(Lease::new(port, bound, target.pin(selected)), name))
        })
    }

    pub fn cancel_token(&self) -> Option<control::CancelToken<'_, 'd, ID>> {
        let port = self.lease.port;
        let target = self.lease.target().conn;
        let (backend, pid) = Key::cancel(&port.shared, target)?;
        let wake = port.lifecycle.cancel.ready_target()?;
        Some(control::CancelToken {
            lifecycle: &port.lifecycle,
            backend,
            pid,
            wake,
        })
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, T, const ID: u8>
    Guard<Lease<'app, 'port, 'd, I, T, ID>, crate::Identifier>
where
    T: Target<'d, ID> + Route<'d, ID>,
{
    pub(in crate::api) fn named(
        lease: Lease<'app, 'port, 'd, I, T, ID>,
        name: crate::Identifier,
    ) -> Self {
        Self { lease, name }
    }

    fn dispatch(
        &self,
        request: request::Request<'_>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> + use<'app, 'port, 'd, I, T, ID> {
        let target = self.lease.target();
        let port = self.lease.port;
        let bound = self.lease.bound;
        task::raw::request::<I, _, api::ExtractUnit<ID>, false, ID>(
            port,
            bound,
            target,
            request,
            (),
            port.deadline,
        )
    }

    fn close(
        lease: Lease<'app, 'port, 'd, I, T, ID>,
        closing: impl Fiber<'d, Output = Result<(), Error<'d, ID>>>,
    ) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            closing.await?;
            lease.settle();
            Ok(())
        })
    }

    pub fn channel(&self) -> &str {
        &self.name
    }

    pub fn unlisten(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::Unlisten.request(&self.name));
        Self::close(self.lease, closing)
    }
}

impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Guard<Held<'app, 'port, 'd, I, ID>, crate::Identifier>
{
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn release(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let closing = self.dispatch(Quoted::ReleaseSavepoint.request(&self.name));
        Self::close(self.lease, closing)
    }

    pub fn rollback(self) -> impl Fiber<'d, Output = Result<(), Error<'d, ID>>> {
        let rollback = self.dispatch(Quoted::RollbackToSavepoint.request(&self.name));
        dope_fiber::fiber!('d => async move {
            rollback.await?;
            self.dispatch(Quoted::ReleaseSavepoint.request(&self.name)).await?;
            self.lease.settle();
            Ok(())
        })
    }

    pub fn savepoint<'parent>(
        &'parent mut self,
        name: crate::Identifier,
    ) -> impl Fiber<
        'd,
        Output = Result<Guard<Held<'parent, 'port, 'd, I, ID>, crate::Identifier>, Error<'d, ID>>,
    > {
        let port = self.lease.port;
        let bound = self.lease.bound.borrow();
        let target = self.lease.target();
        let request = Quoted::Savepoint.request(&name);
        let opening = task::raw::request::<I, _, api::ExtractUnit<ID>, true, ID>(
            port,
            bound,
            target,
            request,
            (),
            port.deadline,
        );
        dope_fiber::fiber!('d => async move {
            let target = target.pin(opening.await?);
            Ok(Guard::named(Lease::new(port, bound, target), name))
        })
    }
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Phase {
    Empty,
    Initial,
    Encoded,
    Receiving,
    Settled,
    SettleFailed,
    Rejected,
}

enum End {
    Commit,
    Rollback,
}

union Value<'port, 'd: 'port, const ID: u8> {
    initial: ManuallyDrop<(port::Transaction<'d, ID>, End)>,
    active: ManuallyDrop<
        port::raw::Transfer<
            (
                port::Transaction<'d, ID>,
                NonEmpty<Span>,
                requests::Boundary,
            ),
            port::raw::Receiving<
                'port,
                'd,
                port::Finalizing<'d, ID>,
                [pool::raw::Shared<'port, region::Value<region::Identity<'d, 1>, Collector>>; 0],
                0,
            >,
        >,
    >,
    settled: port::Finalizing<'d, ID>,
    settle_failed: ManuallyDrop<(port::Finalizing<'d, ID>, Error<'d, ID>)>,
    rejected: ManuallyDrop<(port::Transaction<'d, ID>, timer::Exhausted)>,
}

#[pin_project::pin_project(PinnedDrop)]
struct Finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> {
    port: &'port port::Port<'d, I, ID>,
    phase: Phase,
    value: Value<'port, 'd, ID>,
    alarm: MaybeUninit<timer::Alarm<'d>>,
    #[pin]
    waiter: wait::Waiter<'app, 'd>,
}

fn finish<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>(
    lease: Lease<'app, 'port, 'd, I, port::Transaction<'d, ID>, ID>,
    end: End,
) -> Finish<'app, 'port, 'd, I, ID> {
    let port = lease.port;
    let reserved = port.deadline.into_parts().0.try_alarm();
    let target = lease.settle();
    match reserved {
        Ok(alarm) => Finish {
            port,
            phase: Phase::Initial,
            value: Value {
                initial: ManuallyDrop::new((target, end)),
            },
            alarm: MaybeUninit::new(alarm),
            waiter: wait::Waiter::new(),
        },
        Err(error) => Finish {
            port,
            phase: Phase::Rejected,
            value: Value {
                rejected: ManuallyDrop::new((target, error)),
            },
            alarm: MaybeUninit::uninit(),
            waiter: wait::Waiter::new(),
        },
    }
}

unsafe fn cancel<'port, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8>(
    phase: Phase,
    value: &mut Value<'port, 'd, ID>,
    port: &port::Port<'d, I, ID>,
) {
    match phase {
        Phase::Initial => {
            let target = unsafe { value.initial.0 };
            unsafe { ManuallyDrop::drop(&mut value.initial) };
            target.abort(port, crate::Error::Closed);
        }
        Phase::Encoded => {
            let target = unsafe { value.active.encoded.0 };
            unsafe { ManuallyDrop::drop(&mut value.active.encoded) };
            target.abort(port, crate::Error::Closed);
        }
        Phase::Receiving => {
            let active = unsafe { &mut *value.active.receiving };
            active.target.abort(port, crate::Error::Closed);
            unsafe { ptr::read(&active.terminal) }.retire();
        }
        Phase::Settled => unsafe { value.settled }.abort(port, crate::Error::Closed),
        Phase::SettleFailed => {
            let (target, error) = unsafe { &mut *value.settle_failed };
            target.abort(port, crate::Error::Closed);
            unsafe { ptr::drop_in_place(error) };
        }
        Phase::Rejected => {
            unsafe { value.rejected.0 }.abort(port, crate::Error::Closed);
            unsafe { ManuallyDrop::drop(&mut value.rejected) };
        }
        Phase::Empty => {}
    }
}

#[pin_project::pinned_drop]
impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, const ID: u8> PinnedDrop
    for Finish<'app, 'port, 'd, I, ID>
{
    fn drop(self: Pin<&mut Self>) {
        let this = self.project();
        let phase = mem::replace(this.phase, Phase::Empty);
        unsafe { cancel(phase, this.value, *this.port) };
        if !matches!(phase, Phase::Empty | Phase::Rejected) {
            unsafe { this.alarm.assume_init_drop() };
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, I, const ID: u8> Fiber<'d> for Finish<'app, 'port, 'd, I, ID>
where
    I: Instance<Queries: 'd> + 'd,
{
    type Output = Result<(), Error<'d, ID>>;

    fn poll(call: PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.project();
        let port = *this.port;
        let waiter = this.waiter.as_ref();

        if let Phase::Rejected = *this.phase {
            let (target, error) = unsafe { *this.value.rejected };
            *this.phase = Phase::Empty;
            let cause = crate::Error::Deadline(error);
            target.abort(port, cause);
            waiter.unregister();
            return Poll::Ready(Err(cause.into()));
        }

        let failure = 'failed: loop {
            let phase = *this.phase;
            let alarm = unsafe { this.alarm.assume_init_ref() };
            let window = match phase {
                Phase::Initial => Some(&port.deadline.window),
                _ => None,
            };
            let expired = deadline::poll(alarm, window, cx);
            if expired.is_ready() {
                let point = match phase {
                    Phase::Encoded => deadline::RequestPhase::Admission,
                    Phase::Receiving => deadline::RequestPhase::Response,
                    _ => deadline::RequestPhase::Settlement,
                };
                let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
                *this.phase = Phase::Empty;
                unsafe { this.alarm.assume_init_drop() };
                let failure = match phase {
                    Phase::Initial => {
                        unsafe { this.value.initial.0.abort(port, cause) };
                        cause.into()
                    }
                    Phase::Encoded => {
                        let (target, frame, _) = unsafe { &mut *this.value.active.encoded };
                        unsafe { ptr::drop_in_place(frame) };
                        target.abort(port, crate::Error::Closed);
                        cause.into()
                    }
                    Phase::Receiving => {
                        let port::raw::Receiving {
                            target,
                            terminal: entry,
                            ..
                        } = unsafe { &mut *this.value.active.receiving };
                        unsafe { ptr::read(entry) }.retire();
                        target.abort(port, cause);
                        cause.into()
                    }
                    Phase::Settled => {
                        unsafe { this.value.settled.abort(port, cause) };
                        cause.into()
                    }
                    _ => {
                        // SAFETY: the remaining live phase owns the target and first error.
                        let (target, error) = unsafe { &mut *this.value.settle_failed };
                        target.abort(port, cause);
                        unsafe { ptr::read(error) }
                    }
                };
                waiter.unregister();
                return Poll::Ready(Err(failure));
            }

            let (target, first) = 'settlement: {
                let active = match phase {
                    Phase::Initial => {
                        let (target, end) = unsafe { &*this.value.initial };
                        if let Err(error) = ready!(port.poll_idle(*target, waiter, cx)) {
                            break 'failed error;
                        }
                        let (stmt, boundary) = match end {
                            End::Commit => {
                                (request::Request::raw("COMMIT"), requests::Boundary::Commit)
                            }
                            End::Rollback => {
                                (request::Request::raw("ROLLBACK"), requests::Boundary::Close)
                            }
                        };
                        let target = *target;
                        let frame = match stmt.encode(&port.requests.frames, ()) {
                            Ok(frame) => frame,
                            Err(error) => break 'failed error.into(),
                        };
                        *this.value = Value {
                            active: ManuallyDrop::new(port::raw::Transfer {
                                encoded: ManuallyDrop::new((target, frame, boundary)),
                            }),
                        };
                        *this.phase = Phase::Encoded;
                        continue 'failed;
                    }
                    Phase::Encoded => {
                        match ready!(unsafe {
                            port::raw::register::<
                                I,
                                port::Transaction<'d, ID>,
                                Span,
                                requests::Boundary,
                                port::Finalizing<'d, ID>,
                                ID,
                                0,
                            >(port, &mut *this.value.active, cx, waiter)
                        }) {
                            Ok(()) => {
                                *this.phase = Phase::Receiving;
                                waiter.unregister();
                            }
                            Err(error) => {
                                *this.phase = Phase::Empty;
                                unsafe { cancel(Phase::Encoded, this.value, port) };
                                break 'failed error;
                            }
                        };
                        unsafe { &mut *this.value.active.receiving }
                    }
                    Phase::Receiving => unsafe { &mut *this.value.active.receiving },
                    Phase::Settled => {
                        break 'settlement (unsafe { this.value.settled }, None);
                    }
                    _ => {
                        // SAFETY: the remaining live phase owns the target and first error.
                        let (target, error) = unsafe { &mut *this.value.settle_failed };
                        break 'settlement (*target, Some(error));
                    }
                };
                let port::raw::Receiving {
                    target,
                    terminal: entry,
                    ..
                } = active;
                let wake = cx.completion();
                let outcome =
                    ready!(entry.poll_unit(cx.region_token(), Some(wake))).map_err(Error::from);
                let target = *target;
                unsafe { ptr::read(entry) }.retire();
                match outcome {
                    Ok(()) => {
                        this.value.settled = target;
                        *this.phase = Phase::Settled;
                    }
                    Err(error) => {
                        this.value.settle_failed = ManuallyDrop::new((target, error));
                        *this.phase = Phase::SettleFailed;
                    }
                }
                continue 'failed;
            };

            let outcome = ready!(port.shared.poll_settled(target.0, waiter, cx));
            *this.phase = Phase::Empty;
            let result = match outcome {
                Ok(mode) => {
                    waiter.unregister();
                    unsafe { this.alarm.assume_init_drop() };
                    match mode {
                        port::Settlement::Reusable => Ok(()),
                        port::Settlement::Lost => Err(crate::Error::Closed.into()),
                    }
                }
                Err(error) => {
                    waiter.unregister();
                    unsafe { this.alarm.assume_init_drop() };
                    target.abort(port, crate::Error::Closed);
                    Err(Error::Wait(error))
                }
            };
            return Poll::Ready(match first {
                Some(error) => Err(unsafe { ptr::read(error) }),
                None => result,
            });
        };

        waiter.unregister();
        unsafe { this.alarm.assume_init_drop() };
        let phase = mem::replace(this.phase, Phase::Empty);
        unsafe { cancel(phase, this.value, port) };
        Poll::Ready(Err(failure))
    }
}
