mod dispatch;
mod finish;
mod group;
pub(crate) mod lease;
pub(super) mod stream;

pub(crate) use dispatch::Due;
pub(in crate::api) use finish::raw::{End, finish};

pub(crate) mod raw {
    use super::lease;
    use crate::api::request as encode;
    use crate::{
        api::{self, results},
        port::{
            self, Instance,
            pool::slot::{
                Route,
                raw::{self as admission, Start},
            },
            replies,
        },
        reply::Error,
        schema,
    };
    use cartel_core::deadline;
    use dope::core::driver::schedule::clock::timer;
    use dope::core::executor::task::{self as fiber, wait};
    use dope::manifold::network::connection::egress::NonEmpty;
    use dope::{core::driver::route::KeyTag, manifold::client::conn};
    use o3::buffer::pool::Span;
    use std::{
        marker::PhantomData,
        mem::{self, ManuallyDrop, MaybeUninit},
        pin::Pin,
        ptr,
        task::{Poll, ready},
    };

    #[derive(Clone, Copy)]
    #[repr(u8)]
    pub(crate) enum Phase {
        Empty,
        Encoded,
        Receiving,
        Failed,
    }

    pub(crate) union Values<F, R> {
        pub(crate) active: ManuallyDrop<admission::Transfer<F, R>>,
        pub(crate) failed: crate::Error,
    }

    #[pin_project::pin_project(PinnedDrop)]
    pub struct Operation<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D,
        B,
        M: admission::Mode<'port, 'd, N>,
        G: lease::Target<'d, ID>,
        const RECOVER: bool,
        const ID: u8,
        const N: usize,
        K,
    > {
        pub(in crate::api) port: &'port port::Port<'d, I, ID>,
        pub(in crate::api) phase: Phase,
        pub(in crate::api) value:
            Values<(D, NonEmpty<B>, M), admission::Receiving<'port, 'd, G, M::Observer, N>>,
        pub(in crate::api) alarm: MaybeUninit<timer::Alarm<'d>>,
        marker: PhantomData<fn() -> K>,
        #[pin]
        pub(in crate::api) waiter: wait::Waiter<'app, 'd>,
    }

    pub(in crate::api) type Single<
        'app,
        'port,
        'd,
        I,
        D,
        X,
        const RECOVER: bool,
        const ID: u8,
        B = Span,
        G = conn::Id<'d, KeyTag<ID>>,
    > = Operation<'app, 'port, 'd, I, D, B, PhantomData<fn() -> X>, G, RECOVER, ID, 0, ()>;

    pub(in crate::api) type Group<'app, 'port, 'd, I, T, D, const ID: u8, const N: usize> =
        Operation<
            'app,
            'port,
            'd,
            I,
            D,
            Span,
            o3::depot::arena::pool::raw::Unique<
                'port,
                o3::depot::arena::pool::shared::Resident<replies::groups::State<'d>>,
                (),
                o3::depot::arena::pool::shared::Initialized,
            >,
            conn::Id<'d, KeyTag<ID>>,
            false,
            ID,
            N,
            T,
        >;

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D,
        B,
        M: admission::Mode<'port, 'd, N>,
        G: lease::Target<'d, ID>,
        const RECOVER: bool,
        const ID: u8,
        const N: usize,
        K,
    > Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
    {
        fn failed(port: &'port port::Port<'d, I, ID>, error: crate::Error) -> Self {
            Self {
                port,
                phase: Phase::Failed,
                value: Values { failed: error },
                alarm: MaybeUninit::uninit(),
                marker: PhantomData,
                waiter: wait::Waiter::new(),
            }
        }

        fn encoded(
            port: &'port port::Port<'d, I, ID>,
            target: D,
            frame: NonEmpty<B>,
            mode: M,
            clock: impl deadline::Start<'d>,
        ) -> Self {
            match clock.reserve() {
                Ok(alarm) => Self {
                    port,
                    phase: Phase::Encoded,
                    value: Values {
                        active: ManuallyDrop::new(admission::Transfer {
                            encoded: ManuallyDrop::new((target, frame, mode)),
                        }),
                    },
                    alarm: MaybeUninit::new(alarm),
                    marker: PhantomData,
                    waiter: wait::Waiter::new(),
                },
                Err(error) => {
                    drop(frame);
                    drop(mode);
                    Self::failed(port, crate::Error::Deadline(error))
                }
            }
        }
    }

    pub(in crate::api) fn typed<
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        Q: schema::TypedQuery,
        GroupPath,
        ItemPath,
        F: encode::Frame,
        X: api::Sync,
        const ID: u8,
    >(
        port: &'port port::Port<'d, I, ID>,
        _bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        params: Q::Params<'p>,
        frame: F,
        clock: impl deadline::Start<'d>,
    ) -> Single<'app, 'port, 'd, I, D, X, false, ID, F::Body<Q>>
    where
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        match encode::Frame::typed::<Q, _, true>(frame, &port.requests, params) {
            Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock),
            Err(error) => Operation::failed(port, error),
        }
    }

    pub(in crate::api) fn request<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        X: api::Sync,
        const RECOVER: bool,
        const ID: u8,
    >(
        port: &'port port::Port<'d, I, ID>,
        _bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        statement: encode::Request<'_>,
        frame: impl encode::Frame,
        clock: impl deadline::Start<'d>,
    ) -> Single<'app, 'port, 'd, I, D, X, RECOVER, ID> {
        match statement.encode(port, frame) {
            Ok(frame) => Operation::encoded(port, target, frame, PhantomData, clock),
            Err(error) => Operation::failed(port, error),
        }
    }

    pub(in crate::api) fn begin<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        const ID: u8,
    >(
        port: &'port port::Port<'d, I, ID>,
        _bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        statement: encode::Begin,
    ) -> Single<
        'app,
        'port,
        'd,
        I,
        api::Pooled,
        api::ExtractUnit<ID>,
        true,
        ID,
        Span,
        crate::port::pool::access::Transaction<'d, ID>,
    > {
        match statement.encode(&port.requests) {
            Ok(frame) => Operation::encoded(port, api::Pooled, frame, PhantomData, port.deadline),
            Err(error) => Operation::failed(port, error),
        }
    }

    pub(in crate::api) fn group<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        Q: schema::TypedQuery,
        GroupPath,
        ItemPath,
        const ID: u8,
        const N: usize,
    >(
        port: &'port port::Port<'d, I, ID>,
        _bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        target: D,
        params: [Q::Params<'_>; N],
        frame: impl encode::Frame,
        clock: impl deadline::Start<'d>,
    ) -> Group<'app, 'port, 'd, I, Q::Row, D, ID, N>
    where
        <I::Queries as schema::QuerySet>::Groups: schema::groups::List<(Q, GroupPath, ItemPath)>,
    {
        const { assert!(N > 0 && N < u32::MAX as usize) };
        match encode::group::<Q, I, GroupPath, ItemPath, ID, N>(port, params, frame) {
            Ok((frame, mode)) => Operation::encoded(port, target, frame, mode, clock),
            Err(error) => Operation::failed(port, error),
        }
    }

    /// # Safety
    /// The phase selects the sole live field, with no surviving field loan.
    pub(in crate::api) unsafe fn cancel<
        'port,
        'd,
        I,
        D,
        B,
        M,
        G,
        const RECOVER: bool,
        const ID: u8,
        const N: usize,
    >(
        phase: Phase,
        value: &mut Values<(D, NonEmpty<B>, M), admission::Receiving<'port, 'd, G, M::Observer, N>>,
        port: &port::Port<'d, I, ID>,
    ) where
        I: Instance<Queries: 'd> + 'd,
        M: admission::Mode<'port, 'd, N>,
        G: lease::Target<'d, ID>,
    {
        match phase {
            Phase::Encoded => {
                unsafe { ManuallyDrop::drop(&mut value.active.encoded) };
            }
            Phase::Receiving => {
                let received = unsafe { &mut *value.active.receiving };
                if RECOVER {
                    received.0.abort(port, crate::Error::Closed);
                }
                let lane = received.3.lane();
                M::release(unsafe { ptr::read(&received.1) }, lane);
                for command in &mut received.2 {
                    unsafe { ptr::read(command) }.retire();
                }
                unsafe { ptr::read(&received.3) }.retire();
            }
            Phase::Empty | Phase::Failed => {}
        }
    }

    #[pin_project::pinned_drop]
    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D,
        B,
        M: admission::Mode<'port, 'd, N>,
        G: lease::Target<'d, ID>,
        const RECOVER: bool,
        const ID: u8,
        const N: usize,
        K,
    > PinnedDrop for Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, N, K>
    {
        fn drop(self: Pin<&mut Self>) {
            let this = self.project();
            let phase = mem::replace(this.phase, Phase::Empty);
            if matches!(phase, Phase::Encoded | Phase::Receiving) {
                unsafe {
                    cancel::<I, D, B, M, G, RECOVER, ID, N>(phase, this.value, *this.port);
                    this.alarm.assume_init_drop();
                }
            }
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        B: schema::Wire,
        M: admission::Mode<'port, 'd, 0>,
        G: lease::Target<'d, ID>,
        const RECOVER: bool,
        const ID: u8,
        K,
    > Operation<'app, 'port, 'd, I, D, B, M, G, RECOVER, ID, 0, K>
    {
        // Affine polling excludes Empty; Failed has no initialized alarm.
        unsafe fn receive(
            self: Pin<&mut Self>,
            cx: &mut fiber::Context<'_, 'd>,
        ) -> Poll<Result<(), Error<'d, ID>>>
        where
            G: Start<'port, 'd, ID, I::Policy, D>,
        {
            let this = self.project();
            let port = *this.port;
            let phase = this.phase;
            let value = this.value;
            let alarm = this.alarm;
            let waiter = this.waiter.as_ref();
            if let Phase::Failed = *phase {
                let error = unsafe { value.failed };
                *phase = Phase::Empty;
                return Poll::Ready(Err(error.into()));
            }
            let (window, point) = match *phase {
                Phase::Encoded => (
                    Some(&port.deadline.window),
                    deadline::RequestPhase::Admission,
                ),
                _ => (None, deadline::RequestPhase::Response),
            };
            if deadline::poll(unsafe { alarm.assume_init_ref() }, window, cx).is_ready() {
                let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(point));
                waiter.unregister();
                let previous = mem::replace(phase, Phase::Empty);
                match previous {
                    Phase::Encoded => unsafe {
                        cancel::<I, D, B, M, G, RECOVER, ID, 0>(previous, value, port);
                        alarm.assume_init_drop();
                    },
                    _ => {
                        let received = unsafe { &mut *value.active.receiving };
                        let target = received.0;
                        M::release(unsafe { ptr::read(&received.1) }, received.3.lane());
                        let registration = unsafe { ptr::read(&received.3) };
                        let reconnect = if RECOVER {
                            registration.retire();
                            true
                        } else {
                            registration.retire_order(cx.region_token())
                                == cartel_core::reply::order::State::Linked
                        };
                        unsafe { alarm.assume_init_drop() };
                        if reconnect {
                            target.abort(port, cause);
                        }
                    }
                }
                return Poll::Ready(Err(cause.into()));
            }
            if let Phase::Receiving = *phase {
                return Poll::Ready(Ok(()));
            }
            match ready!(unsafe {
                admission::register::<I, D, B, M, G, ID, 0>(port, &mut *value.active, cx, waiter)
            }) {
                Ok(()) => {
                    *phase = Phase::Receiving;
                    waiter.unregister();
                    Poll::Ready(Ok(()))
                }
                Err(error) => {
                    *phase = Phase::Empty;
                    unsafe {
                        cancel::<I, D, B, M, G, RECOVER, ID, 0>(Phase::Encoded, value, port);
                        alarm.assume_init_drop();
                    }
                    Poll::Ready(Err(error))
                }
            }
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        T: schema::Row,
        B: schema::Wire,
        const ID: u8,
    > fiber::Fiber<'d> for Single<'app, 'port, 'd, I, D, api::ExtractAll<T, ID>, false, ID, B>
    {
        type Output = Result<results::Collection<'port, 'd, T>, Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (mut this, cx) = call.into_parts();
            ready!(unsafe { this.as_mut().receive(cx) })?;
            let this = this.project();
            let receiving = unsafe { &mut *this.value.active.receiving };
            let wake = cx.completion();
            let result = ready!(unsafe { receiving.3.poll_all(cx.region_token(), Some(wake)) });
            let result = match result {
                Ok(batch) => Ok(results::Collection::new(batch)),
                Err(cause) => Err(cause.into()),
            };
            *this.phase = Phase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        T: results::First<'port, 'd>,
        B: schema::Wire,
        const ID: u8,
    > fiber::Fiber<'d>
        for Single<'app, 'port, 'd, I, D, api::ExtractFirst<Result<T, Error<'d, ID>>>, false, ID, B>
    {
        type Output = Result<T, Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (mut this, cx) = call.into_parts();
            ready!(unsafe { this.as_mut().receive(cx) })?;
            let this = this.project();
            let receiving = unsafe { &mut *this.value.active.receiving };
            let wake = cx.completion();
            let result = match ready!(
                receiving
                    .3
                    .poll_first::<Error<'d, ID>>(cx.region_token(), Some(wake),)
            ) {
                Ok(node) => {
                    T::from_first(node.map(replies::Payload::from_node)).map_err(Into::into)
                }
                Err(error) => Err(error),
            };
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = Phase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        B: schema::Wire,
        const ID: u8,
        const REQUIRED: bool,
    > fiber::Fiber<'d>
        for Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID, REQUIRED>, false, ID, B>
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (mut this, cx) = call.into_parts();
            ready!(unsafe { this.as_mut().receive(cx) })?;
            let this = this.project();
            let receiving = unsafe { &mut *this.value.active.receiving };
            let wake = cx.completion();
            let result =
                ready!(receiving.3.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = Phase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const ID: u8,
    > fiber::Fiber<'d> for Single<'app, 'port, 'd, I, D, api::ExtractUnit<ID>, true, ID, Span, G>
    {
        type Output = Result<G, Error<'d, ID>>;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (mut this, cx) = call.into_parts();
            ready!(unsafe { this.as_mut().receive(cx) })?;
            let this = this.project();
            let receiving = unsafe { &mut *this.value.active.receiving };
            let wake = cx.completion();
            let result: Result<(), Error<'d, ID>> =
                ready!(receiving.3.poll_unit(cx.region_token(), Some(wake),)).map_err(Into::into);
            let port = *this.port;
            let target = receiving.0;
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = Phase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(match result {
                Ok(()) => Ok(target),
                Err(error) => {
                    if G::BEGIN {
                        target.abort(port, crate::Error::Closed);
                    }
                    Err(error)
                }
            })
        }
    }

    #[repr(u8)]
    enum AcquirePhase {
        Empty = 0,
        Waiting = AcquireActive::Waiting as u8,
        Failed = AcquireActive::Failed as u8,
    }
    #[repr(u8)]
    enum AcquireActive {
        Waiting = 1,
        Failed = 2,
    }

    union AcquireValue<'d> {
        alarm: ManuallyDrop<timer::Alarm<'d>>,
        failed: timer::Exhausted,
    }

    // This is the only acquisition occupancy, placed after its fixed waiter.
    struct Acquisition<'d> {
        phase: AcquirePhase,
        value: AcquireValue<'d>,
    }

    impl Drop for Acquisition<'_> {
        fn drop(&mut self) {
            match self.phase {
                AcquirePhase::Waiting => unsafe { ManuallyDrop::drop(&mut self.value.alarm) },
                AcquirePhase::Failed | AcquirePhase::Empty => {}
            }
        }
    }

    #[pin_project::pin_project]
    pub(in crate::api) struct Acquire<
        'app,
        'port: 'app,
        'd: 'port,
        I: Instance<Queries: 'd> + 'd,
        D: Copy,
        const ID: u8,
    > {
        #[pin]
        waiter: wait::Waiter<'app, 'd>,
        bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
        port: &'port port::Port<'d, I, ID>,
        target: D,
        pending: Acquisition<'d>,
    }

    impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, D: Copy, const ID: u8>
        Acquire<'app, 'port, 'd, I, D, ID>
    {
        pub(in crate::api) fn new(
            port: &'port port::Port<'d, I, ID>,
            bound: dope::core::client::Bound<'app, 'd, &'port port::Port<'d, I, ID>>,
            target: D,
        ) -> Self {
            match port.deadline.into_parts().0.try_alarm() {
                Ok(alarm) => Self {
                    waiter: wait::Waiter::new(),
                    port,
                    bound,
                    target,
                    pending: Acquisition {
                        phase: AcquirePhase::Waiting,
                        value: AcquireValue {
                            alarm: ManuallyDrop::new(alarm),
                        },
                    },
                },
                Err(cause) => Self {
                    waiter: wait::Waiter::new(),
                    port,
                    bound,
                    target,
                    pending: Acquisition {
                        phase: AcquirePhase::Failed,
                        value: AcquireValue { failed: cause },
                    },
                },
            }
        }
    }

    impl<'app, 'port: 'app, 'd: 'port, I: Instance<Queries: 'd> + 'd, D: Copy, const ID: u8>
        fiber::Fiber<'d> for Acquire<'app, 'port, 'd, I, D, ID>
    {
        type Output = Result<
            api::Client<'app, 'port, 'd, I, ID, D, api::request::Acquired<'d>>,
            Error<'d, ID>,
        >;

        fn poll(call: fiber::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            use std::borrow::Borrow as _;
            let (this, cx) = call.into_parts();
            let this = this.project();
            let port = *this.port;
            let waiter = this.waiter.as_ref();
            let active =
                unsafe { ptr::read(ptr::from_ref(&this.pending.phase).cast::<AcquireActive>()) };
            match active {
                AcquireActive::Failed => {
                    let cause = unsafe { this.pending.value.failed };
                    this.pending.phase = AcquirePhase::Empty;
                    Poll::Ready(Err(crate::Error::Deadline(cause).into()))
                }
                AcquireActive::Waiting => {
                    let alarm = unsafe { ManuallyDrop::take(&mut this.pending.value.alarm) };
                    this.pending.phase = AcquirePhase::Empty;
                    let wake = cx.completion();
                    let now = cx.driver().driver_ref().clock().now();
                    let Some(alarm) = alarm.pending_after(port.deadline.window.borrow(), now, wake)
                    else {
                        waiter.unregister();
                        return Poll::Ready(Err(crate::Error::RequestTimeout(
                            deadline::Elapsed::new(deadline::RequestPhase::Admission),
                        )
                        .into()));
                    };
                    match port.poll_frame(cx, waiter) {
                        Poll::Pending => {
                            this.pending.value.alarm = ManuallyDrop::new(alarm.into());
                            this.pending.phase = AcquirePhase::Waiting;
                            Poll::Pending
                        }
                        Poll::Ready(Err(error)) => {
                            drop(alarm);
                            waiter.unregister();
                            Poll::Ready(Err(error))
                        }
                        Poll::Ready(Ok(frame)) => Poll::Ready(Ok(api::Client {
                            port,
                            bound: *this.bound,
                            target: *this.target,
                            input: api::request::Acquired { frame, alarm },
                        })),
                    }
                }
            }
        }
    }
}
