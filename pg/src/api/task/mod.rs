mod dispatch;
pub(in crate::api) mod group;
pub(crate) mod lease;
pub(super) mod stream;

pub(crate) use dispatch::Budget;

pub(crate) mod raw {
    use super::lease;
    use crate::{
        api::{self, results},
        port::pool::slot::{
            Route,
            raw::{self as admission, Start},
        },
        port::{Instance, replies, requests},
        reply::Error,
        schema,
    };
    use cartel_core::deadline;
    use dope::{
        core::driver::{route::KeyTag, schedule::clock::timer},
        manifold::client::conn,
    };
    use dope_fiber::{abi, context, wait};
    use std::{
        convert::Infallible,
        marker::PhantomData,
        mem::{ManuallyDrop, MaybeUninit},
        pin::Pin,
        ptr,
        task::{Poll, ready},
    };

    #[repr(u8)]
    enum Phase {
        Empty = 0,
        Parameters = Active::Parameters as u8,
        Encoded = Active::Encoded as u8,
        Receiving = Active::Receiving as u8,
        Failed = Active::Failed as u8,
    }
    #[repr(u8)]
    enum Active {
        Parameters = 1,
        Encoded = 2,
        Receiving = 3,
        Failed = 4,
    }
    #[repr(u8)]
    enum EagerPhase {
        Empty = 0,
        Encoded = EagerActive::Encoded as u8,
        Receiving = EagerActive::Receiving as u8,
        Failed = EagerActive::Failed as u8,
    }
    #[repr(u8)]
    enum EagerActive {
        Encoded = 1,
        Receiving = 2,
        Failed = 3,
    }

    pub(crate) union Values<P, F, R, E: Copy> {
        pub(crate) parameters: ManuallyDrop<P>,
        pub(crate) encoded: ManuallyDrop<F>,
        pub(crate) receiving: ManuallyDrop<R>,
        pub(crate) failed: E,
    }

    pub(super) type Received<'port, 'd, T> = admission::Receiving<'port, 'd, T, (), 0>;

    #[pin_project::pin_project(PinnedDrop)]
    pub(in crate::api) struct Collect<
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery,
        D: Route<'d, ID>,
        const ID: u8,
    > {
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        phase: Phase,
        value: Values<
            (D, Q::Params<'p>),
            (
                D,
                requests::Complete<'d>,
                PhantomData<fn() -> api::ExtractAll<Q::Row, ID>>,
            ),
            Received<'port, 'd, conn::Id<'d, KeyTag<ID>>>,
            timer::Exhausted,
        >,
        alarm: MaybeUninit<timer::Alarm<'d>>,
        #[pin]
        waiter: wait::Waiter<'app, 'd>,
    }

    impl<
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery,
        D: Route<'d, ID>,
        const ID: u8,
    > Collect<'p, 'app, 'port, 'd, B, I, Q, D, ID>
    {
        pub(in crate::api) fn new(
            client: api::Context<'app, 'port, 'd, B, I, ID>,
            target: D,
            params: Q::Params<'p>,
        ) -> Self {
            match client.port.deadline.into_parts().0.try_alarm() {
                Ok(alarm) => Self {
                    client,
                    phase: Phase::Parameters,
                    value: Values {
                        parameters: ManuallyDrop::new((target, params)),
                    },
                    alarm: MaybeUninit::new(alarm),
                    waiter: wait::Waiter::new(),
                },
                Err(cause) => {
                    drop(params);
                    Self {
                        client,
                        phase: Phase::Failed,
                        value: Values { failed: cause },
                        alarm: MaybeUninit::uninit(),
                        waiter: wait::Waiter::new(),
                    }
                }
            }
        }
    }

    #[pin_project::pinned_drop]
    impl<
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery,
        D: Route<'d, ID>,
        const ID: u8,
    > PinnedDrop for Collect<'p, 'app, 'port, 'd, B, I, Q, D, ID>
    {
        fn drop(self: Pin<&mut Self>) {
            let this = self.project();
            match *this.phase {
                Phase::Parameters => unsafe {
                    ManuallyDrop::drop(&mut this.value.parameters);
                    this.alarm.assume_init_drop();
                },
                Phase::Encoded => unsafe {
                    ManuallyDrop::drop(&mut this.value.encoded);
                    this.alarm.assume_init_drop();
                },
                Phase::Receiving => unsafe {
                    ptr::read(&this.value.receiving.3).retire();
                    this.alarm.assume_init_drop();
                },
                Phase::Failed | Phase::Empty => {}
            }
        }
    }

    #[pin_project::pin_project(PinnedDrop)]
    pub(in crate::api) struct Eager<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        X,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const RECOVER: bool,
        const ID: u8,
    > {
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        phase: EagerPhase,
        value: Values<
            Infallible,
            (D, requests::Complete<'d>, PhantomData<fn() -> X>),
            Received<'port, 'd, G::Target>,
            crate::Error,
        >,
        alarm: MaybeUninit<timer::Alarm<'d>>,
        #[pin]
        waiter: wait::Waiter<'app, 'd>,
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        X,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const RECOVER: bool,
        const ID: u8,
    > Eager<'app, 'port, 'd, B, I, D, X, G, RECOVER, ID>
    {
        pub(in crate::api) fn new(
            client: api::Context<'app, 'port, 'd, B, I, ID>,
            target: D,
            next: Result<requests::Complete<'d>, crate::Error>,
            clock: impl deadline::Start<'d>,
        ) -> Self {
            let frame = match next {
                Ok(frame) => frame,
                Err(error) => {
                    return Self {
                        client,
                        phase: EagerPhase::Failed,
                        value: Values { failed: error },
                        alarm: MaybeUninit::uninit(),
                        waiter: wait::Waiter::new(),
                    };
                }
            };
            match clock.reserve() {
                Ok(alarm) => Self {
                    client,
                    phase: EagerPhase::Encoded,
                    value: Values {
                        encoded: ManuallyDrop::new((target, frame, PhantomData)),
                    },
                    alarm: MaybeUninit::new(alarm),
                    waiter: wait::Waiter::new(),
                },
                Err(cause) => {
                    drop(frame);
                    Self {
                        client,
                        phase: EagerPhase::Failed,
                        value: Values {
                            failed: crate::Error::Deadline(cause),
                        },
                        alarm: MaybeUninit::uninit(),
                        waiter: wait::Waiter::new(),
                    }
                }
            }
        }
    }

    #[pin_project::pinned_drop]
    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        X,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const RECOVER: bool,
        const ID: u8,
    > PinnedDrop for Eager<'app, 'port, 'd, B, I, D, X, G, RECOVER, ID>
    {
        fn drop(self: Pin<&mut Self>) {
            use lease::Target as _;
            let this = self.project();
            match *this.phase {
                EagerPhase::Encoded => unsafe {
                    ManuallyDrop::drop(&mut this.value.encoded);
                    this.alarm.assume_init_drop();
                },
                EagerPhase::Receiving => unsafe {
                    let receiving = &mut *this.value.receiving;
                    if RECOVER {
                        receiving
                            .0
                            .abort(this.client.port, crate::Error::Closed);
                    }
                    ptr::read(&receiving.3).retire();
                    this.alarm.assume_init_drop();
                },
                EagerPhase::Failed | EagerPhase::Empty => {}
            }
        }
    }

    impl<
        'p,
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        Q: schema::TypedQuery,
        D: Route<'d, ID>,
        const ID: u8,
    > abi::Fiber<'d> for Collect<'p, 'app, 'port, 'd, B, I, Q, D, ID>
    {
        type Output = Result<results::Collection<'port, 'd, Q::Row>, Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let client = *this.client;
            let port = client.port;
            let waiter = this.waiter.as_ref();
            let storage = ptr::from_mut(this.value);
            // SAFETY: private PollCall creation and its one-shot live owner exclude Empty.
            let active = unsafe { ptr::read(ptr::from_ref(&*this.phase).cast::<Active>()) };
            let receiving = 'receiving: {
                match active {
                    Active::Failed => {
                        let cause = unsafe { (*storage).failed };
                        *this.phase = Phase::Empty;
                        return Poll::Ready(Err(crate::Error::Deadline(cause).into()));
                    }
                    Active::Receiving => {
                        let receiving = unsafe { &mut *(*storage).receiving };
                        if deadline::poll(
                            unsafe { this.alarm.assume_init_ref() },
                            None,
                            cx.as_mut(),
                        )
                        .is_ready()
                        {
                            waiter.unregister();
                            let target = receiving.0;
                            let registration = unsafe { ptr::read(&receiving.3) };
                            let order = registration.retire_order(cx.as_mut().region_token());
                            *this.phase = Phase::Empty;
                            unsafe { this.alarm.assume_init_drop() };
                            let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(
                                deadline::RequestPhase::Response,
                            ));
                            if order == cartel_core::reply::order::State::Linked {
                                port.shared.reconnect(target, cause);
                            }
                            return Poll::Ready(Err(cause.into()));
                        }
                        break 'receiving receiving;
                    }
                    Active::Encoded => {
                        let encoded = unsafe { &mut *(*storage).encoded };
                        if deadline::poll(
                            unsafe { this.alarm.assume_init_ref() },
                            Some(&port.deadline.window),
                            cx.as_mut(),
                        )
                        .is_ready()
                        {
                            waiter.unregister();
                            *this.phase = Phase::Empty;
                            unsafe {
                                ptr::drop_in_place(&mut encoded.1);
                                this.alarm.assume_init_drop();
                            }
                            return Poll::Ready(Err(crate::Error::RequestTimeout(
                                deadline::Elapsed::new(deadline::RequestPhase::Admission),
                            )
                            .into()));
                        }
                    }
                    Active::Parameters => {
                        let (target, params) = unsafe { &mut *(*storage).parameters };
                        if deadline::poll(
                            unsafe { this.alarm.assume_init_ref() },
                            Some(&port.deadline.window),
                            cx.as_mut(),
                        )
                        .is_ready()
                        {
                            waiter.unregister();
                            *this.phase = Phase::Empty;
                            unsafe {
                                ptr::drop_in_place(params);
                                this.alarm.assume_init_drop();
                            }
                            return Poll::Ready(Err(crate::Error::RequestTimeout(
                                deadline::Elapsed::new(deadline::RequestPhase::Admission),
                            )
                            .into()));
                        }
                        let encoded: Result<requests::Complete<'d>, Error<'d, ID>> = 'encode: {
                            let mut span = match client.poll_frame(cx.as_ref(), waiter) {
                                Poll::Pending => return Poll::Pending,
                                Poll::Ready(Err(error)) => {
                                    waiter.unregister();
                                    break 'encode Err(error);
                                }
                                Poll::Ready(Ok(span)) => span,
                            };
                            if !schema::contains::<I::Queries, Q>() {
                                break 'encode Err(crate::Error::QueryMetadata.into());
                            }
                            let query = match schema::QueryMeta::validate::<Q>() {
                                Ok(query) => query,
                                Err(error) => break 'encode Err(crate::Error::from(error).into()),
                            };
                            if let Err(error) = query.write::<true, 1, _>(&mut span, [&*params]) {
                                break 'encode Err(crate::Error::from(error).into());
                            }
                            requests::Body::from(span)
                                .try_complete()
                                .map_err(Error::from)
                        };
                        let frame = match encoded {
                            Ok(frame) => frame,
                            Err(error) => {
                                *this.phase = Phase::Empty;
                                unsafe {
                                    ptr::drop_in_place(params);
                                    this.alarm.assume_init_drop();
                                }
                                return Poll::Ready(Err(error));
                            }
                        };
                        let target = *target;
                        *this.phase = Phase::Empty;
                        unsafe {
                            ptr::drop_in_place(params);
                            ptr::addr_of_mut!((*storage).encoded).write(ManuallyDrop::new((
                                target,
                                frame,
                                PhantomData,
                            )));
                        }
                        *this.phase = Phase::Encoded;
                    }
                }
                let result = ready!(unsafe {
                    admission::register::<
                        B,
                        I,
                        _,
                        D,
                        PhantomData<fn() -> api::ExtractAll<Q::Row, ID>>,
                        (),
                        timer::Exhausted,
                        ID,
                        0,
                    >(&client, &mut *storage, cx.as_mut(), waiter)
                });
                match result {
                    Ok(receiving) => {
                        *this.phase = Phase::Receiving;
                        break 'receiving receiving;
                    }
                    Err(error) => {
                        *this.phase = Phase::Empty;
                        unsafe {
                            ManuallyDrop::drop(&mut (*storage).encoded);
                            this.alarm.assume_init_drop();
                        }
                        return Poll::Ready(Err(error));
                    }
                }
            };
            let wake = cx.as_ref().completion();
            let result =
                ready!(unsafe { receiving.3.poll_all(cx.as_mut().region_token(), Some(wake)) });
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
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        X: api::Sync,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const RECOVER: bool,
        const ID: u8,
    > Eager<'app, 'port, 'd, B, I, D, X, G, RECOVER, ID>
    {
        // Called only from this private one-shot owner's Fiber implementation.
        unsafe fn receive<'slot>(
            client: api::Context<'app, 'port, 'd, B, I, ID>,
            phase: &mut EagerPhase,
            value: &'slot mut Values<
                Infallible,
                (D, requests::Complete<'d>, PhantomData<fn() -> X>),
                Received<'port, 'd, G::Target>,
                crate::Error,
            >,
            alarm: &mut MaybeUninit<timer::Alarm<'d>>,
            waiter: Pin<&wait::Waiter<'app, 'd>>,
            mut cx: Pin<&mut context::Context<'_, 'd>>,
        ) -> Poll<Result<&'slot mut Received<'port, 'd, G::Target>, Error<'d, ID>>> {
            use lease::Target as _;
            let port = client.port;
            let storage = ptr::from_mut(value);
            let active = unsafe { ptr::read(ptr::from_ref(&*phase).cast::<EagerActive>()) };
            match active {
                EagerActive::Failed => {
                    let cause = unsafe { (*storage).failed };
                    *phase = EagerPhase::Empty;
                    return Poll::Ready(Err(cause.into()));
                }
                EagerActive::Receiving => {
                    let receiving = unsafe { &mut *(*storage).receiving };
                    if deadline::poll(unsafe { alarm.assume_init_ref() }, None, cx.as_mut())
                        .is_ready()
                    {
                        waiter.unregister();
                        let target = receiving.0;
                        let registration = unsafe { ptr::read(&receiving.3) };
                        let cause = crate::Error::RequestTimeout(deadline::Elapsed::new(
                            deadline::RequestPhase::Response,
                        ));
                        *phase = EagerPhase::Empty;
                        if RECOVER {
                            unsafe { alarm.assume_init_drop() };
                            registration.retire();
                            target.abort(port, cause);
                        } else {
                            let order = registration.retire_order(cx.as_mut().region_token());
                            unsafe { alarm.assume_init_drop() };
                            if order == cartel_core::reply::order::State::Linked {
                                target.abort(port, cause);
                            }
                        }
                        return Poll::Ready(Err(cause.into()));
                    }
                    return Poll::Ready(Ok(receiving));
                }
                EagerActive::Encoded => {
                    let encoded = unsafe { &mut *(*storage).encoded };
                    if deadline::poll(
                        unsafe { alarm.assume_init_ref() },
                        Some(&port.deadline.window),
                        cx.as_mut(),
                    )
                    .is_ready()
                    {
                        waiter.unregister();
                        *phase = EagerPhase::Empty;
                        unsafe {
                            ptr::drop_in_place(&mut encoded.1);
                            alarm.assume_init_drop();
                        }
                        return Poll::Ready(Err(crate::Error::RequestTimeout(
                            deadline::Elapsed::new(deadline::RequestPhase::Admission),
                        )
                        .into()));
                    }
                }
            }
            match ready!(unsafe {
                admission::register::<
                    B,
                    I,
                    Infallible,
                    D,
                    PhantomData<fn() -> X>,
                    G,
                    crate::Error,
                    ID,
                    0,
                >(&client, &mut *storage, cx.as_mut(), waiter)
            }) {
                Ok(receiving) => {
                    *phase = EagerPhase::Receiving;
                    Poll::Ready(Ok(receiving))
                }
                Err(error) => {
                    *phase = EagerPhase::Empty;
                    unsafe {
                        ManuallyDrop::drop(&mut (*storage).encoded);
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
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        T: schema::Project,
        const ID: u8,
    > abi::Fiber<'d> for Eager<'app, 'port, 'd, B, I, D, api::ExtractAll<T, ID>, (), false, ID>
    {
        type Output = Result<results::Collection<'port, 'd, T>, Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let receiving = ready!(unsafe {
                Self::receive(
                    *this.client,
                    this.phase,
                    this.value,
                    this.alarm,
                    this.waiter.as_ref(),
                    cx.as_mut(),
                )
            })?;
            let wake = cx.as_ref().completion();
            let result =
                ready!(unsafe { receiving.3.poll_all(cx.as_mut().region_token(), Some(wake)) });
            let result = match result {
                Ok(batch) => Ok(results::Collection::new(batch)),
                Err(cause) => Err(cause.into()),
            };
            *this.phase = EagerPhase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        T: results::First<'port, 'd>,
        const ID: u8,
    > abi::Fiber<'d>
        for Eager<
            'app,
            'port,
            'd,
            B,
            I,
            D,
            api::ExtractFirst<Result<T, Error<'d, ID>>>,
            (),
            false,
            ID,
        >
    {
        type Output = Result<T, Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let receiving = ready!(unsafe {
                Self::receive(
                    *this.client,
                    this.phase,
                    this.value,
                    this.alarm,
                    this.waiter.as_ref(),
                    cx.as_mut(),
                )
            })?;
            let wake = cx.as_ref().completion();
            let result = match ready!(
                receiving
                    .3
                    .poll_first::<Error<'d, ID>>(cx.as_mut().region_token(), Some(wake),)
            ) {
                Ok(node) => {
                    T::from_first(node.map(replies::Payload::from_node)).map_err(Into::into)
                }
                Err(error) => Err(error),
            };
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = EagerPhase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        const ID: u8,
        const REQUIRED: bool,
    > abi::Fiber<'d>
        for Eager<'app, 'port, 'd, B, I, D, api::ExtractUnit<ID, REQUIRED>, (), false, ID>
    {
        type Output = Result<(), Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let receiving = ready!(unsafe {
                Self::receive(
                    *this.client,
                    this.phase,
                    this.value,
                    this.alarm,
                    this.waiter.as_ref(),
                    cx.as_mut(),
                )
            })?;
            let wake = cx.as_ref().completion();
            let result = ready!(
                receiving
                    .3
                    .poll_unit(cx.as_mut().region_token(), Some(wake),)
            )
            .map_err(Into::into);
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = EagerPhase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(result)
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Route<'d, ID>,
        G: Start<'port, 'd, ID, I::Policy, D>,
        const ID: u8,
    > abi::Fiber<'d> for Eager<'app, 'port, 'd, B, I, D, api::ExtractUnit<ID>, G, true, ID>
    {
        type Output = Result<lease::Lease<'app, 'port, 'd, B, I, G::Target, ID>, Error<'d, ID>>;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            use lease::Target as _;
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let client = *this.client;
            let receiving = ready!(unsafe {
                Self::receive(
                    client,
                    this.phase,
                    this.value,
                    this.alarm,
                    this.waiter.as_ref(),
                    cx.as_mut(),
                )
            })?;
            let wake = cx.as_ref().completion();
            let result: Result<(), Error<'d, ID>> = ready!(
                receiving
                    .3
                    .poll_unit(cx.as_mut().region_token(), Some(wake),)
            )
            .map_err(Into::into);
            let target = receiving.0;
            let registration = unsafe { ptr::read(&receiving.3) };
            registration.retire();
            *this.phase = EagerPhase::Empty;
            unsafe { this.alarm.assume_init_drop() };
            Poll::Ready(match result {
                Ok(()) => Ok(lease::Lease::new(client, target)),
                Err(error) => {
                    if G::BEGIN {
                        target.abort(client.port, crate::Error::Closed);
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
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Copy,
        const ID: u8,
    > {
        #[pin]
        waiter: wait::Waiter<'app, 'd>,
        client: api::Context<'app, 'port, 'd, B, I, ID>,
        target: D,
        pending: Acquisition<'d>,
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Copy,
        const ID: u8,
    > Acquire<'app, 'port, 'd, B, I, D, ID>
    {
        pub(in crate::api) fn new(
            client: api::Context<'app, 'port, 'd, B, I, ID>,
            target: D,
        ) -> Self {
            match client.port.deadline.into_parts().0.try_alarm() {
                Ok(alarm) => Self {
                    waiter: wait::Waiter::new(),
                    client,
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
                    client,
                    target,
                    pending: Acquisition {
                        phase: AcquirePhase::Failed,
                        value: AcquireValue { failed: cause },
                    },
                },
            }
        }
    }

    impl<
        'app,
        'port: 'app,
        'd: 'port,
        B: ?Sized,
        I: Instance<Queries: 'd> + 'd,
        D: Copy,
        const ID: u8,
    > abi::Fiber<'d> for Acquire<'app, 'port, 'd, B, I, D, ID>
    {
        type Output = Result<
            api::ops::Query<api::Context<'app, 'port, 'd, B, I, ID>, D, api::request::Acquired<'d>>,
            Error<'d, ID>,
        >;

        fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
            use std::borrow::Borrow as _;
            let (this, mut cx) = call.into_parts();
            let this = this.project();
            let client = *this.client;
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
                    let wake = cx.as_ref().completion();
                    let now = cx.as_mut().driver().driver_ref().clock().now();
                    let Some(alarm) =
                        alarm.pending_after(client.port.deadline.window.borrow(), now, wake)
                    else {
                        waiter.unregister();
                        return Poll::Ready(Err(crate::Error::RequestTimeout(
                            deadline::Elapsed::new(deadline::RequestPhase::Admission),
                        )
                        .into()));
                    };
                    match client.poll_frame(cx.as_ref(), waiter) {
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
                        Poll::Ready(Ok(frame)) => Poll::Ready(Ok(api::ops::Query {
                            client,
                            target: *this.target,
                            input: api::request::Acquired { frame, alarm },
                        })),
                    }
                }
            }
        }
    }
}
