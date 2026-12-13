use crate::{
    api::{self, Registration},
    port::{self, Instance, ready::targets::Route},
    reply::Error,
};
use cartel_core::{deadline, reply::store::Receiver};
use dope::core::driver::schedule::clock::timer;
use dope_fiber::task::{context::Context, wait};
use o3::{
    base::Either,
    mem::slot::{Arm, Empty, Fork, Leaf, Left, Right, Sum},
};
use std::{
    mem,
    pin::Pin,
    task::{Poll, ready},
};

type Terminal<'p, 'd, const ID: u8> = Receiver<&'p crate::Responses<'d, ID>>;

type Cases<E, T, A> = Fork<Leaf<crate::Error>, Fork<Leaf<(E, A)>, Leaf<(T, A)>>>;
type Edit<'s, V, E, T, A> = Arm<'s, Leaf<(V, A)>, u8, &'s mut Sum<Cases<E, T, A>>>;
type State<'s, E, T, A> = Either<Encoded<'s, E, T, A>, Active<'s, E, T, A>>;
type Lent<'s, 'd, E, T, A, const ID: u8> =
    Poll<Result<(Active<'s, E, T, A>, Option<deadline::Elapsed>), Error<'d, ID>>>;

pub(crate) struct Storage<E, T, A>(Sum<Cases<E, T, A>>);
pub(crate) struct Encoded<'s, E, T, A>(pub(crate) Edit<'s, E, E, T, A>);
pub(crate) struct Active<'s, E, T, A>(Edit<'s, T, E, T, A>);

impl<E, T, A> Storage<E, T, A> {
    pub(in crate::api::task) fn failed(error: crate::Error) -> Self {
        Self(Sum::new::<Left<()>>(error))
    }

    pub(crate) fn encoded(value: E, mate: A) -> Self {
        Self(Sum::new::<Right<Left<()>>>((value, mate)))
    }

    pub(crate) fn phase(&self) -> Option<deadline::RequestPhase> {
        let Either::Right(request) = self.0.read()?.split() else {
            return None;
        };
        Some(match request.split() {
            Either::Left(_) => deadline::RequestPhase::Admission,
            Either::Right(_) => deadline::RequestPhase::Response,
        })
    }

    pub(crate) fn select(&mut self) -> Result<State<'_, E, T, A>, crate::Error> {
        self.entry()?.ok_or(crate::Error::Closed)
    }

    pub(in crate::api::task) fn entry(
        &mut self,
    ) -> Result<Option<State<'_, E, T, A>>, crate::Error> {
        let Ok(root) = self.0.edit() else {
            return Ok(None);
        };
        match root.split() {
            Either::Left(error) => Err(error.take().0),
            Either::Right(request) => Ok(Some(match request.split() {
                Either::Left(arm) => Either::Left(Encoded(arm)),
                Either::Right(arm) => Either::Right(Active(arm)),
            })),
        }
    }

    pub(in crate::api::task) fn received(&mut self) -> Option<Active<'_, E, T, A>> {
        match self.select().ok()? {
            Either::Left(_) => None,
            Either::Right(active) => Some(active),
        }
    }
}

pub(in crate::api::task) trait Clock<'d> {
    fn alarm(&self) -> Option<&timer::Alarm<'d>>;
}

impl<'d> Clock<'d> for timer::Alarm<'d> {
    fn alarm(&self) -> Option<&Self> {
        Some(self)
    }
}

impl<'d> Clock<'d> for () {
    fn alarm(&self) -> Option<&timer::Alarm<'d>> {
        None
    }
}

impl<'p, 'd, R, B, M, G, A, const N: usize, const ID: u8>
    Storage<(R, B, M), super::Receiver<'p, 'd, M, G, N, ID>, A>
where
    M: port::Mode<'p, 'd, N, ID>,
{
    pub(in crate::api::task) fn admit<'target, I: Instance, const EXPIRED: bool>(
        &mut self,
        port: &'p port::Port<'d, I, ID>,
        cx: &mut Context<'_, 'd>,
        waiter: Pin<&wait::Waiter<'target, 'd>>,
    ) -> Lent<'_, 'd, (R, B, M), super::Receiver<'p, 'd, M, G, N, ID>, A, ID>
    where
        'p: 'target,
        A: Clock<'d>,
        R: Route<'d, ID>,
        B: api::Wire<'d>,
        G: port::Start<'p, 'd, ID, I::Policy, R>,
    {
        let mut state = self.select()?;
        let mate = match &mut state {
            Either::Left(encoded) => &encoded.0.get_mut().1,
            Either::Right(active) => &active.0.get_mut().1,
        };
        let late = EXPIRED
            || mate
                .alarm()
                .is_some_and(|alarm| port.deadline.poll(alarm, cx).is_ready());
        let active = match state {
            Either::Right(active) => active,
            Either::Left(encoded) if late => {
                waiter.unregister();
                drop(encoded.0.withdraw());
                let elapsed = deadline::Elapsed::new(deadline::RequestPhase::Admission);
                return Poll::Ready(Err(crate::Error::RequestTimeout(elapsed).into()));
            }
            Either::Left(encoded) => ready!(port::Receiving::register(port, encoded, cx, waiter))?,
        };
        let elapsed = late.then_some(deadline::Elapsed::new(deadline::RequestPhase::Response));
        Poll::Ready(Ok((active, elapsed)))
    }
}

impl<'s, E, T, A> Active<'s, E, T, A> {
    pub(crate) fn insert(empty: Empty<'s, Cases<E, T, A>>, value: T, mate: A) -> Self {
        Self(empty.insert::<Right<Right<()>>>((value, mate)))
    }

    pub(super) fn collected(self) {
        drop(self.0.withdraw());
    }
}

impl<'p, 'd, E, G, O, A, const N: usize, const ID: u8>
    Active<'_, E, port::Receiving<'p, 'd, G, N, ID, O>, A>
{
    pub(crate) fn terminal(&mut self) -> &mut Registration<'p, 'd, N, ID> {
        &mut self.0.get_mut().0.terminal
    }

    pub(super) fn group(&mut self) -> (G, O, &mut Registration<'p, 'd, N, ID>)
    where
        G: Copy,
        O: Default,
    {
        let receiver = &mut self.0.get_mut().0;
        (
            receiver.target,
            mem::take(&mut receiver.observer),
            &mut receiver.terminal,
        )
    }
}

impl<'p, 'd, E, G, O, A, const ID: u8> Active<'_, E, port::Receiving<'p, 'd, G, 0, ID, O>, A> {
    pub(crate) fn take(self) -> (G, Terminal<'p, 'd, ID>, A) {
        let ((mut receiver, mate), _) = self.0.take();
        let Some(terminal) = receiver.terminal.take() else {
            unreachable!("active")
        };
        (receiver.target, terminal, mate)
    }
}
