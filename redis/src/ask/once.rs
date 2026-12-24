use dope_fiber::time;
use std::{pin, task};

pub(crate) enum Once<Q, T> {
    Told(Option<Result<T, crate::Error>>),
    Asks(Q),
}

impl<Q: Unpin, T> Unpin for Once<Q, T> {}

impl<T, Q> dope_fiber::Op for Once<Q, T>
where
    Q: dope_fiber::Op<Output = Result<T, crate::Error>> + Unpin,
{
    type Output = Result<T, crate::Error>;

    fn poll(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> task::Poll<Self::Output> {
        match self.get_mut() {
            Self::Told(told) => match told.take() {
                Some(told) => task::Poll::Ready(told),
                None => task::Poll::Pending,
            },
            Self::Asks(asks) => pin::Pin::new(asks).poll(turn),
        }
    }

    fn late(
        self: pin::Pin<&mut Self>,
        turn: &mut dope_fiber::Turn<'_>,
    ) -> time::Late<Self::Output> {
        match self.get_mut() {
            Self::Told(_) => time::Late::Unsent,
            Self::Asks(asks) => pin::Pin::new(asks).late(turn),
        }
    }

    fn is_kept(&self) -> bool {
        match self {
            Self::Told(_) => false,
            Self::Asks(asks) => asks.is_kept(),
        }
    }
}
