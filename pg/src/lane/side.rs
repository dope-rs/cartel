use crate::{login, stmt::plan};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
    log,
};
use dope_sys::socket::addr;
use std::{marker, net, ops};

pub trait Then<'d>: Sized {
    type Pool: desk::Pool<Fault = crate::Fault>;
    const PLAN: plan::Plan;
    const TX: usize;

    fn login(own: &mut <Self::Pool as desk::Pool>::Own) -> &mut login::State;
    fn begin(desk: &desk::Desk<'d, Self::Pool>, known: login::Known) -> Self;
    fn turn<'w, O: io::Out<'w, &'d [u8]>>(
        &mut self,
        desk: &mut desk::Desk<'d, Self::Pool>,
        hold: &mut desk::Lane<'d, Self::Pool>,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, crate::Error>;
    fn is_quiet(&self) -> bool;
    fn end<L: log::Log>(self, peer: Option<net::SocketAddr>, cause: io::Cause<crate::Error>);
}

enum Phase<T> {
    Start(Box<login::Start>),
    Then(T),
}

pub struct Side<T, H, I, C> {
    phase: Phase<T>,
    peer: Option<addr::Internet>,
    host: marker::PhantomData<fn(&mut H, I, C)>,
}

impl<'d, T: Then<'d>, H, I, C: layer::Client> conn::Kind<'d> for Side<T, H, I, C>
where
    H: layer::Lend<'d, T::Pool, C, I>,
{
    type Protocol = C::Wire<'d, T::Pool, Self>;
    type Intake = conn::Own<1>;
    type Door = desk::Dial<'d, T::Pool, I>;
    type Pace = cartel_core::defaults::Pace;
    const BESIDE: bool = true;
}

impl<'d, T: Then<'d>, H, I, C: layer::Client> layer::Secure<'d, C::Side> for Side<T, H, I, C>
where
    H: layer::Lend<'d, T::Pool, C, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<C::Side> {
        host.side()
    }
}

impl<'d, T: Then<'d>, H, I, C: layer::Client> desk::Carry<'d, T::Pool> for Side<T, H, I, C>
where
    H: layer::Lend<'d, T::Pool, C, I>,
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        cause.into()
    }
}

impl<'d, T: Then<'d>, H, I, C: layer::Client> io::Protocol<'d> for Side<T, H, I, C>
where
    H: layer::Lend<'d, T::Pool, C, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, T::Pool>;
    type Work = ();
    type Load = &'d [u8];
    type Error = crate::Error;
    const RX: usize = crate::defaults::WINDOW;
    const TX: usize = T::TX;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(_: &mut H, _: &mut Self::Hold, from: io::Origin) -> Self {
        Self {
            phase: Phase::Start(Box::new(login::Start::Send(from.leaf.map(Box::from)))),
            peer: from.peer,
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            host,
            io: wire,
            ..
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Error> {
        let desk = host.desk();
        loop {
            let start = match &mut self.phase {
                Phase::Then(then) => return then.turn(desk, hold, wire),
                Phase::Start(start) => start,
            };
            let (login, out) = (T::login(&mut desk.own), &mut wire.out.space());
            let known = match start.turn::<H::Log>(T::PLAN, login, &mut wire.input, out)? {
                Ok(known) => known,
                Err(step) => return Ok(step.into()),
            };
            self.phase = Phase::Then(T::begin(desk, known));
        }
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        match &self.phase {
            Phase::Then(then) if then.is_quiet() => ops::ControlFlow::Continue(()),
            _ => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, _: &mut H, cause: io::Cause<crate::Error>) {
        if let Phase::Then(then) = self.phase {
            let peer = self.peer.map(addr::Internet::into_std);
            then.end::<H::Log>(peer, cause);
        }
    }
}
