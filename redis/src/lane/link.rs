use crate::lane;
use dope::timer;
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use dope_sys::socket::addr;
use std::{marker, ops};

/// one connection for questions; on that of the caches Redis tells what has changed as well
pub struct Link<'d, H, I, T> {
    /// until it is open
    start: Option<lane::Start>,
    asks: lane::Asks<'d>,
    /// the peer, and when the log may hear of a trouble again
    told: Option<(Option<addr::Internet>, timer::Due)>,
    host: marker::PhantomData<fn(&mut H, I, T)>,
}

impl<'d, H, I, T: layer::Client> conn::Kind<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, lane::Redis, T, I>,
{
    type Protocol = T::Wire<'d, lane::Redis, Self>;
    type Intake = conn::Own<{ desk::LANES }>;
    type Door = desk::Dial<'d, lane::Redis, I>;
    type Pace = cartel_core::defaults::Pace;
    const BESIDE: bool = true;
}

impl<'d, H, I, T: layer::Client> layer::Secure<'d, T::Side> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, lane::Redis, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, H, I, T: layer::Client> desk::Carry<'d, lane::Redis> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, lane::Redis, T, I>,
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        cause.into()
    }
}

impl<'d, H, I, T: layer::Client> io::Protocol<'d> for Link<'d, H, I, T>
where
    H: layer::Lend<'d, lane::Redis, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, lane::Redis>;
    type Work = ();
    type Load = &'d [u8];
    type Error = crate::Error;
    const RX: usize = crate::defaults::WINDOW;
    const TX: usize = <lane::Redis as desk::Pool>::UP;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut H, hold: &mut Self::Hold, from: io::Origin) -> Self {
        let is_told = hold.serves(host.desk()) == lane::Redis::TOLD;
        Self {
            start: Some(lane::Start::Send { is_told }),
            asks: lane::Asks::new(),
            told: is_told.then_some((from.peer, timer::Due::PAST)),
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
        let pool = host.desk();
        let now = wire.seen.now;
        if let Some(start) = &mut self.start {
            let (login, out) = (&mut pool.own.login, &mut wire.out.space());
            if !start.turn(login, &mut wire.input, out)? {
                use dope_manifold::io::Step;
                return Ok(Step::Read.into());
            }
            self.start = None;
            if self.told.is_some() {
                pool.own.told.stands();
                hold.clean(pool);
                self.asks.watch(now);
            }
        }
        if let Some((peer, due)) = &mut self.told
            && due.is_past(now)
            && let Some(error) = pool.own.told.trouble()
        {
            use crate::defaults::AGAIN;
            use dope_manifold::log::Log as _;
            if let Some(peer) = peer {
                H::Log::warn(format_args!("{}: {error}", peer.into_std()));
            }
            *due = now.after(AGAIN);
        }
        self.asks.turn(pool, hold, wire)
    }

    fn late(&mut self, _: Option<&mut ()>) -> ops::ControlFlow<()> {
        match &self.start {
            None => self.asks.late(),
            Some(_) => ops::ControlFlow::Break(()),
        }
    }

    fn end(self, host: &mut H, _: io::Cause<crate::Error>) {
        if self.told.is_some() {
            host.desk().own.told.lost();
        }
    }
}
