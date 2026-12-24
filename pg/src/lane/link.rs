use crate::{lane, login};
use dope_manifold::{
    conn, desk,
    io::{self, layer},
};
use std::{marker, ops};

pub struct Link<'d, S: crate::Catalog, H, I, T> {
    phase: Phase<'d, S>,
    host: marker::PhantomData<fn(&mut H, S, I, T)>,
}

enum Phase<'d, S: crate::Catalog> {
    Ready(lane::flight::Flight<'d, S>),
    Start(login::Start),
    Cancel(Option<desk::Tag<'d, lane::Pg<S>>>),
}

impl<'d, S: crate::Catalog, H, I, T: layer::Client> conn::Kind<'d> for Link<'d, S, H, I, T>
where
    H: layer::Lend<'d, lane::Pg<S>, T, I>,
{
    type Protocol = T::Wire<'d, lane::Pg<S>, Self>;
    type Intake = conn::Own<{ desk::LANES }>;
    type Door = desk::Dial<'d, lane::Pg<S>, I>;
    type Pace = cartel_core::defaults::Pace;
    const BESIDE: bool = true;
}

impl<'d, S: crate::Catalog, H, I, T: layer::Client> layer::Secure<'d, T::Side>
    for Link<'d, S, H, I, T>
where
    H: layer::Lend<'d, lane::Pg<S>, T, I>,
{
    fn tls(host: &mut H, _: &mut Self::Hold, _: u8) -> Option<T::Side> {
        host.side()
    }
}

impl<'d, S: crate::Catalog, H, I, T: layer::Client> desk::Carry<'d, lane::Pg<S>>
    for Link<'d, S, H, I, T>
where
    H: layer::Lend<'d, lane::Pg<S>, T, I>,
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        cause.into()
    }
}

impl<'d, S: crate::Catalog, H, I, T: layer::Client> io::Protocol<'d> for Link<'d, S, H, I, T>
where
    H: layer::Lend<'d, lane::Pg<S>, T, I>,
{
    type Host = H;
    type Hold = desk::Lane<'d, lane::Pg<S>>;
    type Work = desk::Wait<'d, lane::Pg<S>, I>;
    type Load = &'d [u8];
    type Error = crate::Error;
    const RX: usize = crate::defaults::WINDOW;
    /// one question, and what stands around it: ROLLBACK TO, `lock_timeout`, Execute, Sync
    const TX: usize = <lane::Pg<S> as desk::Pool>::UP + 1024;
    const DUPLEX: bool = true;
    const FIRST: bool = true;

    fn open(host: &mut H, hold: &mut Self::Hold, from: io::Origin) -> Self {
        Self {
            phase: match hold.serves(host.desk()) {
                0 => Phase::Start(login::Start::Send(from.leaf.map(Box::from))),
                _ => Phase::Cancel(None),
            },
            host: marker::PhantomData,
        }
    }

    fn turn<'w, O: io::Out<'w, Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            work,
            host,
            io: wire,
        }: io::Turn<'_, 'w, 'd, Self, O>,
    ) -> Result<io::Pause, crate::Error> {
        let desk = host.desk();
        loop {
            use crate::stmt::plan::Plan;
            let start = match &mut self.phase {
                Phase::Ready(flight) => return flight.turn(desk, hold, work, wire),
                Phase::Start(start) => start,
                Phase::Cancel(tag) => {
                    use dope_manifold::{desk::Next, io::Step};
                    if wire.seen.ended {
                        if let Some(tag) = tag.take() {
                            use crate::lane::Reply;
                            tag.done(desk, Reply::Done(0));
                        }
                        return Ok(Step::Close.into());
                    }
                    if tag.is_none()
                        && let Some(Next::Query(pull)) = hold.pull(desk, wire.seen.wake())
                    {
                        let said = wire.out.space().put(pull.ask().bytes);
                        said.map_err(|_full| crate::Error::Broken("no room for a cancel"))?;
                        *tag = Some(pull.mark(usize::MAX).0);
                    }
                    return Ok(Step::Read.into());
                }
            };
            let (login, out) = (&mut desk.own, &mut wire.out.space());
            let known = match start.turn::<H::Log>(Plan::of::<S>(), login, &mut wire.input, out)? {
                Ok(known) => known,
                Err(step) => return Ok(step.into()),
            };
            hold.clean(desk);
            let alone = desk.own.alone.clone();
            let flight = lane::flight::Flight::new(alone, known, wire.seen.now);
            self.phase = Phase::Ready(flight);
        }
    }

    fn late(&mut self, _: Option<&mut Self::Work>) -> ops::ControlFlow<()> {
        match &self.phase {
            Phase::Ready(flight) if flight.waits => ops::ControlFlow::Continue(()),
            _ => ops::ControlFlow::Break(()),
        }
    }
}
