use crate::{lane, login};
use dope_manifold::{conn, desk, io};
use std::{marker, ops};

pub struct Link<'d, S: crate::Catalog, H, I> {
    phase: Phase<'d, S>,
    host: marker::PhantomData<fn(&mut H, S, I)>,
}

enum Phase<'d, S: crate::Catalog> {
    Ready(lane::flight::Flight<'d, S>),
    Start(login::Start),
    Cancel(Option<desk::Tag<'d, lane::Pg<S>>>),
}

impl<'d, S: crate::Catalog, H: desk::Lend<'d, lane::Pg<S>, I>, I> conn::Kind<'d>
    for Link<'d, S, H, I>
{
    type Protocol = dope_tls::Wire<'d, dope_tls::Client, Self>;
    type Intake = conn::Own<{ desk::LANES }>;
    type Door = desk::Dial<'d, lane::Pg<S>, I>;
    type Pace = cartel_core::defaults::Pace;
    const BESIDE: bool = true;
}

impl<'d, S: crate::Catalog, H: desk::Lend<'d, lane::Pg<S>, I>, I>
    dope_tls::Secure<'d, dope_tls::Client> for Link<'d, S, H, I>
{
    fn tls(host: &mut H, _: &mut desk::Lane<'d, lane::Pg<S>>, _: u8) -> Option<dope_tls::Client> {
        host.desk().own.tls.clone()
    }
}

impl<'d, S: crate::Catalog, H: desk::Lend<'d, lane::Pg<S>, I>, I> desk::Carry<'d, lane::Pg<S>>
    for Link<'d, S, H, I>
{
    fn blame(cause: io::Cause<&crate::Error>) -> crate::Fault {
        cause.into()
    }
}

impl<'d, S: crate::Catalog, H: desk::Lend<'d, lane::Pg<S>, I>, I> io::Protocol<'d>
    for Link<'d, S, H, I>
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

    fn turn<P: io::Io<'d, Peer = (), Load = Self::Load>>(
        &mut self,
        io::Turn {
            hold,
            work,
            host,
            mut io,
        }: io::Turn<'_, 'd, Self, P>,
    ) -> Result<io::Answer<P>, crate::Error> {
        let desk = host.desk();
        loop {
            use crate::stmt::plan::Plan;
            let start = match &mut self.phase {
                Phase::Ready(flight) => return flight.turn(desk, hold, work, io),
                Phase::Start(start) => start,
                Phase::Cancel(tag) => {
                    use dope_manifold::desk::Next;
                    if io.is_ended() {
                        if let Some(tag) = tag.take() {
                            use crate::lane::Reply;
                            tag.done(desk, Reply::Done(0));
                        }
                        return Ok(io.close());
                    }
                    if tag.is_none()
                        && let Some(Next::Query(pull)) = hold.pull(desk, io.wake())
                    {
                        io.space()
                            .put(pull.ask().bytes)
                            .map_err(|_stall| crate::Error::Broken("no room for a cancel"))?;
                        *tag = Some(pull.mark(usize::MAX).0);
                    }
                    return Ok(io.read());
                }
            };
            let known;
            (io, known) = match start.turn::<H::Log, P>(Plan::of::<S>(), &mut desk.own, io)? {
                Ok(ready) => ready,
                Err(answer) => return Ok(answer),
            };
            hold.clean(desk);
            let alone = desk.own.alone.clone();
            let flight = lane::flight::Flight::new(alone, known, io.now());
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
