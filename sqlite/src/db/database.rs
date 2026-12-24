use crate::{
    conn::link,
    stmt::{answer, args},
};
use dope::queue;
use dope_fiber::{ask, mutex, resource};
use dope_manifold::{conn, keep, log, worker};
use dope_sys::ring;
use std::{marker, mem, num, time};

/// the connection of this worker: whoever asks stands in line for it
pub struct Database<S> {
    link: mutex::Handle<Box<link::Link>>,
    busy: time::Duration,
    model: marker::PhantomData<fn() -> S>,
}

impl<S> Copy for Database<S> {}

impl<S> Clone for Database<S> {
    fn clone(&self) -> Self {
        *self
    }
}

type Port<'d> = mutex::Port<'d, Box<link::Link>>;

impl<S> Database<S> {
    pub(super) fn new<'d, P>(
        link: Box<link::Link>,
        site: &resource::Site<'_, 'd, P>,
        bed: &'d mut mem::MaybeUninit<Port<'d>>,
    ) -> (Self, &'d Port<'d>) {
        let busy = link.limits.busy_timeout;
        let port = bed.write(mutex::Port::new(site.gate, link));
        let db = Self {
            link: port.handle(site.at),
            busy,
            model: marker::PhantomData,
        };
        (db, port)
    }

    pub fn begin(self) -> crate::Begin<S, crate::Deferred> {
        use crate::db::wait::Wait;
        crate::Begin::new(self.link.lock(), Wait::new(self.busy))
    }
}

impl<S: crate::Catalog> resource::Resource for Database<S> {
    type Config<'a> = &'a crate::Config;
    type Error = crate::Error;
    type Store = ();
    type Bed<'d> = mem::MaybeUninit<Port<'d>>;
    type Part<'d> = &'d Port<'d>;
    type Door<'d, I> = ();
    type Asks<'d, I, const J: usize> = keep::Plain<mutex::Place<'d, Box<link::Link>, I>>;

    fn rows(_: &crate::Config, _: num::NonZeroUsize) -> Result<u32, resource::Few> {
        Ok(0)
    }

    fn open<'d, P, I>(
        config: &crate::Config,
        site: resource::Site<'_, 'd, P>,
        (): &'d mut (),
        bed: &'d mut Self::Bed<'d>,
    ) -> Result<resource::Opened<'d, Self, I>, crate::Error> {
        let link = config.stage::<S>()?.end()?;
        let (handle, part) = Self::new(link, &site, bed);
        Ok(resource::Opened {
            handle,
            part,
            door: (),
        })
    }

    fn judge<L: log::Log>(config: &crate::Config, faults: &mut resource::Faults) {
        use crate::Staged;
        if let Err(cause) = config.stage::<S>().and_then(Staged::whole) {
            faults.add(cause);
        }
    }
}

impl<'d, S, N, H, I> resource::Mount<'d, N, H, I> for Database<S>
where
    S: crate::Catalog,
    N: worker::Nat,
    H: ask::Ports<'d, Port<'d>, I> + dope_fiber::Gated<'d>,
{
    type Place = ();
    type Kinds = mutex::Keeper<'d, Box<link::Link>, H, I>;

    fn mount<K: ring::raw::Kernel>(
        (): (),
        (): &'d mut (),
        _: &mut queue::Ring<'d, K>,
        _: &mut H,
    ) -> Result<Self::Kinds, conn::Miss> {
        Ok(mutex::Keeper::NEW)
    }
}

impl<'p, S, Q> crate::Source<'p, Q> for Database<S>
where
    Q: for<'a> crate::Query<Answer: answer::Answer, Params<'a>: args::Args>,
    S: crate::Catalog + crate::Holds<Q::Model>,
{
    type Call = <Q::Answer as answer::Answer>::Call<'p, Q::Params<'p>>;

    fn start(self, params: Q::Params<'p>, _: cartel_core::Pass) -> Self::Call {
        use crate::db::run::ask::{Ask, Way};
        Ask::new::<S, Q>(Way::Line(self.link.lock()), params, self.busy).into()
    }
}
