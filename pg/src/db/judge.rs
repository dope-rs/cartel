use crate::{defaults, lane, login, stmt::plan};
use dope_fiber::{ask, resource};
use dope_manifold::{
    desk,
    io::{self, layer},
    log,
};
use std::{marker, net, num};

pub(super) struct Check<S>(marker::PhantomData<S>);

pub(super) struct Judge<S: crate::Catalog>(ask::Handle<Check<S>>);

type Wrong = Vec<(u16, &'static crate::Error)>;

impl<S: crate::Catalog> Judge<S> {
    pub(super) fn boot<T: layer::Client, L: log::Log>(
        config: &crate::Config,
    ) -> Result<(), crate::config::Error> {
        use crate::config::Address;
        use dope::native::Engine;
        use dope_fiber::{Service as _, resource::Error};
        let Address { peer, .. } = config
            .address
            .as_ref()
            .map_err(|cause| crate::config::Error::Invalid(cause.clone()))?;
        let boot = Boot::<S, T>(marker::PhantomData);
        let error = match boot.run::<Engine, (), 1>(config) {
            Ok(Ok(wrong)) => return Self::judge::<L>(peer, wrong),
            Ok(Err(error)) => error,
            Err(Error::Open(cause)) => return Err(cause),
            Err(cause) => return Err(crate::config::Error::Denied(cause.to_string().into())),
        };
        let is_away = match &error {
            crate::Error::Fault(crate::Fault::Denied(cause)) => {
                matches!(cause, crate::Error::Database(report) if report.is_away())
            }
            error => error.is_away(),
        };
        if !is_away {
            return Err(crate::config::Error::Denied(error.to_string().into()));
        }
        L::warn(format_args!(
            "{peer}: {error}: the program starts, its statements are judged when PostgreSQL is there"
        ));
        Ok(())
    }

    fn judge<L: log::Log>(
        peer: &dope_dns::Target,
        mut wrong: Wrong,
    ) -> Result<(), crate::config::Error> {
        use cartel_core::{Places, Refusals};
        let mut list = Vec::new();
        wrong.sort_by_key(|one| one.0);
        let mut wrong = wrong.into_iter().peekable();
        let mut places = Places::new(S::LISTS);
        while let Some(place) = places.next() {
            use cartel_core::Refusal;
            match wrong.next_if(|one| one.0 == place.at) {
                None => {}
                Some((_, cause)) if cause.is_away() => L::warn(format_args!(
                    "{peer}: {cause}: this statement could not be judged now, the next login does it"
                )),
                Some((_, cause)) => list.push(Refusal {
                    name: place.item.name,
                    sql: place.item.sql,
                    why: cause.why().into(),
                }),
            }
        }
        if list.is_empty() {
            return Ok(());
        }
        Err(crate::config::Error::Refused(Refusals::from(list)))
    }
}

impl<S: crate::Catalog> Copy for Judge<S> {}

impl<S: crate::Catalog> Clone for Judge<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: crate::Catalog> From<ask::Handle<Check<S>>> for Judge<S> {
    fn from(handle: ask::Handle<Check<S>>) -> Self {
        Self(handle)
    }
}

impl<S: crate::Catalog> desk::Pool for Check<S> {
    type Query = ();
    type Reply = Wrong;
    type Fault = crate::Fault;
    type Pin = ();
    type Own = login::State;
    const DEPTH: usize = 1;
    const ENDLESS: bool = false;
    const MOST: u32 = 0;
    const UP: usize = 0;
    const RETRY: desk::Retry = defaults::RETRY;
    const WARM: bool = false;
}

impl<S: crate::Catalog> resource::Remote for Judge<S> {
    type Config = crate::Config;
    type Error = crate::config::Error;
    type Pool = Check<S>;
    type Link<'d, H, I, T: layer::Client> = lane::Side<Link<S>, H, I, T>;

    fn most(_: &crate::Config) -> Option<num::NonZeroU32> {
        None
    }

    fn open<T: layer::Client>(
        config: &crate::Config,
    ) -> Result<resource::Address<Check<S>, T>, crate::config::Error> {
        let (peer, own) = config.open(0)?;
        let tls = config.tls::<T>(&peer)?;
        Ok(resource::Address { peer, tls, own })
    }
}

pub(super) struct Link<S>(Wrong, marker::PhantomData<fn(S)>);

impl<'d, S: crate::Catalog> lane::Then<'d> for Link<S> {
    type Pool = Check<S>;
    const PLAN: plan::Plan = plan::Plan::of::<S>();
    /// as a lane has it
    const TX: usize = defaults::QUESTION + 1024;

    fn login(own: &mut login::State) -> &mut login::State {
        own
    }

    fn begin(_: &desk::Desk<'d, Check<S>>, known: login::Known) -> Self {
        Self(known.wrong, marker::PhantomData)
    }

    fn turn<'w, O: io::Out<'w, &'d [u8]>>(
        &mut self,
        desk: &mut desk::Desk<'d, Check<S>>,
        hold: &mut desk::Lane<'d, Check<S>>,
        wire: &mut io::Io<'w, 'd, O>,
    ) -> Result<io::Pause, crate::Error> {
        use dope_manifold::{desk::Next, io::Step};
        use std::mem::take;
        let Some(Next::Query(pull)) = hold.pull(desk, wire.seen.wake()) else {
            return Ok(Step::Rest.into());
        };
        let (tag, ()) = pull.mark(usize::MAX);
        tag.done(desk, take(&mut self.0));
        Ok(Step::Close.into())
    }

    fn is_quiet(&self) -> bool {
        false
    }

    fn end<L: log::Log>(self, _: Option<net::SocketAddr>, _: io::Cause<crate::Error>) {}
}

struct Read;

impl<S: crate::Catalog> ask::Shape<Check<S>> for Read {
    type Up = ask::Bare;
    type View<'l> = Wrong;
    type Owned = Wrong;
    type Error = crate::Error;

    fn view(reply: Wrong, _: &[u8]) -> Result<Wrong, crate::Error> {
        Ok(reply)
    }

    fn to_owned(view: Wrong) -> Result<Wrong, crate::Error> {
        Ok(view)
    }

    fn is_kept(&self) -> bool {
        false
    }
}

struct Boot<S, T>(marker::PhantomData<(S, T)>);

#[dope_fiber::service]
impl<S: crate::Catalog, T: layer::Client> Boot<S, T> {
    async fn serve(&mut self, judge: resource::Over<Judge<S>, T>) -> Result<Wrong, crate::Error> {
        use crate::defaults::BOOT;
        judge.0.ask((), Read).timeout(BOOT).await
    }
}
