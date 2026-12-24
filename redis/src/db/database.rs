use crate::{config, defaults, lane, words};
use dope::timer;
use dope_fiber::{ask::hold, resource};
use dope_manifold::io::layer;
use std::{fmt, num};

const _: () = assert!(size_of::<Database>() <= 16);

/// questions that one fiber joins go out together, as a pipeline
#[derive(Clone, Copy)]
pub struct Database {
    handle: dope_fiber::ask::Handle<lane::Redis>,
    most: u32,
}

impl From<dope_fiber::ask::Handle<lane::Redis>> for Database {
    fn from(handle: dope_fiber::ask::Handle<lane::Redis>) -> Self {
        let most = defaults::ANSWER;
        Self { handle, most }
    }
}

impl resource::Remote for Database {
    type Config = crate::Config;
    type Error = config::Error;
    type Pool = lane::Redis;
    type Link<'d, H, I, T: layer::Client> = lane::Link<'d, H, I, T>;
    const EACH: num::NonZeroU32 = defaults::EACH;
    const GROUPS: num::NonZeroU32 = lane::Redis::GROUPS;

    fn most(config: &crate::Config) -> Option<num::NonZeroU32> {
        config.max_connections
    }

    fn open<T: layer::Client>(
        config: &crate::Config,
    ) -> Result<resource::Address<lane::Redis, T>, Self::Error> {
        use crate::lane::Own;
        let (peer, hello) = config.open()?;
        Ok(resource::Address {
            tls: config.tls::<T>(&peer)?,
            peer,
            own: Own::new(hello),
        })
    }
}

impl<K: fmt::Display + std::str::FromStr> resource::store::Behind<K> for Database {
    type Keys = crate::store::Keys;
    type Mark = crate::store::Mark;

    fn is_heard(keys: &Self::Keys) -> bool {
        keys.is_heard()
    }

    fn news(keys: &Self::Keys) -> Option<resource::store::News<K>> {
        keys.news()
    }

    fn read(
        keys: &Self::Keys,
        key: &K,
    ) -> impl dope_fiber::Op<Output = resource::store::Read<Self::Mark>> {
        keys.read(key)
    }

    fn fill(
        keys: &Self::Keys,
        mark: Self::Mark,
        bytes: &[u8],
        life: timer::Span,
    ) -> impl dope_fiber::Op<Output = ()> {
        keys.fill(mark, bytes, life)
    }
}

/// a cache in each worker, one connection for each: who holds a key hears of its change in the turn that answers it
impl<K: fmt::Display + std::str::FromStr> resource::store::Store<K> for Database {
    type Error = crate::Error;

    /// twice as many caches as `io-threads` wake these at each change: 4 on two CPUs leave a read 20 ms old, 1 below 5
    fn keys(self, name: &str) -> Self::Keys {
        use crate::ask::Act;
        crate::store::Keys::new(self.most(Act::most(true, self.most)), name)
    }

    fn remove(
        keys: &Self::Keys,
        key: &K,
    ) -> impl dope_fiber::Op<Output = Result<(), crate::Error>> {
        keys.remove(key)
    }
}

impl Database {
    pub fn most(self, bytes: u32) -> Self {
        Self {
            most: bytes,
            ..self
        }
    }

    pub(crate) fn handle(self) -> dope_fiber::ask::Handle<lane::Redis> {
        self.handle
    }

    pub(crate) fn ask<Q: crate::ask::Question>(
        &self,
        question: Q,
    ) -> impl dope_fiber::Op<Output = Result<Q::Own, crate::Error>> + use<Q> {
        let call = crate::ask::Call::new(question);
        self.handle.ask(call.head(self.most), call).into_owned()
    }

    /// on the connection where Redis tells what has changed
    pub(crate) fn told<Q: crate::ask::Question>(
        &self,
        question: Q,
    ) -> impl dope_fiber::Op<Output = Result<Q::Own, crate::Error>> + use<Q> {
        let call = crate::ask::Call::new(question);
        self.handle
            .at(lane::Redis::TOLD, call.head(self.most), call)
    }

    pub fn raw<T: crate::Shape>(
        &self,
        name: &str,
        args: impl words::Sequence,
    ) -> impl dope_fiber::Op<Output = Result<T, crate::Error>> {
        let call = crate::Command::raw::<T>(name, args);
        self.ask(crate::ask::Admit::<_, _, true>(call))
    }

    pub fn multi<B: crate::Batch>(
        &self,
        batch: B,
    ) -> impl dope_fiber::Op<Output = Result<B::Own, crate::Error>> {
        self.ask(crate::ask::Multi::new(batch))
    }

    pub fn connection(self) -> impl dope_fiber::Op<Output = Result<Connection, crate::Error>> {
        use crate::{command::ping, db::open::Open, lane::Ask};
        let ping = crate::ask::Call::new(ping());
        let keep = self.handle.hold(Ask::keep(defaults::ANSWER), (), ping);
        let most = self.most;
        Open { keep, most }
    }
}

pub struct Connection {
    pub(super) hold: hold::Hold<lane::Redis>,
    pub(super) most: u32,
}

impl Connection {
    pub fn most(self, bytes: u32) -> Self {
        Self {
            most: bytes,
            ..self
        }
    }

    pub(crate) fn ask<Q: crate::ask::Question>(
        &self,
        question: Q,
    ) -> impl dope_fiber::Op<Output = Result<Q::Own, crate::Error>> {
        let call = crate::ask::Call::new(question);
        self.hold.ask(call.head(self.most), call).into_owned()
    }

    pub fn raw<T: crate::Shape>(
        &self,
        name: &str,
        args: impl words::Sequence,
    ) -> impl dope_fiber::Op<Output = Result<T, crate::Error>> {
        let call = crate::Command::raw::<T>(name, args);
        self.ask(crate::ask::Admit::<_, _, false>(call))
    }

    /// `None` when a watched key has changed
    pub fn multi<B: crate::Batch>(
        &self,
        batch: B,
    ) -> impl dope_fiber::Op<Output = Result<Option<B::Own>, crate::Error>> {
        use crate::ask::Watched;
        self.ask(Watched(crate::ask::Multi::new(batch)))
    }
}
