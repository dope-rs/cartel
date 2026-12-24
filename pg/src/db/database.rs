use crate::{config, defaults, lane};
use dope_fiber::{ask, resource};
use dope_manifold::{io::layer, log};
use std::num;

pub struct Database<S: crate::Catalog>(pub(crate) ask::Handle<lane::Pg<S>>);

impl<S: crate::Catalog> Database<S> {
    pub const fn begin(self) -> crate::Begin<S, 0, false, false> {
        crate::Begin::new(self)
    }
}

impl<S: crate::Catalog> Copy for Database<S> {}

impl<S: crate::Catalog> Clone for Database<S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: crate::Catalog> From<ask::Handle<lane::Pg<S>>> for Database<S> {
    fn from(handle: ask::Handle<lane::Pg<S>>) -> Self {
        Self(handle)
    }
}

impl<S: crate::Catalog> resource::Remote for Database<S> {
    type Config = crate::Config;
    type Error = config::Error;
    type Pool = lane::Pg<S>;
    type Link<'d, H, I, T: layer::Client> = lane::Link<'d, S, H, I, T>;
    const EACH: num::NonZeroU32 = defaults::EACH;
    const GROUPS: num::NonZeroU32 = lane::Pg::<S>::GROUPS;

    fn most(config: &crate::Config) -> Option<num::NonZeroU32> {
        config.max_connections
    }

    fn open<T: layer::Client>(
        config: &crate::Config,
    ) -> Result<resource::Address<lane::Pg<S>, T>, Self::Error> {
        use crate::stmt::plan::Plan;
        let (peer, own) = config.open(Plan::of::<S>().count)?;
        let tls = config.tls::<T>(&peer)?;
        Ok(resource::Address { peer, tls, own })
    }

    fn judge<T: layer::Client, L: log::Log>(config: &crate::Config, faults: &mut resource::Faults) {
        use crate::db::judge::Judge;
        config.warn::<T, L>();
        if let Err(cause) = Judge::<S>::boot::<T, L>(config) {
            faults.add(cause);
        }
    }
}

impl<'a, S: crate::Catalog, Q, M> crate::Source<'a, Q> for Database<S>
where
    Q: crate::Query<Answer: crate::Answer<Mode = M>>,
    crate::Call<ask::Handle<lane::Pg<S>>, M>: crate::Source<'a, Q>,
{
    const ADMITS: () = {
        use crate::stmt::text::Text;
        Text(Q::SQL).admits()
    };
    type Call = <crate::Call<ask::Handle<lane::Pg<S>>, M> as crate::Source<'a, Q>>::Call;

    fn start(self, params: Q::Params<'a>, pass: cartel_core::Pass) -> Self::Call {
        use std::marker::PhantomData;
        crate::Call(self.0, PhantomData::<M>).start(params, pass)
    }
}
