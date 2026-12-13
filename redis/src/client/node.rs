use crate::protocol::parser::frame;
use crate::{
    Port,
    client::{self, ops::scripts::Initial, plan::Error, settings::Config},
    protocol::parser::storage,
};
use dope::{
    core::{
        client::provider,
        driver::{
            self, route, settings,
            settings::{claim, errors},
        },
    },
    manifold::{
        app::{creation, env},
        network::{client::topology::plan, wire::Identity},
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};
use o3::base::cell::region;
use std::time;

type Link<const ID: u8> = plan::Plan<route::KeyTag<ID>, { client::CONN_LIMIT }>;

pub struct Node<
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
    Init = frame::Plan,
> {
    pub config: Config,
    pub set: crate::Endpoints<<E::Transport as net::Transport>::Addr>,
    pub plan: Link<ID>,
    pub init: Init,
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>
where
    E: env::Spec<Wire = Identity>,
    I: Initial + Unpin,
{
    pub fn new(
        config: Config,
        set: crate::Endpoints<<E::Transport as net::Transport>::Addr>,
        base: time::Duration,
        max: time::Duration,
        init: frame::Plan<I, EXPECTED, COUNT>,
    ) -> Result<Self, Error> {
        Ok(Self {
            plan: Port::<ID>::plan(&config, base, max)?,
            config,
            set,
            init,
        })
    }
}

impl<const ID: u8, E: env::Spec, Init> settings::Resource for Node<ID, E, Init> {
    type Domains = <Link<ID> as settings::Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize> provider::Setup
    for Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>
where
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Initial + Unpin,
{
    type Key = route::KeyTag<ID>;
    type Error = Error;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = (Self, plan::Grant<'d, route::KeyTag<ID>>)
    where
        Self: 'd;
    type Storage<'d>
        = storage::Storage<'d>
    where
        Self: 'd;
    type Port<'storage, 'd>
        = Port<'storage, 'd, ID>
    where
        Self: 'd,
        'd: 'storage;

    fn prepare<'storage, 'd: 'storage>(
        self,
        storage: &'storage mut Self::Storage<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, <Self::Key as route::Identity>::Path>,
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd,
    {
        let (grant, replies) = plan::Grant::new(seed);
        let port = Port::try_new(&self.config, storage, driver, replies)?;
        Ok((port, (self, grant)))
    }
}
