use crate::protocol::parser::frame;
use crate::{
    Port,
    client::{self, ops::scripts::Invocation, plan::Error, settings::Config},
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
        client::conn::engine::Machine,
        service::{self, discover, sync},
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};

pub struct Node<
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
    Init = frame::Plan,
> {
    pub config: Config,
    pub set: client::Snapshot<E>,
    pub plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
    pub init: Init,
}

impl<const ID: u8, E: env::Spec, Init> settings::Resource for Node<ID, E, Init> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<'storage, 'd: 'storage, const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    provider::Bind<'d, Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>>
    for Port<'storage, 'd, ID>
where
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Invocation + Unpin + 'd,
{
    type Error = creation::Error;
    type Root<'port>
        = Machine<
        'port,
        'd,
        route::KeyTag<ID>,
        frame::Plan<I, EXPECTED, COUNT, &'port Self>,
        service::Pool<
            'd,
            route::KeyTag<ID>,
            E::Transport,
            sync::Replace,
            <E::Transport as net::Transport>::Addr,
            16,
            discover::Silent<{ client::CONNECTOR_CONNECTION_LIMIT }>,
        >,
        E,
    >
    where
        Self: 'port,
        'd: 'port;

    fn bind<'port>(
        &'port self,
        Node {
            config,
            set,
            plan,
            init,
        }: Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        self.try_bind(&config, init, plan, set, driver)
    }
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize> provider::Setup
    for Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>
where
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Invocation + Unpin,
{
    type Error = Error;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Self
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
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd,
    {
        let port = Port::try_new(&self.config, storage, driver)?;
        Ok((port, self))
    }
}
