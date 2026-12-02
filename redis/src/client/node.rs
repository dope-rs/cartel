use crate::client::{
    self,
    ops::scripts::Invocation,
    settings::{Config, init},
};
use dope::{
    core::driver::{
        self, route, settings,
        settings::{claim, errors},
    },
    manifold::{
        app::{creation, env},
        client::session,
        network::{client::Pool, client::topology::plan, wire::Identity},
        service::{bindings::failures, health, sync},
    },
    net,
    runtime::random,
};

pub type Host<'w, 'd, const ID: u8, E, N> = Pool<
    'w,
    'd,
    route::KeyTag<ID>,
    { client::CONNECTOR_CONNECTION_LIMIT },
    N,
    sync::Replace,
    <<E as env::Spec>::Transport as net::Transport>::Addr,
    E,
    16,
>;

pub struct Node<
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<net::tcp::Tcp, Identity, dope::manifold::timing::Throughput>,
    Init = init::Plan,
> {
    pub config: Config,
    pub set: client::Snapshot<E>,
    pub plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
    pub init: Init,
}

impl<const ID: u8, E: env::Spec, I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize>
    Node<ID, E, init::Plan<I, EXPECTED, COUNT>>
{
    pub(super) const fn new(
        config: Config,
        set: client::Snapshot<E>,
        plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
        init: init::Plan<I, EXPECTED, COUNT>,
    ) -> Self {
        Self {
            config,
            set,
            plan,
            init,
        }
    }
}

impl<const ID: u8, E: env::Spec, Init> settings::Resource for Node<ID, E, Init> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<'parser, 'd, const ID: u8> crate::Port<'parser, 'd, ID> {
    pub fn try_bind<
        'port,
        E,
        I: Invocation + Unpin + 'port,
        const EXPECTED: i64,
        const COUNT: usize,
    >(
        &'port self,
        config: &Config,
        init: init::Plan<I, EXPECTED, COUNT>,
        plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
        set: client::Snapshot<E>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Host<'port, 'd, ID, E, init::Plan<I, EXPECTED, COUNT, &'port Self>>, creation::Error>
    where
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let memory = config.memory_bound().ingress;
        let ingress = session::ingress::Plan::local(
            session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let app = init.bind(self);
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let pool = plan
            .bind(Identity, hash)
            .prepare::<_, _, _, sync::Replace, _, E, 16>(
                ingress,
                failures::Root,
                app,
                set,
                driver,
            )?;
        Ok(pool)
    }
}

impl<const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    dope::core::client::provider::Setup for Node<ID, E, init::Plan<I, EXPECTED, COUNT>>
where
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Invocation + Unpin,
{
    type Error = client::plan::Error;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Self
    where
        Self: 'd;
    type Storage<'d>
        = crate::protocol::parser::storage::Storage<'d>
    where
        Self: 'd;
    type Port<'storage, 'd>
        = crate::Port<'storage, 'd, ID>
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
        let port = crate::Port::try_new(&self.config, storage, driver)?;
        Ok((port, self))
    }
}

impl<'storage, 'd: 'storage, const ID: u8, E, I, const EXPECTED: i64, const COUNT: usize>
    dope::core::client::provider::Bind<'d, Node<ID, E, init::Plan<I, EXPECTED, COUNT>>>
    for crate::Port<'storage, 'd, ID>
where
    E: env::Spec<Wire = Identity> + 'd,
    <E::Transport as net::Transport>::Addr: Eq,
    I: Invocation + Unpin + 'd,
{
    type Error = creation::Error;
    type Root<'port>
        = Host<'port, 'd, ID, E, init::Plan<I, EXPECTED, COUNT, &'port Self>>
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
        }: Node<ID, E, init::Plan<I, EXPECTED, COUNT>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self::Root<'port>, Self::Error>
    where
        'd: 'port,
    {
        self.try_bind(&config, init, plan, set, driver)
    }
}
