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
        network::{
            client::Pool,
            client::topology::plan,
            wire::{Identity, domain},
        },
        service::{bindings, health, sync},
    },
    net,
    runtime::random,
};

pub type Host<'port, 'parser, 'w, 'd, const ID: u8, E, Init> = Pool<
    'w,
    'd,
    route::KeyTag<ID>,
    { client::CONNECTOR_CONNECTION_LIMIT },
    bindings::Bound<
        'port,
        'd,
        crate::Port<'parser, 'd, ID>,
        Init,
        route::KeyTag<ID>,
        { client::CONNECTOR_CONNECTION_LIMIT },
    >,
    sync::Replace,
    <<E as env::Spec>::Transport as net::Transport>::Addr,
    E,
    16,
>;

pub struct Node<const ID: u8, E: env::Spec, Init = init::Plan> {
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
    pub fn try_bind<'port, E, I: Invocation + Unpin + 'd, const EXPECTED: i64, const COUNT: usize>(
        &'port self,
        config: &Config,
        init: init::Plan<I, EXPECTED, COUNT>,
        plan: plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>,
        set: client::Snapshot<E>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Host<'port, 'parser, 'd, 'd, ID, E, init::Plan<I, EXPECTED, COUNT>>, creation::Error>
    where
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let memory = config.memory_bound().ingress;
        let ingress = session::ingress::Plan::local(
            session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let setup = session::Setup::new(bindings::Bound::bind(self, init), ingress);
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let pool = plan
            .bind(domain::Local::new(Identity), hash)
            .prepare::<_, _, sync::Replace, _, E, 16>(setup, set, driver)?;
        Ok(pool)
    }
}
