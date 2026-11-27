use crate::{port, protocol::logic};
use dope::{
    core::driver::{
        self,
        route::KeyTag,
        settings,
        settings::{claim, errors},
    },
    manifold::{
        app::{creation, env},
        client::{session, side, side::registry},
        network::{
            client,
            client::topology::plan,
            wire::{Identity, domain},
        },
        service::{bindings, health, sync},
    },
    net,
    runtime::random,
};

pub type Host<'port, 'w, 'd, I, const ID: u8, E> = client::Pool<
    'w,
    'd,
    KeyTag<ID>,
    { port::CONNECTOR_CONNECTION_LIMIT },
    bindings::Bound<
        'port,
        'd,
        port::Port<'d, I, ID>,
        logic::Session,
        KeyTag<ID>,
        { port::CONNECTOR_CONNECTION_LIMIT },
    >,
    sync::Replace,
    <<E as env::Spec>::Transport as net::Transport>::Addr,
    E,
    16,
    side::Enabled<&'port registry::Registry<'d, port::Backend<'d, ID>, KeyTag<ID>>>,
>;

pub struct Node<I: port::Instance, const ID: u8, E: env::Spec> {
    pub settings: port::Plan<I, ID>,
    pub set: port::Snapshot<E>,
    pub plan: plan::Plan<KeyTag<ID>, { port::CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
}

impl<I: port::Instance, const ID: u8, E: env::Spec> Node<I, ID, E> {
    pub(super) const fn new(
        settings: port::Plan<I, ID>,
        set: port::Snapshot<E>,
        plan: plan::Plan<KeyTag<ID>, { port::CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
    ) -> Self {
        Self {
            settings,
            set,
            plan,
        }
    }
}

impl<I: port::Instance, const ID: u8, E: env::Spec> settings::Resource for Node<I, ID, E> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<'d, I: port::Instance, const ID: u8> port::Port<'d, I, ID> {
    pub fn try_bind<'port, E>(
        &'port self,
        protocol: logic::Session,
        ingress: session::ingress::Plan<session::ingress::Local>,
        plan: plan::Plan<KeyTag<ID>, { port::CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
        set: port::Snapshot<E>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Host<'port, 'd, 'd, I, ID, E>, creation::Error>
    where
        I: 'port,
        E: env::Spec<Wire = Identity> + 'd,
        <E::Transport as net::Transport>::Addr: Eq,
    {
        let setup = session::Setup::new(bindings::Bound::bind(self, protocol), ingress);
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let pool = plan
            .bind(domain::Local::new(Identity), hash)
            .prepare::<_, _, _, sync::Replace, _, E, 16>(
                setup,
                side::Enabled::new(&self.lifecycle.cancel),
                set,
                driver,
            )?;
        Ok(pool)
    }
}
