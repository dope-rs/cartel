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
        network::{client, client::topology::plan, wire::Identity},
        service::{bindings::failures, sync},
    },
    net,
};

pub type Host<'port, 'w, 'd, I, const ID: u8, E> = client::Pool<
    'w,
    'd,
    KeyTag<ID>,
    { port::CONNECTOR_CONNECTION_LIMIT },
    logic::Session<'port, 'd, I, ID>,
    sync::Replace,
    <<E as env::Spec>::Transport as net::Transport>::Addr,
    E,
    16,
    side::Enabled<&'port registry::Registry<'d, port::Payload, KeyTag<ID>>>,
    failures::Root,
>;

pub struct Node<
    I: port::Instance,
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<net::tcp::Tcp, Identity, dope::manifold::timing::Throughput>,
> {
    pub settings: port::Plan<I, ID>,
    pub set: port::Snapshot<E>,
    pub plan: plan::Plan<KeyTag<ID>, { port::CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
}

impl<I: port::Instance, const ID: u8, E: env::Spec> settings::Resource for Node<I, ID, E> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<I, const ID: u8, E> dope::core::client::provider::Setup for Node<I, ID, E>
where
    I: port::Instance,
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Error = port::Build;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Prepared<ID, E>
    where
        Self: 'd;
    type Storage<'d>
        = ()
    where
        Self: 'd;
    type Port<'storage, 'd>
        = port::Port<'d, I, ID>
    where
        Self: 'd,
        'd: 'storage;

    fn prepare<'storage, 'd: 'storage>(
        self,
        _: &'storage mut (),
        driver: &mut driver::Local<'d>,
    ) -> Result<(Self::Port<'storage, 'd>, Self::Pending<'d>), Self::Error>
    where
        Self: 'd,
    {
        let Self {
            settings,
            set,
            plan,
        } = self;
        let (port, protocol, ingress) = settings.prepare(driver)?;
        Ok((
            port,
            Prepared {
                protocol,
                ingress,
                plan,
                set,
            },
        ))
    }
}

pub struct Prepared<const ID: u8, E: env::Spec> {
    pub(super) protocol: crate::protocol::Codec,
    pub(super) ingress: session::ingress::Plan<session::ingress::Local>,
    pub(super) plan: plan::Plan<KeyTag<ID>, { port::CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
    pub(super) set: port::Snapshot<E>,
}
