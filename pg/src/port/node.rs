use crate::port::{
    Build, CONNECTOR_CONNECTION_LIMIT, Instance, Port,
    config::setup::{Plan, Prepared},
};
use dope::{
    core::{
        client::provider,
        driver::{
            self,
            route::KeyTag,
            settings::{self, claim, errors},
        },
    },
    manifold::{
        app::{creation, env},
        network::{client::topology::plan, wire::Identity},
        service,
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};

pub struct Node<
    I: Instance,
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
> {
    pub settings: Plan<I, ID>,
    pub set: service::Snapshot<
        service::Endpoint<
            <E::Transport as net::Transport>::Addr,
            <E::Transport as net::Transport>::Addr,
        >,
    >,
    pub plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
}

impl<I: Instance, const ID: u8, E: env::Spec> settings::Resource for Node<I, ID, E> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<I, const ID: u8, E> provider::Setup for Node<I, ID, E>
where
    I: Instance,
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Error = Build;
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
        = Port<'d, I, ID>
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
