use crate::{
    port::{
        Build, Connector, Endpoints, Instance, Link, Node, Port, config,
        requests::cancel::{Control, Storage},
    },
    protocol::{Codec, logic},
};
use dope::{
    core::driver::{
        self,
        route::{Identity, KeyTag, table::conn},
        settings::Resource,
    },
    manifold::{
        app::{creation, env},
        client::{
            session::ingress,
            side::{self, registry},
        },
        network::{client::topology::plan, conn::pool::change},
        service::{
            bindings::failures::{self, end, start},
            health,
        },
    },
    net,
    runtime::random,
};
use o3::base::cell::region;
use std::time;

pub struct Prepared<const ID: u8, E: env::Spec, M = plan::Side> {
    pub(in crate::port) protocol: Codec,
    pub(in crate::port) ingress: ingress::Plan<ingress::Local>,
    pub(in crate::port) plan: Link<ID, M>,
    pub(in crate::port) set: Endpoints<<E::Transport as net::Transport>::Addr>,
}

impl<const ID: u8, E: env::Spec> Prepared<ID, E, plan::Standard> {
    pub fn bind_wire<'w, 'port, 'd, I, W, F>(
        self,
        port: &'port Port<'d, I, ID>,
        wire: W,
        failures: F,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, <KeyTag<ID> as Identity>::Path>,
        domains: &'d mut <Node<I, ID, E> as Resource>::Domains,
    ) -> Result<
        Connector<'w, 'port, 'd, I, ID, E, side::Disabled, failures::External<F>>,
        creation::Error,
    >
    where
        'd: 'w + 'port,
        I: Instance<Installation = plan::Standard>,
        E::Wire: 'd,
        <E::Transport as net::Transport>::Addr: Eq,
        W: change::Prepare<'w, 'd, KeyTag<ID>, E::Wire>,
        F: start::Sink<'w, 'd, E::Wire, KeyTag<ID>> + end::Sink<'w, 'd, E::Wire, KeyTag<ID>>,
    {
        let app = logic::Session {
            port,
            codec: self.protocol,
        };
        let hash = random::HashState::new(driver, health::Domain::for_id(ID));
        let (origin, leaf) = seed.split();
        self.plan.bind(wire, hash, origin, leaf, domains).prepare(
            self.ingress,
            failures::External(failures),
            app,
            self.set,
            driver,
        )
    }
}

pub trait Installation: plan::Mode + Sized {
    type Control<'d, const ID: u8>;
    fn reserve<'d, const ID: u8>(capacity: conn::Capacity) -> Result<Self::Control<'d, ID>, Build>;
}

impl Installation for plan::Side {
    type Control<'d, const ID: u8> = Control<'d, ID>;
    fn reserve<'d, const ID: u8>(capacity: conn::Capacity) -> Result<Self::Control<'d, ID>, Build> {
        Ok(Control {
            cancel: registry::Table::try_new(capacity).map_err(Build::Cancel)?,
            buffer: Storage::try_new(capacity).map_err(Build::CancelBuffer)?,
        })
    }
}

impl Installation for plan::Standard {
    type Control<'d, const ID: u8> = ();
    fn reserve<'d, const ID: u8>(_: conn::Capacity) -> Result<Self::Control<'d, ID>, Build> {
        Ok(())
    }
}

pub struct Plan<I: Instance, const ID: u8 = 0> {
    pub(in crate::port) database: crate::Config,
    pub(in crate::port) config: config::Config<I::Policy, I::Installation>,
}

impl<I: Instance, const ID: u8> Plan<I, ID> {
    pub fn config(&self) -> &config::Config<I::Policy, I::Installation> {
        &self.config
    }

    pub fn assemble<E: env::Spec>(
        self,
        set: Endpoints<<E::Transport as net::Transport>::Addr>,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<Node<I, ID, E>, health::Error> {
        let plan =
            plan::Layout::from(self.config.connections).into_plan(plan::Spec::new(base, max)?);
        Ok(Node {
            settings: self,
            set,
            plan,
        })
    }
}
