use cartel_core::queue;
use dope::core::driver::route;
use dope::core::driver::settings::errors;
use o3::alloc;
use std::time;

use crate::client;
use crate::client::ops::scripts::Invocation;
use crate::client::settings::Config;
use crate::protocol::parser::frame;
use dope::manifold::app::env;
use dope::manifold::network::client::topology::plan;
use dope::manifold::network::wire::Identity;
use dope::manifold::service::health;
use dope::net;

#[derive(Debug)]
pub enum Error {
    Allocation(alloc::Error),
    Queue(queue::Mismatch),
    Retry(health::Error),
    Connector(errors::Claim),
}

impl From<alloc::Error> for Error {
    fn from(err: alloc::Error) -> Self {
        Self::Allocation(err)
    }
}

pub struct Plan<const ID: u8 = 0> {
    pub(in crate::client) config: Config,
}

impl<const ID: u8> Plan<ID> {
    pub fn new(config: Config) -> Self {
        Self { config }
    }

    pub fn plan(
        &self,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<plan::Plan<route::KeyTag<ID>, { client::CONNECTOR_CONNECTION_LIMIT }>, Error> {
        plan::Plan::new(
            self.config.connections(),
            plan::Spec::new(base, max)
                .map_err(Error::Retry)?
                .with_egress(self.config.egress()),
        )
        .map_err(Error::Connector)
    }

    pub fn assemble<E, I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize>(
        self,
        set: crate::Endpoints<<E::Transport as net::Transport>::Addr>,
        base: time::Duration,
        max: time::Duration,
        init: frame::Plan<I, EXPECTED, COUNT>,
    ) -> Result<client::Node<ID, E, frame::Plan<I, EXPECTED, COUNT>>, Error>
    where
        E: env::Spec<Wire = Identity>,
        E::Transport: net::Transport,
    {
        let plan = self.plan(base, max)?;
        Ok(client::Node {
            config: self.config,
            set,
            plan,
            init,
        })
    }
}
