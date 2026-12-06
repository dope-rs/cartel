use crate::port::{Endpoints, Instance, Node, config};
use dope::{
    manifold::{
        app::env,
        network::{client::topology::plan, wire::Identity},
        service::health,
    },
    net,
};
use std::time;

pub struct Plan<I: Instance, const ID: u8 = 0> {
    pub(in crate::port) database: crate::Config,
    pub(in crate::port) config: config::Config<I::Policy>,
}

impl<I: Instance, const ID: u8> Plan<I, ID> {
    pub fn config(&self) -> &config::Config<I::Policy> {
        &self.config
    }

    pub fn assemble<E>(
        self,
        set: Endpoints<<E::Transport as net::Transport>::Addr>,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<Node<I, ID, E>, health::Error>
    where
        E: env::Spec<Wire = Identity>,
    {
        let plan =
            plan::Layout::from_side(self.config.side()).into_plan(plan::Spec::new(base, max)?);
        Ok(Node {
            settings: self,
            set,
            plan,
        })
    }
}
