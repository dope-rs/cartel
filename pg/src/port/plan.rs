use std::{net::SocketAddr, time};

use cartel_core::{deadline, queue, reply};
use dope::manifold::{
    app::env,
    client::{session, side::registry},
    network::{client::topology::plan, wire::Identity},
    service::{self, health},
};

use o3::buffer::pool;

use crate::{
    port::{self, Node, config, replies, replies::groups},
    protocol,
};

pub struct Plan<I: port::Instance, const ID: u8 = 0> {
    pub(super) database: crate::Config,
    pub(super) config: config::Configuration<I::Policy>,
}

impl<I: port::Instance, const ID: u8> Plan<I, ID> {
    pub fn config(&self) -> &config::Configuration<I::Policy> {
        &self.config
    }

    pub fn try_tcp(
        self,
        set: service::Snapshot<service::Endpoint<SocketAddr, SocketAddr>>,
        base: time::Duration,
        max: time::Duration,
    ) -> Result<Node<I, ID>, health::Error> {
        self.assemble(set, base, max)
    }

    pub fn assemble<E>(
        self,
        set: port::Snapshot<E>,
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

    pub fn prepare<'d>(
        self,
        driver: &mut dope::core::driver::Local<'d>,
    ) -> Result<
        (
            port::Port<'d, I, ID>,
            protocol::Codec,
            session::ingress::Plan<session::ingress::Local>,
        ),
        port::Build,
    > {
        let Self { database, config } = self;
        let layouts = config.layouts();
        let cap = config.side().primary();
        let shared = port::Shared::try_new(
            database,
            &config,
            driver.driver_ref(),
            driver.region_token().proof(),
        )
        .map_err(port::Build::Runtime)?;
        let requests = pool::Pool::try_from(layouts.request_pool).map_err(port::Build::Requests)?;
        let controls = pool::Pool::try_from(layouts.control_pool).map_err(port::Build::Requests)?;
        let cancel = registry::Registry::try_new(cap).map_err(port::Build::Cancel)?;
        let buffer = port::backend::Storage::try_new(cap).map_err(port::Build::CancelBuffer)?;
        let queue = queue::Arena::try_new(layouts.request_queue, driver.region_token())
            .map_err(port::Build::Queue)?;
        let deadline = deadline::Source::new(driver.driver_ref().timer(), config.operation_window);
        let proof = driver.region_token().proof();
        let memory = config.memory_bound().ingress;
        let ingress = session::ingress::Plan::local(
            session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let protocol = protocol::Codec::new(&config);
        let storage =
            reply::Storage::try_new(layouts.response_arena, proof).map_err(port::Build::Replies)?;
        let diagnostics = match layouts.groups {
            Some(layout) => Some(groups::Access::try_new(
                layout,
                driver.state_token().proof(),
            )?),
            None => None,
        };
        let responses = storage
            .try_arena::<replies::ReplyFailure<'d>, replies::Tag<'d>>()
            .map_err(port::Build::Replies)?;
        let queue = queue
            .try_bind(responses.capacity())
            .map_err(port::Build::QueueDomain)?;
        let port = port::Port {
            shared,
            lifecycle: port::Cancel { cancel, buffer },
            deadline,
            inflight_limit: layouts.inflight,
            retention_headroom: layouts.retention_headroom,
            requests: port::requests::Storage {
                queue,
                frames: requests,
                controls,
            },
            responses,
            diagnostics,
        };
        Ok((port, protocol, ingress))
    }
}
