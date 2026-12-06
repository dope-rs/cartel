use crate::{
    port::{
        Build, CONNECTOR_CONNECTION_LIMIT, Cancel, Instance, Node, Port, config,
        replies::{self, groups},
        requests::{self, cancel::Storage},
        sessions::Shared,
    },
    protocol,
};
use cartel_core::{deadline, queue, reply};
use dope::{
    core::driver::{self, route::KeyTag},
    manifold::{
        app::env,
        client::{session::ingress, side::registry},
        network::{client::topology::plan, wire::Identity},
        service::{self, health},
    },
    net,
};
use o3::buffer::pool;
use std::time;

pub(in crate::port) type Snapshot<E> = service::Snapshot<
    service::Endpoint<
        <<E as env::Spec>::Transport as net::Transport>::Addr,
        <<E as env::Spec>::Transport as net::Transport>::Addr,
    >,
>;
pub struct Prepared<const ID: u8, E: env::Spec> {
    pub(in crate::port) protocol: protocol::Codec,
    pub(in crate::port) ingress: ingress::Plan<ingress::Local>,
    pub(in crate::port) plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
    pub(in crate::port) set: Snapshot<E>,
}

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
        set: Snapshot<E>,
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
        driver: &mut driver::Local<'d>,
    ) -> Result<
        (
            Port<'d, I, ID>,
            protocol::Codec,
            ingress::Plan<ingress::Local>,
        ),
        Build,
    > {
        let Self { database, config } = self;
        let layouts = config.layouts();
        let cap = config.side().primary();
        let shared = Shared::try_new(
            database,
            &config,
            driver.driver_ref(),
            driver.region_token().proof(),
        )
        .map_err(Build::Runtime)?;
        let frames = pool::Pool::try_from(layouts.requests.frames).map_err(Build::Requests)?;
        let controls = pool::Pool::try_from(layouts.requests.controls).map_err(Build::Requests)?;
        let cancel = registry::Registry::try_new(cap).map_err(Build::Cancel)?;
        let buffer = Storage::try_new(cap).map_err(Build::CancelBuffer)?;
        let queue = queue::Arena::try_new(layouts.requests.queue, driver.region_token())
            .map_err(Build::Queue)?;
        let deadline = deadline::Source::new(driver.driver_ref().timer(), config.operation_window);
        let proof = driver.region_token().proof();
        let memory = config.memory_bound().ingress;
        let ingress =
            ingress::Plan::local(ingress::Bytes::from_limit(memory.retained), memory.owners);
        let protocol = protocol::Codec::new(&config);
        let storage =
            reply::raw::Storage::try_new(layouts.response_arena, proof).map_err(Build::Replies)?;
        let reports = match layouts.groups {
            Some(layout) => Some(groups::raw::Access::try_new(
                layout,
                driver.state_token().proof(),
            )?),
            None => None,
        };
        let replies = storage
            .try_arena::<replies::ReplyFailure<'d>, replies::Tag<'d>>()
            .map_err(Build::Replies)?;
        let queue = queue
            .try_bind(replies.capacity())
            .map_err(Build::QueueDomain)?;
        let port = Port {
            shared,
            lifecycle: Cancel { cancel, buffer },
            deadline,
            inflight_limit: layouts.inflight,
            retention_headroom: layouts.retention_headroom,
            requests: requests::Storage {
                queue,
                frames,
                controls,
            },
            responses: replies,
            diagnostics: reports,
        };
        Ok((port, protocol, ingress))
    }
}
