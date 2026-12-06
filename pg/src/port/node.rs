use crate::{
    port::{
        Build, CONNECTOR_CONNECTION_LIMIT, Cancel, Endpoints, Instance, Port, Prepared,
        config::setup::Plan,
        replies::{self, groups},
        requests::{self, cancel::Storage},
        sessions::Shared,
    },
    protocol,
};
use cartel_core::{deadline, queue, reply};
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
        client::{session::ingress, side::registry},
        network::{client::topology::plan, wire::Identity},
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};
use o3::buffer::pool;

pub struct Node<
    I: Instance,
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
> {
    pub(super) settings: Plan<I, ID>,
    pub(super) set: Endpoints<<E::Transport as net::Transport>::Addr>,
    pub(super) plan: plan::Plan<KeyTag<ID>, { CONNECTOR_CONNECTION_LIMIT }, plan::Side>,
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
            settings: Plan { database, config },
            set,
            plan,
        } = self;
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
        let cancel = registry::Table::try_new(cap).map_err(Build::Cancel)?;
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
