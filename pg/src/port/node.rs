use crate::{
    port::{
        Build, Endpoints, Instance, Link, Port, Prepared,
        config::setup::{Installation, Plan},
        replies::groups,
        requests,
        sessions::Shared,
    },
    protocol::frame::Codec,
};
use cartel_core::{deadline, queue, reply::store::Storage};
use dope::{
    core::{
        client::provider,
        driver::{
            self,
            route::{self, KeyTag},
            settings::{self, claim, errors},
        },
    },
    manifold::{
        app::{creation, env},
        network::{client::topology::plan, wire::Identity},
        timing::Throughput,
    },
    net::{self, tcp::Tcp},
};
use o3::{
    alloc::Global,
    base::cell::region,
    buffer::pool::{self, pattern},
    depot::queue::{links, pool::fair::Lanes},
};

type Opened<'d, I, const ID: u8, E> = (
    Port<'d, I, ID>,
    Prepared<'d, ID, E, <I as Instance>::Installation>,
);

pub struct Node<
    I: Instance,
    const ID: u8 = 0,
    E: env::Spec = env::Bundle<Tcp, Identity, Throughput>,
> {
    pub(super) settings: Plan<I, ID>,
    pub(super) set: Endpoints<<E::Transport as net::Transport>::Addr>,
    pub(super) plan: Link<ID, I::Installation>,
}

impl<I: Instance, const ID: u8, E: env::Spec> settings::Resource for Node<I, ID, E> {
    type Domains = <Link<ID, I::Installation> as settings::Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.plan.include_in(needs)
    }
}

impl<I, const ID: u8, E> provider::Setup for Node<I, ID, E>
where
    I: Instance<Installation = plan::Side>,
    E: env::Spec<Wire = Identity>,
    <E::Transport as net::Transport>::Addr: Eq,
{
    type Key = KeyTag<ID>;
    type Error = Build;
    type NativeError = creation::Error;
    type Profile = E::Driver;
    type Pending<'d>
        = Prepared<'d, ID, E>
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
        seed: region::Seed<'d, <Self::Key as route::Identity>::Path>,
    ) -> Result<Opened<'d, I, ID, E>, Self::Error>
    where
        Self: 'd,
    {
        self.open(driver, seed)
    }
}

impl<I: Instance, const ID: u8, E: env::Spec> Node<I, ID, E> {
    pub fn open<'d>(
        self,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, <KeyTag<ID> as route::Identity>::Path>,
    ) -> Result<Opened<'d, I, ID, E>, Build> {
        let Self {
            settings: Plan { database, config },
            set,
            plan,
        } = self;
        let layouts = &config.layouts;
        let frames = pattern::Slot::try_new(layouts.requests.frames).map_err(|error| {
            let (minimum, actual) = error.into_parts();
            Build::RequestFrame {
                minimum: minimum.get(),
                actual,
            }
        })?;
        let (io, state) = driver.regions();
        let runtime = driver.driver_ref();
        let (grant, replies) = plan::Grant::new(seed);
        let (scope, _) = links::raw::Scope::new(layouts.response_arena.lane_count(), replies);
        let shared = Shared::try_new(database, &config, runtime, io.proof(), &scope)
            .map_err(Build::Runtime)?;
        let frames = frames.try_pool().map_err(Build::Requests)?;
        let controls = pool::Pool::try_from(layouts.requests.controls).map_err(Build::Requests)?;
        let control = I::Installation::reserve(layouts.ready.capacity)?;
        let lanes = Lanes::try_new(layouts.requests.queue, io).map_err(Build::Queue)?;
        let deadline = deadline::Source::new(runtime.timer(), config.operation_window);
        let protocol = Codec::new(&config);
        let storage = Storage::try_new(layouts.response_arena).map_err(Build::Replies)?;
        let reports = layouts
            .groups
            .map(|layout| groups::Access::try_new(layout, state.proof()))
            .transpose()?;
        let replies = storage.bind(state, scope).map_err(Build::Replies)?;
        let queue = replies.requests(lanes).map_err(|actual| {
            Build::QueueMismatch(queue::Mismatch {
                expected: replies.capacity(),
                actual,
            })
        })?;
        let port = Port {
            shared,
            lifecycle: control,
            deadline,
            watches: Global
                .try_default(layouts.inflight.get())
                .map_err(Build::Replies)?,
            retention_headroom: layouts.retention_headroom,
            requests: requests::Outbound {
                queue,
                frames: requests::Storage(frames),
                controls,
            },
            responses: replies,
            diagnostics: reports,
        };
        Ok((
            port,
            Prepared {
                grant,
                protocol,
                ingress: config.memory_bound().ingress.plan(),
                plan,
                set,
            },
        ))
    }
}
