//! One TCP attempt whose connection remains owned by the returned client.

use dope::{
    core::client::{Bound, Context, Provider},
    core::driver::{
        self,
        route::{self, KeyTag},
        schedule::ready::wake::Address,
        settings::{self, claim, errors},
    },
    manifold::network::wire::{self, Identity},
    manifold::{
        app::{creation, env},
        client::{
            app::{self, failure},
            attempt::{self, ConnectFault, queue, queue::mailbox},
            close,
            conn::engine,
            session::codec::staging,
            side,
        },
        network::client::topology::plan::{Grant, Layout},
        service::bindings::failures,
        timing::Balanced,
    },
    net::{Transport, tcp::Tcp},
};
use dope_fiber::task::Fiber;
use o3::{base::cell::region, depot::capacity};

use crate::protocol::parser::frame;
use crate::{
    client::plan,
    client::{self, ops::scripts::Initial, settings::Config},
    port::{self, app::Root},
    protocol::parser::storage::Storage,
};

type Mailbox<'d, const ID: u8, T> =
    mailbox::Domain<'d, T, (), Result<(), ConnectFault>, KeyTag<ID>>;
type Completion<'a, 'r, 'd, const ID: u8, T> =
    attempt::Completion<'a, 'd, KeyTag<ID>, &'r Mailbox<'d, ID, T>>;
type Machine<'r, 'd, const ID: u8, App, T> = engine::Machine<
    'r,
    'd,
    engine::Bundle<KeyTag<ID>, App, &'r Mailbox<'d, ID, T>, env::Bundle<T, Identity, Balanced>>,
>;

pub struct Plan<const ID: u8 = 0, Init = frame::Plan> {
    pub config: Config,
    pub init: Init,
    pub layout: Layout<KeyTag<ID>, 1>,
}

#[derive(Debug)]
pub enum CreateError {
    Port(plan::Error),
    Native(creation::Error),
}

#[derive(Debug)]
pub enum Error<'d, const ID: u8 = 0, R = crate::Error<'d, ID>> {
    Reserve(mailbox::Error<'d, KeyTag<ID>>),
    Attempt {
        key: attempt::Id<'d, KeyTag<ID>>,
        cause: ConnectFault,
    },
    Ready(R),
}

impl<'d, const ID: u8> Error<'d, ID> {
    pub fn diagnostic(&self) -> Error<'d, ID, crate::Diagnostic<'_, 'd, ID>> {
        match self {
            Self::Reserve(error) => Error::Reserve(*error),
            Self::Attempt { key, cause } => Error::Attempt {
                key: *key,
                cause: *cause,
            },
            Self::Ready(error) => Error::Ready(error.diagnostic()),
        }
    }
}

pub struct Endpoint<'s, 'd, const ID: u8, T: Transport = Tcp> {
    pub(super) port: crate::Port<'s, 'd, ID>,
    pending: Mailbox<'d, ID, T>,
}

pub struct Contact<'app, 's, 'd: 'app, B: ?Sized, const ID: u8, T: Transport = Tcp> {
    root: &'app Endpoint<'s, 'd, ID, T>,
    bound: Bound<'app, 'd, B>,
}

pub struct Connected<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0, T: Transport = Tcp> {
    contact: Contact<'app, 's, 'd, B, ID, T>,
    _attempt: queue::Lease<'app, 'd, T, KeyTag<ID>>,
}

impl<const ID: u8, I: Initial + Unpin, const EXPECTED: i64, const COUNT: usize>
    Plan<ID, frame::Plan<I, EXPECTED, COUNT>>
{
    pub fn new(
        config: Config,
        init: frame::Plan<I, EXPECTED, COUNT>,
    ) -> Result<Self, errors::Claim> {
        Ok(Self {
            layout: Layout::new(config.connections())?,
            config,
            init,
        })
    }
}

impl<const ID: u8, Init> settings::Resource for Plan<ID, Init> {
    type Domains = <Layout<KeyTag<ID>, 1> as settings::Resource>::Domains;

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        self.layout.include_in(needs)
    }
}

impl<'s, 'd, const ID: u8, T: Transport> Endpoint<'s, 'd, ID, T> {
    pub fn try_new(
        config: &Config,
        parser: &'s mut Storage<'d>,
        driver: &mut driver::Local<'d>,
        seed: region::Seed<'d, <KeyTag<ID> as route::Identity>::Path>,
    ) -> Result<(Self, Grant<'d, KeyTag<ID>>), CreateError> {
        let (grant, replies) = Grant::new(seed);
        let port =
            crate::Port::try_new(config, parser, driver, replies).map_err(CreateError::Port)?;
        let pending = Mailbox::try_new(capacity::Count::new(1)).map_err(CreateError::Native)?;
        Ok((Self { port, pending }, grant))
    }

    pub fn try_bind<'r, I: Initial + Unpin + 'r, const EXPECTED: i64, const COUNT: usize>(
        &'r self,
        config: &Config,
        init: frame::Plan<I, EXPECTED, COUNT>,
        layout: Layout<KeyTag<ID>, 1>,
        driver: &mut driver::Local<'d>,
        grant: Grant<'d, KeyTag<ID>>,
        domains: &'d mut <Plan<ID> as settings::Resource>::Domains,
    ) -> Result<Machine<'r, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'r Self>, T>, creation::Error>
    {
        let memory = config.memory_bound();
        let count = layout.connections();
        let ingress = staging::Storage::try_new::<KeyTag<ID>, _, _, _>(
            &self.port.codec,
            memory.ingress.plan(),
            count,
            grant.origin,
            grant.stage,
            domains,
        )?;
        engine::Machine::prepare(
            Identity,
            (ingress, failures::Root, init.bind(self)),
            &self.pending,
            side::Disabled,
            (side::Capacities::standard(count), memory.egress, None),
            grant.route,
            driver,
        )
    }
}

impl<'s, 'd, const ID: u8, T: Transport> Root<'d, ID> for Endpoint<'s, 'd, ID, T> {
    type Port = crate::Port<'s, 'd, ID>;
    type Failure = failure::Observed;
    type Receipt<'r>
        = &'r Mailbox<'d, ID, T>
    where
        Self: 'r;

    fn port(&self) -> &crate::Port<'s, 'd, ID> {
        &self.port
    }

    fn retired(&self, reason: close::Reason) {
        self.port.activity.record_stop(port::Stop::Closed(reason));
    }

    fn complete<'r>(
        &'r self,
        key: &Completion<'_, 'r, 'd, ID, T>,
        outcome: Result<(), ConnectFault>,
    ) -> Option<Address<'d>> {
        key.try_settle(outcome).ok()?.1
    }
}

impl<'r, 's, 'd: 'r, I: Unpin, T: Transport, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    Provider<'d> for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID, T>>
{
    type Client<'app>
        = Contact<'app, 's, 'd, Self, ID, T>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
    where
        Self: 'app,
        'd: 'app,
    {
        let (source, bound) = context.into_parts();
        Contact {
            root: source.get_ref().root,
            bound,
        }
    }
}

impl<'app, 's, 'd, B: ?Sized + 'app, const ID: u8, T: Transport> Contact<'app, 's, 'd, B, ID, T> {
    pub fn connect(
        self,
        target: attempt::StreamTarget<T>,
    ) -> impl Fiber<'d, Output = Result<Connected<'app, 's, 'd, B, ID, T>, Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            let vacant = self.root.pending.try_reserve().map_err(Error::Reserve)?;
            let (result, attempt) = vacant.start((), target, None).await;
            let attempt = match result {
                Ok(()) => attempt,
                Err(cause) => return Err(Error::Attempt { key: attempt.id(), cause }),
            };
            let connected = Connected { contact: self, _attempt: attempt };
            connected.redis().wait_active().await.map_err(Error::Ready)?;
            Ok(connected)
        })
    }
}

impl<'s, 'd, B: ?Sized, const ID: u8, T: Transport> Connected<'_, 's, 'd, B, ID, T> {
    pub fn redis(&self) -> client::Redis<'_, 's, 'd, B, ID> {
        client::Redis {
            port: self.contact.bound.borrow().bind(&self.contact.root.port),
        }
    }
}

impl<
    'w,
    'r: 'w,
    's: 'r,
    'd: 's,
    I: Initial + Unpin + 'r,
    W,
    T: Transport,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Failed<'w, 'd, W, KeyTag<ID>, &'r Mailbox<'d, ID, T>>
    for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID, T>>
where
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        key: Completion<'_, 'r, 'd, ID, T>,
        cause: ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.root.settle(&key, Err(cause));
    }
}
