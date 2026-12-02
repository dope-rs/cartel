//! One TCP attempt whose connection remains owned by the returned client.

use dope::core::executor::task::Fiber;
use dope::{
    core::client as runtime,
    core::driver::{
        self,
        route::KeyTag,
        settings as driver_settings,
        settings::{claim, errors},
    },
    manifold::network::wire::Identity,
    manifold::{
        self,
        app::{creation, env},
        client::{
            attempt::{self, ConnectFault, queue, queue::mailbox},
            close,
            conn::engine,
            session::{self, codec},
            side,
        },
        network::client::topology::plan::Layout,
        service::bindings::failures,
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use o3::depot::capacity;

use crate::{
    client::{
        self,
        ops::scripts::Invocation,
        settings::{Config, init},
    },
    port,
    protocol::parser::storage::Storage,
};

pub(crate) type Mailbox<'d, const ID: u8> =
    mailbox::Domain<'d, Tcp, (), Result<(), ConnectFault>, KeyTag<ID>>;
pub type Connector<'r, 'd, const ID: u8, N> = engine::Machine<
    'r,
    'd,
    KeyTag<ID>,
    N,
    &'r Mailbox<'d, ID>,
    env::Bundle<Tcp, Identity, Balanced>,
>;

pub struct Plan<const ID: u8 = 0, Init = init::Plan> {
    pub config: Config,
    pub init: Init,
    pub layout: Layout<KeyTag<ID>, 1>,
}

#[derive(Debug)]
pub enum CreateError {
    Port(client::plan::Error),
    Native(creation::Error),
}

pub enum Error<'d, const ID: u8 = 0> {
    Reserve(mailbox::Error<'d, KeyTag<ID>>),
    Attempt {
        key: attempt::Id<'d, KeyTag<ID>>,
        cause: ConnectFault,
    },
    Ready(crate::Error<'d, ID>),
}

pub struct Endpoint<'s, 'd, const ID: u8> {
    pub(super) port: crate::Port<'s, 'd, ID>,
    pending: Mailbox<'d, ID>,
}

pub struct Contact<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> {
    root: &'app Endpoint<'s, 'd, ID>,
    bound: runtime::Bound<'app, 'd, B>,
}

pub struct Connected<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0> {
    contact: Contact<'app, 's, 'd, B, ID>,
    _attempt: queue::Lease<'app, 'd, Tcp, KeyTag<ID>>,
}

impl<const ID: u8, I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize>
    Plan<ID, init::Plan<I, EXPECTED, COUNT>>
{
    pub fn new(
        config: Config,
        init: init::Plan<I, EXPECTED, COUNT>,
    ) -> Result<Self, errors::Claim> {
        Ok(Self {
            layout: Layout::new(config.connections())?,
            config,
            init,
        })
    }
}

impl<const ID: u8, Init> driver_settings::Resource for Plan<ID, Init> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        driver_settings::Resource::include_in(&self.layout, needs)
    }
}

impl<'s, 'd, const ID: u8> Endpoint<'s, 'd, ID> {
    pub fn try_new(
        config: &Config,
        parser: &'s mut Storage<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, CreateError> {
        let port = crate::Port::try_new(config, parser, driver).map_err(CreateError::Port)?;
        let pending = Mailbox::try_new(capacity::Count::new(1), &mut driver.storage())
            .map_err(CreateError::Native)?;
        Ok(Self { port, pending })
    }

    pub fn try_bind<'r, I: Invocation + Unpin + 'r, const EXPECTED: i64, const COUNT: usize>(
        &'r self,
        config: &Config,
        init: init::Plan<I, EXPECTED, COUNT>,
        layout: Layout<KeyTag<ID>, 1>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Connector<'r, 'd, ID, init::Plan<I, EXPECTED, COUNT, &'r Self>>, creation::Error>
    {
        let memory = config.memory_bound().ingress;
        let input = session::ingress::Plan::local(
            session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let app = init.bind(self);
        let ingress = codec::staging::Storage::try_new(
            &self.port.codec,
            input,
            layout.connections(),
            driver,
        )?;
        engine::Machine::prepare(
            Identity,
            ingress,
            failures::Root,
            app,
            &self.pending,
            side::Disabled,
            side::Capacities::standard(layout.connections()),
            config.egress(),
            None,
            driver,
        )
    }
}

impl<'s, 'd, const ID: u8> client::Root<'d, ID> for Endpoint<'s, 'd, ID> {
    type Port = crate::Port<'s, 'd, ID>;
    type Failure = manifold::client::app::failure::Observed;

    fn port(&self) -> &crate::Port<'s, 'd, ID> {
        &self.port
    }

    fn retired(&self, reason: close::Reason) {
        self.port.activity.record_stop(port::Stop::Closed(reason));
    }
}

impl<'r, 's, 'd: 'r, I: Unpin, const ID: u8, const EXPECTED: i64, const COUNT: usize>
    runtime::Provider<'d> for init::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
{
    type Client<'app>
        = Contact<'app, 's, 'd, Self, ID>
    where
        Self: 'app,
        'd: 'app;

    fn provide<'app>(context: runtime::Context<'_, 'app, 'd, Self>) -> Self::Client<'app>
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

impl<'app, 's, 'd: 'app, B: ?Sized + 'app, const ID: u8> Contact<'app, 's, 'd, B, ID> {
    pub fn connect(
        self,
        target: attempt::StreamTarget<Tcp>,
    ) -> impl Fiber<'d, Output = Result<Connected<'app, 's, 'd, B, ID>, Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            let vacant = self.root.pending.try_reserve().map_err(Error::Reserve)?;
            let (result, attempt) = vacant.start((), target).await;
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

impl<'app, 's, 'd: 'app, B: ?Sized, const ID: u8> Connected<'app, 's, 'd, B, ID> {
    pub fn redis(&self) -> client::Redis<'_, 's, 'd, B, ID> {
        client::Redis {
            port: self.contact.bound.borrow().bind(&self.contact.root.port),
        }
    }
}
