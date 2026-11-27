//! One TCP attempt whose connection remains owned by the returned client.

use std::{ops::ControlFlow, pin::Pin};

use dope::{
    core::driver::{
        self,
        route::KeyTag,
        settings as driver_settings,
        settings::{claim, errors},
    },
    core::{client as runtime, topology::lending},
    manifold::network::wire::{Identity, domain},
    manifold::{
        self,
        app::{creation, env},
        client::{
            attempt::{self, ConnectFault, queue, queue::mailbox},
            close,
            conn::engine,
            session,
        },
        network::client::topology::plan::Layout,
        service::bindings,
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use dope_fiber::abi::{self, machine};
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

type Mailbox<'d, const ID: u8> = mailbox::Domain<'d, Tcp, (), Result<(), ConnectFault>, KeyTag<ID>>;
type Session<'r, 's, 'd, const ID: u8, Init> = bindings::Bound<
    'r,
    'd,
    Endpoint<'s, 'd, ID>,
    Init,
    KeyTag<ID>,
    { client::CONNECTOR_CONNECTION_LIMIT },
>;
type Machine<'r, 'd, const ID: u8, N> = engine::Machine<
    'd,
    'd,
    KeyTag<ID>,
    session::app::State<'d, 'd, KeyTag<ID>, N, Identity>,
    queue::Control<'r, 'd, Tcp, KeyTag<ID>>,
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
    port: crate::Port<'s, 'd, ID>,
    pending: Mailbox<'d, ID>,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[repr(transparent)]
pub struct Connector<'r, 'd, const ID: u8, N: session::Parser<'d, KeyTag<ID>>> {
    #[pin]
    #[app]
    engine: Machine<'r, 'd, ID, N>,
}

impl<'r, 'd, const ID: u8, N> lending::Root<'d> for Connector<'r, 'd, ID, N>
where
    N: session::Parser<'d, KeyTag<ID>> + lending::Root<'d> + Unpin,
{
    type Provider = N::Provider;

    fn provider(self: Pin<&Self>) -> Pin<&Self::Provider> {
        lending::Root::provider(Pin::new(self.project_ref().engine.application().session()))
    }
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
        config: Config,
        parser: &'s Storage<'d>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, CreateError> {
        let port = crate::Port::try_new(config, parser, driver).map_err(CreateError::Port)?;
        let pending = Mailbox::try_new(capacity::Count::new(1), &mut driver.storage())
            .map_err(CreateError::Native)?;
        Ok(Self { port, pending })
    }

    pub fn try_bind<'r, I: Invocation + Unpin + 'd, const EXPECTED: i64, const COUNT: usize>(
        &'r self,
        config: &Config,
        init: init::Plan<I, EXPECTED, COUNT>,
        layout: Layout<KeyTag<ID>, 1>,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Connector<'r, 'd, ID, Session<'r, 's, 'd, ID, init::Plan<I, EXPECTED, COUNT>>>,
        creation::Error,
    > {
        let memory = config.memory_bound().ingress;
        let input = session::ingress::Plan::local(
            session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let session = bindings::Bound::bind(self, init);
        let app = session::app::State::try_new(
            session::Setup::new(session, input),
            layout.connections(),
            driver,
        )?;
        let engine = engine::Machine::try_new(
            app,
            self.pending.source(),
            layout.connections(),
            config.egress(),
            domain::Local::new(Identity),
            driver,
        )?;
        Ok(Connector { engine })
    }
}

impl<'s, 'd, const ID: u8> client::Root<'d, ID> for Endpoint<'s, 'd, ID> {
    type Port = crate::Port<'s, 'd, ID>;
    type Failure = manifold::client::app::failure::Observed;

    fn port(&self) -> &crate::Port<'s, 'd, ID> {
        &self.port
    }

    fn complete(
        &self,
        key: &attempt::Completion<'_, 'd, KeyTag<ID>>,
        result: Result<(), ConnectFault>,
    ) {
        if let Ok(((), Some(waiter))) = self.pending.try_settle(key, result) {
            waiter.wake();
        }
    }

    fn retired(&self, reason: close::Reason) {
        self.port.activity.record_stop(port::Stop::Closed(reason));
    }
}

impl<'r, 's, 'd: 'r, const ID: u8> runtime::Provider<'d> for &'r Endpoint<'s, 'd, ID>
where
    Self: 'r,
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
            root: *source.get_ref(),
            bound,
        }
    }
}

impl<'app, 's, 'd: 'app, B: ?Sized + 'app, const ID: u8> Contact<'app, 's, 'd, B, ID> {
    pub fn connect(
        self,
        target: attempt::StreamTarget<Tcp>,
    ) -> impl abi::Fiber<'d, Output = Result<Connected<'app, 's, 'd, B, ID>, Error<'d, ID>>> {
        dope_fiber::fiber!('d => async move {
            let vacant = self.root.pending.try_reserve().map_err(Error::Reserve)?;
            let mut pending = machine::Machine::new(vacant.start((), target));
            let attempt = abi::poll_fn(move |cx| pending.step(|pending| {
                match pending.poll(cx.as_ref().completion()) {
                    mailbox::Poll::Pending(pending) => ControlFlow::Continue(pending),
                    mailbox::Poll::Ready(result, attempt) => {
                        let result = match result {
                            Ok(()) => Ok(attempt),
                            Err(cause) => Err(Error::Attempt { key: attempt.id(), cause }),
                        };
                        ControlFlow::Break(result)
                    }
                }
            })).await?;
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
