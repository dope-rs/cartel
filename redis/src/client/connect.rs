//! One TCP attempt whose connection remains owned by the returned client.

use dope::core::executor::task::Fiber;
use dope::manifold::network::conn::egress::metadata::Queue;
use dope::{
    core::client::{Bound, Context, Provider},
    core::driver::{
        self,
        route::KeyTag,
        settings::{self, claim, errors},
    },
    manifold::network::wire::{self, Identity},
    manifold::{
        app::{creation, env},
        client::{
            app::{self, failure},
            attempt::{self, ConnectFault, queue, queue::mailbox},
            close,
            conn::{self, engine, open::Exhaustion},
            session::{codec::staging, ingress},
            side,
        },
        network::client::topology::plan::Layout,
        service::bindings::failures,
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use o3::depot::capacity;

use crate::protocol::parser::frame;
use crate::{
    client::plan,
    client::{self, ops::scripts::Invocation, settings::Config},
    port::{self, app::Root},
    protocol::parser::storage::Storage,
};

type Mailbox<'d, const ID: u8> = mailbox::Domain<'d, Tcp, (), Result<(), ConnectFault>, KeyTag<ID>>;
type Machine<'r, 'd, const ID: u8, App> = engine::Machine<
    'r,
    'd,
    KeyTag<ID>,
    App,
    &'r Mailbox<'d, ID>,
    env::Bundle<Tcp, Identity, Balanced>,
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
    bound: Bound<'app, 'd, B>,
}

pub struct Connected<'app, 's, 'd: 'app, B: ?Sized, const ID: u8 = 0> {
    contact: Contact<'app, 's, 'd, B, ID>,
    _attempt: queue::Lease<'app, 'd, Tcp, KeyTag<ID>>,
}

impl<const ID: u8, I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize>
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
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        settings::Resource::include_in(&self.layout, needs)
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
        init: frame::Plan<I, EXPECTED, COUNT>,
        layout: Layout<KeyTag<ID>, 1>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Machine<'r, 'd, ID, frame::Plan<I, EXPECTED, COUNT, &'r Self>>, creation::Error>
    {
        let memory = config.memory_bound().ingress;
        let input =
            ingress::Plan::local(ingress::Bytes::from_limit(memory.retained), memory.owners);
        let app = init.bind(self);
        let ingress =
            staging::Storage::try_new(&self.port.codec, input, layout.connections(), driver)?;
        engine::Machine::prepare(
            Identity,
            (ingress, failures::Root, app),
            &self.pending,
            side::Disabled,
            (
                side::Capacities::standard(layout.connections()),
                config.egress(),
                None,
            ),
            driver,
        )
    }
}

impl<'s, 'd, const ID: u8> Root<'d, ID> for Endpoint<'s, 'd, ID> {
    type Port = crate::Port<'s, 'd, ID>;
    type Failure = failure::Observed;

    fn port(&self) -> &crate::Port<'s, 'd, ID> {
        &self.port
    }

    fn retired(&self, reason: close::Reason) {
        self.port.activity.record_stop(port::Stop::Closed(reason));
    }
}

impl<'r, 's, 'd: 'r, I: Unpin, const ID: u8, const EXPECTED: i64, const COUNT: usize> Provider<'d>
    for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
{
    type Client<'app>
        = Contact<'app, 's, 'd, Self, ID>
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

impl<
    'w,
    'r: 'w,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Connected<'w, 'd, W, KeyTag<ID>, &'r Mailbox<'d, ID>>
    for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn register(
        &self,
        entry: &conn::Activation<'_, 'd, KeyTag<ID>, &'r Mailbox<'d, ID>>,
    ) -> app::Admission {
        let port = self.root.port();
        match port.activate(entry) {
            Ok(()) => app::Admission::Attached,
            Err(reason) => {
                port.activity
                    .record_stop(port::Stop::Closed(reason.reason()));
                if let Ok(((), Some(waiter))) = entry.completion().try_settle(Ok(())) {
                    waiter.wake();
                }
                app::Admission::Rejected(reason)
            }
        }
    }

    fn connect(
        &mut self,
        entry: conn::Activation<'_, 'd, KeyTag<ID>, &'r Mailbox<'d, ID>>,
        state: &mut Self::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Self::Send>,
        driver: &mut driver::Local<'d>,
    ) {
        let (key, _, lifetime, _) = entry.into_parts();
        self.start(
            self.root.port(),
            lifetime.connection(),
            state,
            close,
            queue,
            driver,
        );
        if let Ok(((), Some(waiter))) = key.try_settle(Ok(())) {
            waiter.wake();
        }
    }
}

impl<
    'w,
    'r: 'w,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Exhausted<'w, 'd, W, KeyTag<ID>, &'r Mailbox<'d, ID>>
    for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn exhaust(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<ID>, &'r Mailbox<'d, ID>>,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        let port = self.root.port();
        port.activity.record_stop(port::Stop::Exhausted {
            key: key.id(),
            cause,
        });
        if let Ok(((), Some(waiter))) = key.try_settle(Ok(())) {
            waiter.wake();
        }
    }
}

impl<
    'w,
    'r: 'w,
    's,
    'd: 'w,
    I: Invocation + Unpin + 'r,
    W,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
> app::Failed<'w, 'd, W, KeyTag<ID>, &'r Mailbox<'d, ID>>
    for frame::Plan<I, EXPECTED, COUNT, &'r Endpoint<'s, 'd, ID>>
where
    'd: 's,
    's: 'r,
    W: wire::Spec + 'd,
{
    fn failed(
        &mut self,
        key: attempt::Completion<'_, 'd, KeyTag<ID>, &'r Mailbox<'d, ID>>,
        cause: ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        if let Ok(((), Some(waiter))) = key.try_settle(Err(cause)) {
            waiter.wake();
        }
    }
}
