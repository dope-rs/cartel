use crate::port::Instance;
use crate::{api, port, reply::Error};
use api::{ops, traits, tx};
use dope::runtime::client;

pub struct Context<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance, const ID: u8 = 0> {
    pub(crate) port: &'port port::Port<'d, I, ID>,
    pub(crate) bound: client::Bound<'app, 'd, B>,
}

impl<B: ?Sized, I: Instance, const ID: u8> Copy for Context<'_, '_, '_, B, I, ID> {}

impl<B: ?Sized, I: Instance, const ID: u8> Clone for Context<'_, '_, '_, B, I, ID> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8>
    Context<'app, 'port, 'd, B, I, ID>
{
    pub(super) fn poll_frame<'target>(
        self,
        cx: std::pin::Pin<&dope_fiber::context::Context<'_, 'd>>,
        waiter: std::pin::Pin<&dope_fiber::wait::Waiter<'target, 'd>>,
    ) -> std::task::Poll<Result<o3::buffer::pool::Span, Error<'d, ID>>>
    where
        'app: 'target,
    {
        api::check_open(self)?;
        if let Some(frame) = self.port.requests.acquire() {
            waiter.unregister();
            return std::task::Poll::Ready(Ok(frame));
        }
        self.port
            .shared
            .frame_waiters
            .try_register(waiter, cx)
            .map_err(Error::Wait)?;
        std::task::Poll::Pending
    }

    pub(crate) fn reborrow<'short>(
        &'short self,
    ) -> Context<'short, 'port, 'd, B, I, ID>
    where
        'app: 'short,
    {
        Context {
            port: self.port,
            bound: self.bound.borrow(),
        }
    }
}

impl<'app, 'port: 'app, 'd: 'port, B: ?Sized, I: Instance<Queries: 'd> + 'd, const ID: u8>
    traits::Client<'d, ID> for ops::Query<Context<'app, 'port, 'd, B, I, ID>>
{
    fn transaction(self) -> impl traits::Begin<'d, Self, ID> {
        tx::Builder {
            client: self.client,
            isolation: tx::Isolation::Default,
            access_mode: tx::AccessMode::Default,
            deferral: tx::Deferral::Default,
            timeout: None,
        }
    }

    fn status(self) -> impl traits::Status<'d, ID> {
        ops::Status(self.client)
    }
}

