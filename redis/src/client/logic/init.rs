use crate::{
    client::{
        self,
        ops::scripts::{Invocation, Prepared},
        settings::init::{Auth, Command, Plan, Step},
    },
    port::schedule::Ready,
    protocol,
    request::encode::{self, write::script},
};
use cartel_core::frame::Buffer;
use dope::{
    core::driver::{self, route},
    manifold::client::{
        close::{self, Request as _},
        conn, session,
    },
    manifold::network::connection::egress::Queue,
    net::link::egress,
};

pub(crate) fn fail<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    cause: client::Failure<'d>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
) {
    let policy = cause.start_policy();
    close.request(close::Directive::with_policy(cause.close_reason(), policy));
    port.fail(id, cause, driver.region_token());
}

fn ready<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &mut protocol::ConnState,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
) {
    if matches!(port.mark_ready(id, driver.region_token()), Ready::Rejected) {
        fail(port, client::Failure::UnexpectedResponse, id, close, driver);
        return;
    }
    state.mark_ready();
}

impl<I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize, P>
    Plan<I, EXPECTED, COUNT, P>
{
    fn begin<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        command: Option<Command<'_>>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut protocol::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Buffer>,
        driver: &mut driver::Local<'d>,
    ) {
        let frame = if let Some(command) = command {
            state.begin_init(match &command {
                Command::Authenticate(_) => Step::Authenticate,
                Command::Select(_) => Step::Select,
                Command::Name(_) => Step::SetClientName,
            });
            let out = match port.requests.frame() {
                Ok(frame) => encode::Encoder::new(frame),
                Err(cause) => {
                    return fail(port, client::Failure::Request(cause), id, close, driver);
                }
            };
            let frame = match command {
                Command::Authenticate(Auth::Password(pass)) => out.auth(pass),
                Command::Authenticate(Auth::User { username, password }) => {
                    out.auth_user(username.as_ref(), password)
                }
                Command::Select(database) => out.select(database),
                Command::Name(name) => out.set_name(name),
            };
            match frame {
                Ok(frame) => frame,
                Err(cause) => {
                    port.activity.wake_send();
                    return fail(port, client::Failure::Request(cause), id, close, driver);
                }
            }
        } else if let Some(call) = self.invocation() {
            state.begin_init(Step::Eval);
            let Prepared {
                source,
                keys,
                args,
                length,
            } = match call.prepare() {
                Ok(call) => call,
                Err(cause) => {
                    return fail(port, client::Failure::Request(cause), id, close, driver);
                }
            };
            let out = match port.requests.sized(length) {
                Ok(out) => encode::Writer::new(out),
                Err(cause) => {
                    return fail(port, client::Failure::Request(cause), id, close, driver);
                }
            };
            match script::eval(out, source, keys, args) {
                Ok(frame) => frame,
                Err(cause) => {
                    port.activity.wake_send();
                    return fail(port, client::Failure::Request(cause), id, close, driver);
                }
            }
        } else {
            return ready(port, id, state, close, driver);
        };
        if let Err(rejected) = queue.try_insert(driver.region_token(), frame.into()) {
            let cause = egress::Rejection::Capacity {
                charge: rejected.load.charge(),
                cause: rejected.cause,
            };
            drop(rejected.load);
            fail(
                port,
                client::Failure::RequestEgress(cause),
                id,
                close,
                driver,
            );
        }
    }

    pub(super) fn advance<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        step: Step,
        input: session::Input,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut protocol::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Buffer>,
        driver: &mut driver::Local<'d>,
    ) {
        if !matches!(close.status(), conn::CloseStatus::Open) {
            return;
        }
        match input {
            session::Input::Empty if COUNT != 0 && step == Step::Eval => {
                ready(port, id, state, close, driver)
            }
            session::Input::Empty => {
                self.begin(port, self.next(step), id, state, close, queue, driver)
            }
            session::Input::Partial => {
                fail(port, client::Failure::UnexpectedResponse, id, close, driver);
            }
            session::Input::Yield | session::Input::Blocked => {}
        }
    }

    pub(super) fn start<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        id: conn::Id<'d, route::KeyTag<ID>>,
        state: &mut protocol::ConnState,
        close: &conn::Closing,
        queue: Queue<'_, 'd, Buffer>,
        driver: &mut driver::Local<'d>,
    ) {
        state.reset();
        self.begin(port, self.first(), id, state, close, queue, driver);
    }
}
