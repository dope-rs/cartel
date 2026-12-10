use crate::{
    client::{
        self,
        ops::{batch, scripts::Initial},
    },
    protocol::{self, parser::frame::Step},
    request,
};
use cartel_core::frame::Buffer;
use dope::{
    core::driver::{self, route},
    manifold::{
        client::{close, conn},
        network::conn::egress::metadata::Queue,
    },
    net::link::egress::Rejection,
};
use o3::{
    alloc::{self, BoxSliceExt},
    base::Either,
    buffer::storage::Shared,
};
use zeroize::Zeroizing;

type Secret = Zeroizing<Box<[u8]>>;

pub(super) fn try_secret(value: &[u8]) -> Result<Secret, alloc::Error> {
    Ok(Zeroizing::new(Box::try_copy(value)?))
}

pub(super) enum Auth {
    Password(Secret),
    User { username: Shared, password: Secret },
}

pub(super) enum Command<'a> {
    Authenticate(&'a Auth),
    Hello(Option<&'a Auth>),
    Select(u32),
    Name(&'a [u8]),
}

fn request_failed<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    cause: request::Error,
    id: conn::Id<'d, route::KeyTag<ID>>,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
) {
    let reason = close::Reason::Local(close::LocalOrigin::ResourceFailure);
    let rule = match cause {
        request::Error::Entries { .. } => close::Directive::reconnect(reason),
        _ => close::Directive::permanent(reason),
    };
    port.fail_reply(client::Failure::Request(cause), id, rule, close, driver);
}

fn ready<'a, 's, 'd, const ID: u8>(
    port: &'a crate::Port<'s, 'd, ID>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &mut protocol::ConnState<'a, 's, 'd>,
    close: &conn::Closing,
    driver: &mut driver::Local<'d>,
) {
    let Some(lane) = port.mark_ready(id, driver.region_token()) else {
        let rule = close::Directive::permanent(close::Reason::Protocol);
        port.fail_reply(client::Failure::UnexpectedResponse, id, rule, close, driver);
        return;
    };
    state.mark_ready(lane);
}

pub(super) fn begin<'a, 's, 'd, I: Initial, const ID: u8>(
    port: &'a crate::Port<'s, 'd, ID>,
    command: Option<Either<Command<'_>, &I>>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &mut protocol::ConnState<'a, 's, 'd>,
    close: &conn::Closing,
    queue: Queue<'_, 'd, Buffer>,
    driver: &mut driver::Local<'d>,
) {
    let frame = match command {
        Some(Either::Left(command)) => {
            state.begin_init(match &command {
                Command::Authenticate(_) => Step::Authenticate,
                Command::Hello(_) => Step::Hello,
                Command::Select(_) => Step::Select,
                Command::Name(_) => Step::SetClientName,
            });
            let frame = match port.requests.frame() {
                Ok(frame) => frame,
                Err(cause) => return request_failed(port, cause, id, close, driver),
            };
            match command {
                Command::Authenticate(Auth::Password(pass)) => batch::auth(pass).frame(frame),
                Command::Authenticate(Auth::User { username, password }) => {
                    batch::auth_user(username.as_ref(), password).frame(frame)
                }
                Command::Hello(Some(Auth::Password(password))) => {
                    batch::hello_auth(b"default", password).frame(frame)
                }
                Command::Hello(Some(Auth::User { username, password })) => {
                    batch::hello_auth(username.as_ref(), password).frame(frame)
                }
                Command::Hello(None) => batch::hello(Some(3)).frame(frame),
                Command::Select(database) => batch::select_db(i64::from(database)).frame(frame),
                Command::Name(name) => batch::client_set_name(name).frame(frame),
            }
        }
        Some(Either::Right(call)) => {
            state.begin_init(Step::Eval);
            let call = match call.prepared() {
                Ok(call) => call,
                Err(cause) => return request_failed(port, cause, id, close, driver),
            };
            let out = match port.requests.acquire(call.length) {
                Ok(out) => out,
                Err(cause) => return request_failed(port, cause, id, close, driver),
            };
            call.write(out)
        }
        None => return ready(port, id, state, close, driver),
    };
    let frame = match frame {
        Ok(frame) => frame,
        Err(cause) => {
            port.activity.wake_send();
            return request_failed(port, cause, id, close, driver);
        }
    };
    if let Err(rejected) = queue.try_insert(driver.region_token(), frame) {
        let cause = Rejection::Capacity {
            charge: rejected.load.charge(),
            cause: rejected.cause,
        };
        drop(rejected.load);
        let rule = close::Directive::permanent(close::Reason::Capacity(close::Capacity::Transport));
        port.fail_reply(
            client::Failure::RequestEgress(cause),
            id,
            rule,
            close,
            driver,
        );
    }
}
