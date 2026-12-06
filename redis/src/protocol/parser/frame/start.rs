use crate::{
    client::{
        self,
        ops::scripts::{Invocation, Prepared},
    },
    port::Ready,
    protocol::{self, parser::frame::Step},
    request::encode,
};
use cartel_core::frame::Buffer;
use dope::{
    core::driver::{self, route},
    manifold::{
        client::{
            close::{self, Request as _},
            conn,
        },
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
    Select(u32),
    Name(&'a [u8]),
}

pub(in crate::protocol::parser) fn fail<'s, 'd, const ID: u8>(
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

pub(super) fn begin<'s, 'd, I: Invocation, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    command: Option<Either<Command<'_>, &I>>,
    id: conn::Id<'d, route::KeyTag<ID>>,
    state: &mut protocol::ConnState,
    close: &conn::Closing,
    queue: Queue<'_, 'd, Buffer>,
    driver: &mut driver::Local<'d>,
) {
    let frame = match command {
        Some(Either::Left(command)) => {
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
            match command {
                Command::Authenticate(Auth::Password(pass)) => out.auth(pass),
                Command::Authenticate(Auth::User { username, password }) => {
                    out.auth_user(username.as_ref(), password)
                }
                Command::Select(database) => out.select(database),
                Command::Name(name) => out.set_name(name),
            }
        }
        Some(Either::Right(call)) => {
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
            out.eval(source, keys, args)
        }
        None => return ready(port, id, state, close, driver),
    };
    let frame = match frame {
        Ok(frame) => frame,
        Err(cause) => {
            port.activity.wake_send();
            return fail(port, client::Failure::Request(cause), id, close, driver);
        }
    };
    if let Err(rejected) = queue.try_insert(driver.region_token(), frame.into()) {
        let cause = Rejection::Capacity {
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
