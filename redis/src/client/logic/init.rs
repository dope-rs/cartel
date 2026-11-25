use cartel_core::frame::Buffer;
use dope::{
    core::driver::route,
    manifold::client::{
        close, conn,
        session::{self, turns},
    },
    net::link::egress,
};
use parser::frame;

use crate::{
    client::{
        self,
        ops::scripts::{Invocation, Prepared},
        settings::init::{Auth, Command, Plan, Step},
    },
    init,
    port::schedule::Ready,
    protocol::{self, parser},
    request::encode::{self, write::script},
    value,
    value::source::Reader as _,
};

type Turn<'a, 'd, const ID: u8> =
    turns::Parts<'a, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>;

fn fail<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    cause: client::Failure<'d>,
    turn: &mut Turn<'_, 'd, ID>,
) {
    let policy = cause.start_policy();
    turn.close
        .request(close::Directive::with_policy(cause.close_reason(), policy));
    port.fail(turn.conn_id, cause, turn.driver.region_token());
}

fn ready<'s, 'd, const ID: u8>(
    port: &crate::Port<'s, 'd, ID>,
    turn: &mut Turn<'_, 'd, ID>,
) {
    if matches!(
        port
            .mark_ready(turn.conn_id, turn.driver.region_token()),
        Ready::Rejected
    ) {
        fail(port, client::Failure::UnexpectedResponse, turn);
        return;
    }
    turn.state.mark_ready();
}

pub(super) fn response<
    's,
    'd,
    const ID: u8,
    const EXPECTED: i64,
    const COUNT: usize,
>(
    port: &crate::Port<'s, 'd, ID>,
    step: Step,
    reply: frame::Stored<'s, 'd>,
    ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
) {
    let mut turn = ctx.parts();
    let kind = match reply.reader().next_event() {
        Some(value::Event::Integer(actual)) if COUNT != 0 && step == Step::Eval => {
            if actual != EXPECTED {
                fail(
                    port,
                    client::Failure::InitReply(init::Mismatch {
                        expected: EXPECTED,
                        actual,
                    }),
                    &mut turn,
                );
                return;
            }
            None
        }
        Some(value::Event::Ok) if COUNT == 0 || step != Step::Eval => None,
        Some(value::Event::Error(_)) => Some(init::Kind::Rejected),
        Some(_) | None => Some(init::Kind::Unexpected),
    };
    if let Some(kind) = kind {
        let frame = reply.with(|frame, _nodes| frame.into_inner());
        let cause = init::Failure {
            step,
            kind,
            frame: Ok(frame),
        };
        fail(port, client::Failure::Handshake(cause), &mut turn);
        return;
    }
    turn.state.advance_init(step);
}

impl<I: Invocation + Unpin, const EXPECTED: i64, const COUNT: usize> Plan<I, EXPECTED, COUNT> {
    fn begin<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        command: Option<Command<'_>>,
        turn: &mut Turn<'_, 'd, ID>,
    ) {
        let frame = if let Some(command) = command {
            turn.state.begin_init(match &command {
                Command::Authenticate(_) => Step::Authenticate,
                Command::Select(_) => Step::Select,
                Command::Name(_) => Step::SetClientName,
            });
            let out = match port.requests.frame() {
                Ok(frame) => encode::Encoder::new(frame),
                Err(cause) => return fail(port, client::Failure::Request(cause), turn),
            };
            let frame = match command {
                Command::Authenticate(Auth::Password(pass)) => out.auth(pass),
                Command::Authenticate(Auth::User { username, password }) => {
                    out.auth_user(username, password)
                }
                Command::Select(database) => out.select(database),
                Command::Name(name) => out.set_name(name),
            };
            match frame {
                Ok(frame) => frame,
                Err(cause) => {
                    port.activity.wake_send();
                    return fail(port, client::Failure::Request(cause), turn);
                }
            }
        } else if let Some(call) = self.invocation() {
            turn.state.begin_init(Step::Eval);
            let Prepared { source, keys, args, length } = match call.prepare() {
                Ok(call) => call,
                Err(cause) => return fail(port, client::Failure::Request(cause), turn),
            };
            let out = match port.requests.sized(length) {
                Ok(out) => encode::Writer::new(out),
                Err(cause) => return fail(port, client::Failure::Request(cause), turn),
            };
            match script::eval(out, source, keys, args) {
                Ok(frame) => frame,
                Err(cause) => {
                    port.activity.wake_send();
                    return fail(port, client::Failure::Request(cause), turn);
                }
            }
        } else {
            return ready(port, turn);
        };
        if let Err(rejected) = turn
            .sink
            .try_insert(turn.driver.region_token(), frame.into())
        {
            let cause = egress::Rejection::Capacity {
                charge: rejected.load.charge(),
                cause: rejected.cause,
            };
            drop(rejected.load);
            fail(port, client::Failure::RequestEgress(cause), turn);
        }
    }

    pub(super) fn advance<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        step: Step,
        input: session::Input,
        ctx: &mut turns::Context<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) {
        if !matches!(ctx.close_status(), conn::CloseStatus::Open) {
            return;
        }
        let mut turn = ctx.parts();
        match input {
            session::Input::Empty if COUNT != 0 && step == Step::Eval => ready(port, &mut turn),
            session::Input::Empty => self.begin(port, self.next(step), &mut turn),
            session::Input::Partial => {
                fail(port, client::Failure::UnexpectedResponse, &mut turn);
            }
            session::Input::Yield | session::Input::Blocked => {}
        }
    }

    pub(super) fn start<'s, 'd, const ID: u8>(
        &self,
        port: &crate::Port<'s, 'd, ID>,
        ctx: turns::Startup<'_, 'd, protocol::ConnState, Buffer, route::KeyTag<ID>>,
    ) {
        ctx.state.reset();
        let mut turn = turns::Parts {
            conn_id: ctx.connection(),
            state: ctx.state,
            sink: ctx.sink,
            driver: ctx.driver,
            close: ctx.close,
        };
        self.begin(port, self.first(), &mut turn);
    }
}
