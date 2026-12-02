use std::{
    env, fmt,
    io::{self, Write as _},
    net::SocketAddr,
    process::ExitCode,
    str,
};

use cartel_redis::{
    client::{
        ReplyError, plan,
        settings::{self, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM, init},
    },
    value::Bytes,
};
use dope::manifold::service;

fn fail(message: fmt::Arguments<'_>) -> ExitCode {
    match writeln!(io::stderr().lock(), "{message}") {
        Ok(()) => ExitCode::FAILURE,
        Err(_) => ExitCode::from(2),
    }
}

fn main() -> ExitCode {
    let addr: SocketAddr = match env::var("REDIS_ADDR") {
        Ok(value) => match value.parse() {
            Ok(addr) => addr,
            Err(error) => return fail(format_args!("REDIS_ADDR {value:?}: {error}")),
        },
        Err(env::VarError::NotPresent) => SocketAddr::from(([127, 0, 0, 1], 6379)),
        Err(error) => return fail(format_args!("REDIS_ADDR: {error:?}")),
    };

    let config = match settings::Config::new(settings::Capacities {
        connections: 1,
        admission_waiters: 16,
        inflight: 256,
        request_frame_bytes: 64 * 1024,
        response_bytes: 64 * 1024 * 1024,
        response_values: 65_536,
        response_frame_bytes: 16 * 1024 * 1024,
        response_frame_values: 65_536,
    }) {
        Ok(config) => config,
        Err(error) => return fail(format_args!("Redis configuration: {error:?}")),
    };
    let snap = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let plan: cartel_redis::client::Node = match plan::Plan::<0>::new(config).assemble(
        snap,
        DEFAULT_BACKOFF,
        DEFAULT_BACKOFF_MAXIMUM,
        init::Plan::new(),
    ) {
        Ok(plan) => plan,
        Err(cause) => return fail(format_args!("Redis topology: {cause:?}")),
    };
    let outcome = dope_fiber::fiber!(plan => |app| {
            let redis = app.root_client();
            let probe = dope_fiber::fiber!('_ => async move {
                redis.wait_active().await.map_err(Error::Ready)?;
                let () = redis.command(&[b"PING"]).await.map_err(Error::Ping)?;
                let id: u64 = {
                    let mut conn = redis.connection().await.map_err(Error::Acquire)?;
                    conn.command(&[b"CLIENT", b"ID"]).await.map_err(Error::Identity)?
                };
                redis.command(&[b"INFO", b"server"]).await
                    .map(|info| (id, info)).map_err(Error::Info)
            });
            app.drive(probe).map(|result| match result {
                Ok((id, info)) => {
                    let text = match str::from_utf8(Bytes::as_ref(&info)) {
                        Ok(text) => text,
                        Err(error) => return fail(format_args!("Redis INFO UTF-8: {error}")),
                    };
                    let ver = text.lines()
                        .find(|line| line.starts_with("redis_version:"))
                        .unwrap_or("redis_version: unknown");
                    match writeln!(io::stdout().lock(), "client_id={id} {ver}") {
                        Ok(()) => ExitCode::SUCCESS,
                        Err(error) => fail(format_args!("Redis probe output: {error}")),
                    }
                }
                Err(error) => fail(format_args!("Redis probe: {:?}", error.diagnostic())),
            })
        }
    );
    match outcome {
        Ok(code) => code,
        Err(error) => {
            let code = fail(format_args!(
                "Redis: {:?}; output={:?}",
                error.cause(),
                error.output()
            ));
            match error.output() {
                Some(Ok(previous))
                    if *previous != ExitCode::SUCCESS && code != ExitCode::from(2) =>
                {
                    *previous
                }
                _ => code,
            }
        }
    }
}

#[derive(Debug)]
enum Error<D, E> {
    Ready(D),
    Ping(E),
    Acquire(D),
    Identity(E),
    Info(E),
}

impl<'app, 'd> Error<cartel_redis::Error<'d>, ReplyError<'app, 'd>> {
    fn diagnostic(&self) -> impl fmt::Debug + '_ {
        match self {
            Self::Ready(error) => Error::Ready(error.diagnostic()),
            Self::Ping(error) => Error::Ping(error.diagnostic()),
            Self::Acquire(error) => Error::Acquire(error.diagnostic()),
            Self::Identity(error) => Error::Identity(error.diagnostic()),
            Self::Info(error) => Error::Info(error.diagnostic()),
        }
    }
}
