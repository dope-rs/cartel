use std::{
    fmt,
    io::{self, Write as _},
    net::SocketAddr,
    process::ExitCode,
    str,
};

use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    client::conn::tx,
    client::{
        GeoUnit, Node, plan,
        settings::{self, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM},
    },
    transaction,
};
use clap::{Command, arg, error::ErrorKind, value_parser};
use dope::{
    core::{
        client::provider,
        dope_sys::{io::reactor::event::Report, table::token::host},
        driver::retained::flight::Arena,
    },
    manifold::service,
};

struct Diagnostic(ExitCode);

impl Diagnostic {
    fn finish(
        &mut self,
        result: Result<ExitCode, provider::Diagnostic<'_, impl fmt::Debug, ExitCode>>,
    ) -> ExitCode {
        let code = match result {
            Ok(code) => code,
            Err(error) => {
                let code = fail(format_args!(
                    "Redis: {:?}; output={:?}",
                    error.cause, error.output
                ));
                match error.output {
                    Some(Ok(previous))
                        if *previous != ExitCode::SUCCESS && code != ExitCode::from(2) =>
                    {
                        *previous
                    }
                    _ => code,
                }
            }
        };
        if self.0 == ExitCode::SUCCESS {
            code
        } else {
            self.0
        }
    }
}

impl Report for Diagnostic {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        if fail(format_args!("Redis completion: {event:?}")) == ExitCode::from(2) {
            self.0 = ExitCode::from(2);
        }
    }
}

fn fail(message: fmt::Arguments<'_>) -> ExitCode {
    match writeln!(io::stderr().lock(), "{message}") {
        Ok(()) => ExitCode::FAILURE,
        Err(_) => ExitCode::from(2),
    }
}

struct Near {
    key: String,
    lon: f64,
    lat: f64,
    radius: f64,
}

fn input() -> Result<(SocketAddr, Option<Near>), clap::Error> {
    let mut args = Command::new("connection")
        .arg(
            arg!(--addr <ADDR>)
                .env("REDIS_ADDR")
                .default_value("127.0.0.1:6379")
                .value_parser(value_parser!(SocketAddr)),
        )
        .subcommand(
            Command::new("near").args([
                arg!(<KEY>),
                arg!(<LONGITUDE>)
                    .allow_negative_numbers(true)
                    .value_parser(value_parser!(f64)),
                arg!(<LATITUDE>)
                    .allow_negative_numbers(true)
                    .value_parser(value_parser!(f64)),
                arg!(<RADIUS_KM>).value_parser(value_parser!(f64)),
            ]),
        )
        .try_get_matches()?;
    let Some(addr) = args.remove_one("addr") else {
        return Err(clap::Error::raw(
            ErrorKind::MissingRequiredArgument,
            "Redis address",
        ));
    };
    let Some((_, mut args)) = args.remove_subcommand() else {
        return Ok((addr, None));
    };
    let (Some(key), Some(lon), Some(lat), Some(radius)) = (
        args.remove_one("KEY"),
        args.remove_one("LONGITUDE"),
        args.remove_one("LATITUDE"),
        args.remove_one("RADIUS_KM"),
    ) else {
        return Err(clap::Error::raw(
            ErrorKind::MissingRequiredArgument,
            "near coordinates",
        ));
    };
    Ok((
        addr,
        Some(Near {
            key,
            lon,
            lat,
            radius,
        }),
    ))
}

transaction! {
    fn server_info(section: &[u8]) { (client_id(), info(section)) }
}

fn main() -> ExitCode {
    let (addr, command) = match input() {
        Ok(input) => input,
        Err(error) => {
            return match error.print() {
                Ok(()) => ExitCode::from(u8::from(error.use_stderr())),
                Err(_) => ExitCode::from(2),
            };
        }
    };

    let config = match settings::Builder::new(settings::Capacities {
        connections: 1,
        admission_waiters: 16,
        inflight: 256,
        request_frame_bytes: 64 * 1024,
        response_bytes: 64 * 1024 * 1024,
        response_values: 65_536,
        response_frame_bytes: 16 * 1024 * 1024,
        response_frame_values: 65_536,
    })
    .build()
    {
        Ok(config) => config,
        Err(error) => return fail(format_args!("Redis configuration: {error:?}")),
    };
    let snap = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(addr, addr),
    );
    let plan: Node = match plan::Plan::<0>::new(config).assemble(
        snap,
        DEFAULT_BACKOFF,
        DEFAULT_BACKOFF_MAXIMUM,
        frame::Plan::new(),
    ) {
        Ok(plan) => plan,
        Err(cause) => return fail(format_args!("Redis topology: {cause:?}")),
    };
    let mut report = Diagnostic(ExitCode::SUCCESS);
    dope_fiber::fiber!((plan, &mut report, Diagnostic::finish) => async move |redis| {
        if let Err(error) = redis.wait_active().await {
            return fail(format_args!("Redis connection failed {:?}", error.diagnostic()));
        }
        if let Some(Near { key, lon, lat, radius }) = command {
            let members = match redis.geo_search_radius(
                key.as_bytes(), lon, lat, radius, GeoUnit::KILOMETERS,
            ).await {
                Ok(members) => members,
                Err(error) => return fail(format_args!("GEOSEARCH failed {:?}", error.diagnostic())),
            };
            let mut output = io::stdout().lock();
            for [member] in &members {
                if let Err(error) = output.write_all(member).and_then(|()| output.write_all(b"\n")) {
                    return fail(format_args!("output failed {error}"));
                }
            }
            return ExitCode::SUCCESS;
        }
        if let Err(error) = redis.ping().await {
            return fail(format_args!("PING failed {:?}", error.diagnostic()));
        }
        let replies = match redis.transaction(server_info(b"server")).await {
            Ok(Some(replies)) => replies,
            Ok(None) => return fail(format_args!("EXEC aborted")),
            Err(tx::Error::Begin(error)) => return fail(format_args!("MULTI failed {:?}", error.diagnostic())),
            Err(tx::Error::Queued { index, cause }) => return fail(format_args!("command {index} failed {:?}", cause.diagnostic())),
            Err(tx::Error::Exec(error)) => return fail(format_args!("EXEC failed {:?}", error.diagnostic())),
        };
        let (id, info) = replies.decode();
        let id = match id {
            Ok(id) => id,
            Err(error) => return fail(format_args!("CLIENT ID failed {error:?}")),
        };
        let info = match info {
            Ok(info) => info,
            Err(error) => return fail(format_args!("INFO failed {error:?}")),
        };
        let text = match str::from_utf8(info) {
            Ok(text) => text,
            Err(error) => return fail(format_args!("invalid INFO encoding {error}")),
        };
        let version = text.lines().find(|line| line.starts_with("redis_version:"))
            .unwrap_or("redis_version: unknown");
        match writeln!(io::stdout().lock(), "client_id={id} {version}") {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => fail(format_args!("output failed {error}")),
        }
    })
}
