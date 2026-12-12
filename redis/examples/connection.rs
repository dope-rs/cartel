use std::{
    convert::Infallible,
    fmt,
    io::{self, Write as _},
    mem::MaybeUninit,
    net::SocketAddr,
    process::ExitCode,
};

use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    client::{
        GeoUnit, Node, plan,
        settings::{self, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM},
    },
    transaction,
};
use clap::{Command, arg, error::ErrorKind, value_parser};
use dope::{
    core::{
        BranchError,
        client::provider::{self, Failure, Setup as _},
        dope_sys::{io::reactor::event::Report, table::token::host},
        driver::{
            life::{Core, domain::Place},
            retained::flight::Arena,
            settings::{Resource, errors::Claim},
            storage::Loan,
        },
        executor::{Build as _, drive, session::Shutdown},
        topology::lending,
    },
    manifold::{app::creation, service},
};
use o3::{base::cell::region::Seed, buffer::storage::Shared};

type Install = BranchError<Claim, provider::Build<plan::Error, creation::Error>>;
type Output = (Result<Result<Option<Shared>, ExitCode>, drive::Error>, Option<Shutdown>);

struct Diagnostic(Result<(), ExitCode>);

impl Report for Diagnostic {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        self.0 = self.0.and(write_diagnostic(format_args!(
            "Redis completion: {event:?}"
        )));
    }
}

fn write_diagnostic(message: fmt::Arguments<'_>) -> Result<(), ExitCode> {
    writeln!(io::stderr().lock(), "{message}").or(Err(ExitCode::from(2)))
}

fn fail(message: fmt::Arguments<'_>) -> ExitCode {
    write_diagnostic(message).err().unwrap_or(ExitCode::FAILURE)
}

fn output_error(error: io::Error) -> ExitCode {
    fail(format_args!("output failed {error}"))
}

struct Input {
    addr: SocketAddr,
    command: Option<Action>,
}

enum Action {
    Info {
        section: String,
    },
    Near {
        key: String,
        lon: f64,
        lat: f64,
        radius: f64,
    },
}

transaction! {
    fn server_info(section: &[u8]) { (client_id(), info(section)) }
}

fn main() -> ExitCode {
    match Input::parse() {
        Ok(input) => input.run().err().unwrap_or(ExitCode::SUCCESS),
        Err(error) => error.print().map_or(ExitCode::from(2), |()| {
            ExitCode::from(u8::from(error.use_stderr()))
        }),
    }
}

impl Input {
    fn parse() -> Result<Self, clap::Error> {
        let address = arg!(--addr <ADDR>)
            .env("REDIS_ADDR")
            .default_value("127.0.0.1:6379")
            .value_parser(value_parser!(SocketAddr));
        let info = Command::new("info").arg(arg!(section: <SECTION>));
        let near = Command::new("near").args([
            arg!(key: <KEY>),
            arg!(lon: <LONGITUDE>).value_parser(value_parser!(f64)).allow_negative_numbers(true),
            arg!(lat: <LATITUDE>).value_parser(value_parser!(f64)).allow_negative_numbers(true),
            arg!(radius: <RADIUS_KM>).value_parser(value_parser!(f64)),
        ]);
        let mut args = Command::new("connection")
            .arg(address)
            .subcommands([info, near])
            .try_get_matches()?;
        let addr = args.remove_one("addr").ok_or_else(|| missing("addr"))?;
        let command = match args.remove_subcommand() {
            None => None,
            Some((name, mut args)) => Some(match name.as_str() {
                "info" => Action::Info {
                    section: args.remove_one("section").ok_or_else(|| missing("section"))?,
                },
                "near" => Action::Near {
                    key: args.remove_one("key").ok_or_else(|| missing("key"))?,
                    lon: args.remove_one("lon").ok_or_else(|| missing("lon"))?,
                    lat: args.remove_one("lat").ok_or_else(|| missing("lat"))?,
                    radius: args.remove_one("radius").ok_or_else(|| missing("radius"))?,
                },
                _ => return Err(clap::Error::raw(ErrorKind::InvalidSubcommand, name)),
            }),
        };
        Ok(Self { addr, command })
    }

    fn run(self) -> Result<(), ExitCode> {
        let Self { addr, command } = self;
        let config = settings::Builder::new(settings::Capacities {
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
        .map_err(|error| fail(format_args!("Redis configuration: {error:?}")))?;
        let snap = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(addr, addr),
        );
        let node: Node = Node::new(
            config,
            snap,
            DEFAULT_BACKOFF,
            DEFAULT_BACKOFF_MAXIMUM,
            frame::Plan::new(),
        )
        .map_err(|cause| fail(format_args!("Redis topology: {cause:?}")))?;
        let mut report = Diagnostic(Ok(()));
        let mut place = Place::default();
        let mut close = MaybeUninit::uninit();
        let result = match node.config() {
            Err(cause) => Err(Failure::Build(BranchError::First(cause))),
            Ok(config) => match ().try_build(config, &mut place) {
                Err(cause) => Err(Failure::Create(cause)),
                Ok(driver) => Failure::resolve(
                    driver.run((), (node, command), Self::worker, &mut report),
                    &mut close,
                ),
            },
        };
        report.0.and(match result {
            Ok(Ok(None)) => Ok(()),
            Ok(Ok(Some(info))) => io::stdout()
                .lock()
                .write_all(info.as_ref())
                .map_err(output_error),
            Ok(Err(code)) => Err(code),
            Err(failure) => {
                let error = failure.diagnostic();
                let output = error.output.map(|root| {
                    root.map(|status| status.as_ref().err().copied().unwrap_or(ExitCode::SUCCESS))
                });
                write_diagnostic(format_args!("Redis: {:?}; output={output:?}", error.cause))?;
                Err(match output {
                    Some(Ok(code)) if code != ExitCode::SUCCESS => code,
                    _ => ExitCode::FAILURE,
                })
            }
        })
    }

    fn worker<'d>(
        (node, command): (Node, Option<Action>),
        _: Loan<'_, '_, 'd, ()>,
        core: &mut Core<'_, 'd, (), Diagnostic>,
        domains: &'d mut <Node as Resource>::Domains,
        seed: Seed<'d, ((), ())>,
    ) -> Result<Output, lending::Error<Install, Infallible>> {
        let (_, route) = seed.split().1.split();
        dope_fiber::fiber!((node, core, (domains, route.rank::<0>())) => async move |redis| {
            redis.wait_active().await
                .map_err(|error| fail(format_args!("Redis connection failed {error:?}")))?;
            match command {
                Some(Action::Info { section }) => return redis.info_owned(section.as_bytes())
                    .await.map(Some).map_err(|error| fail(format_args!("INFO failed {error:?}"))),
                Some(Action::Near { key, lon, lat, radius }) => {
                    let members = redis.geo_search_radius(
                        key.as_bytes(), lon, lat, radius, GeoUnit::KILOMETERS,
                    ).await.map_err(|error| fail(format_args!("GEOSEARCH failed {error:?}")))?;
                    let mut output = io::stdout().lock();
                    for [member] in &members {
                        output.write_all(member).map_err(output_error)?;
                        output.write_all(b"\n").map_err(output_error)?;
                    }
                    return Ok(None);
                }
                None => {}
            }
            redis.ping().await.map_err(|error| fail(format_args!("PING failed {error:?}")))?;
            let replies = redis.transaction(server_info(b"server")).await
                .map_err(|error| fail(format_args!("Redis transaction failed {error:?}")))?
                .ok_or_else(|| fail(format_args!("EXEC aborted")))?;
            let (id, info) = replies.decode();
            let id = id.map_err(|error| fail(format_args!("CLIENT ID failed {error:?}")))?;
            let version = info.map_err(|error| fail(format_args!("INFO failed {error:?}")))?
                .split_inclusive(|&b| b == b'\n').find_map(|line| line.strip_prefix(b"redis_version:"))
                .and_then(|line| match line {
                    [value @ .., b'\r', b'\n'] | [value @ .., b'\n'] | value => str::from_utf8(value).ok(),
                }).unwrap_or(" unknown");
            writeln!(io::stdout().lock(), "client_id={id} redis_version:{version}").map_err(output_error)?;
            Ok(None)
        })
    }
}

fn missing(name: &str) -> clap::Error {
    clap::Error::raw(ErrorKind::MissingRequiredArgument, name)
}
