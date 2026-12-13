use std::{
    io::{self, Write as _},
    mem::MaybeUninit,
    net::SocketAddr,
    process::ExitCode,
};

use cartel_example::Cli;
use cartel_redis::client::ops::{Geo, Server};
use cartel_redis::protocol::parser::frame;
use cartel_redis::{
    Port,
    client::{
        self, GeoUnit,
        settings::{self, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM},
    },
    transaction,
};
use clap::{Command, arg, value_parser};
use dope::{
    core::{
        BranchError,
        client::provider::{Failure, Setup},
        driver::{
            life::domain::Place,
            settings::{Resource, claim::Needs},
        },
        executor::Build as _,
    },
    manifold::{app::env::Bundle, network::wire::Identity, service, timing::Throughput},
    net::tcp::Tcp,
};
use o3::mem::slot;

type Node = client::Node<0, Bundle<Tcp, Identity, Throughput>, frame::Plan, 1>;

fn output_error(error: io::Error) -> ExitCode {
    Cli::fail(format_args!("output failed {error}"))
}

struct Input {
    addr: SocketAddr,
    command: Option<Action>,
}

enum Action {
    Info(String),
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
    Input::parse()
        .and_then(Input::run)
        .err()
        .unwrap_or(ExitCode::SUCCESS)
}

impl Input {
    fn parse() -> Result<Self, ExitCode> {
        let mut args = Command::new("connection")
            .arg(
                arg!(--addr <ADDR>)
                    .env("REDIS_ADDR")
                    .default_value("127.0.0.1:6379")
                    .value_parser(value_parser!(SocketAddr)),
            )
            .subcommand(Command::new("info").arg(arg!(<SECTION>)))
            .subcommand(
                Command::new("near").args([
                    arg!(<KEY>),
                    arg!(<LONGITUDE>)
                        .value_parser(value_parser!(f64))
                        .allow_negative_numbers(true),
                    arg!(<LATITUDE>)
                        .value_parser(value_parser!(f64))
                        .allow_negative_numbers(true),
                    arg!(<RADIUS_KM>).value_parser(value_parser!(f64)),
                ]),
            )
            .try_get_matches()
            .map_err(Cli::exit)?;
        let command = args
            .remove_subcommand()
            .map(|(name, mut fields)| match name.as_str() {
                "info" => Action::Info(Cli::required(fields.remove_one("SECTION"))),
                "near" => Action::Near {
                    key: Cli::required(fields.remove_one("KEY")),
                    lon: Cli::required(fields.remove_one("LONGITUDE")),
                    lat: Cli::required(fields.remove_one("LATITUDE")),
                    radius: Cli::required(fields.remove_one("RADIUS_KM")),
                },
                _ => unreachable!("command"),
            });
        Ok(Self {
            addr: Cli::required(args.remove_one("addr")),
            command,
        })
    }

    fn run(self) -> Result<(), ExitCode> {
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
        .map_err(|error| Cli::fail(format_args!("Redis configuration: {error:?}")))?;
        let plan = Port::<0>::plan(&config, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM)
            .map_err(|cause| Cli::fail(format_args!("Redis topology: {cause:?}")))?;
        let mut place = Place::default();
        let mut close = MaybeUninit::uninit();
        let layout =
            Needs::from_tree(&plan).and_then(|needs| needs.resolve::<<Node as Setup>::Profile>());
        let driver = match layout {
            Ok(layout) => ().try_build(layout, &mut place).map_err(Failure::Create),
            Err(cause) => Err(Failure::Build(BranchError::First(cause))),
        };
        let mut report = Cli("Redis", Ok(()));
        let result = match driver {
            Err(cause) => Err(cause),
            Ok(driver) => {
                let mut input = MaybeUninit::uninit();
                let input = slot::Vacant::new(&mut input).insert((plan, config, self));
                let outcome = driver.run(
                    (),
                    input,
                    |input, _storage, core, domains: &mut <Node as Resource>::Domains, seed| {
                        let (plan, config, Self { addr, command }) = input.into_inner();
                        let node = Node {
                            config,
                            plan,
                            set: service::Snapshot::from_one(
                                service::Revision::new(1),
                                service::Endpoint::new(addr, addr),
                            ),
                            init: frame::Plan::new(),
                        };
                        let (_, route) = seed.split().1.split();
                        dope_fiber::fiber!((node, core, (domains, route.rank::<0>())) => async move |redis| {
                            match command {
                                Some(Action::Info(section)) => return redis.info_owned(section.as_bytes())
                                    .await.map(Some).map_err(|error| Cli::fail(format_args!("INFO failed {:?}", error.diagnostic()))),
                                Some(Action::Near { key, lon, lat, radius }) => {
                                    let members = redis.geo_search_radius(
                                        key.as_bytes(), lon, lat, radius, GeoUnit::from_bytes(b"km"),
                                    ).await.map_err(|error| Cli::fail(format_args!("GEOSEARCH failed {:?}", error.diagnostic())))?;
                                    let mut output = io::stdout().lock();
                                    for [member] in &members {
                                        output.write_all(member).map_err(output_error)?;
                                        output.write_all(b"\n").map_err(output_error)?;
                                    }
                                    return Ok(None);
                                }
                                None => {}
                            }
                            redis.ping().await.map_err(|error| Cli::fail(format_args!("PING failed {:?}", error.diagnostic())))?;
                            let replies = redis.transaction(server_info(b"server")).await
                                .map_err(|error| Cli::fail(format_args!("Redis transaction failed {:?}", error.diagnostic())))?
                                .ok_or_else(|| Cli::fail(format_args!("EXEC aborted")))?;
                            let (id, info) = replies.decode();
                            let id = id.map_err(|error| Cli::fail(format_args!("CLIENT ID failed {error:?}")))?;
                            let version = info.map_err(|error| Cli::fail(format_args!("INFO failed {error:?}")))?
                                .split_inclusive(|&b| b == b'\n').find_map(|line| line.strip_prefix(b"redis_version:"))
                                .and_then(|line| match line {
                                    [value @ .., b'\r', b'\n'] | [value @ .., b'\n'] | value => str::from_utf8(value).ok(),
                                }).unwrap_or(" unknown");
                            writeln!(io::stdout().lock(), "client_id={id} redis_version:{version}").map_err(output_error)?;
                            Ok(None)
                        })
                    },
                    &mut report,
                );
                Failure::resolve(outcome, &mut close)
            }
        };
        report.1.and(match result {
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
                Cli::write(format_args!("Redis: {:?}; output={output:?}", error.cause))?;
                Err(match output {
                    Some(Ok(code)) if code != ExitCode::SUCCESS => code,
                    _ => ExitCode::FAILURE,
                })
            }
        })
    }
}
