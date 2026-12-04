use std::{
    env::{self, VarError},
    fmt,
    io::{self, Write as _},
    net::{SocketAddr, ToSocketAddrs as _},
    num::ParseIntError,
    process::ExitCode,
    time::Duration,
};

use cartel_pg::{
    api::traits::Stream as _,
    port::{self, config},
    reply,
};
use dope::{
    core::{
        dope_sys::{io::reactor::event::Report, table::token::host},
        driver::retained::flight::Arena,
    },
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, service, timing::Throughput},
    net::tcp::Tcp,
};

enum InputError<'a> {
    Environment { variable: &'a str, cause: VarError },
    Host { value: String, cause: io::Error },
    Port { value: String, cause: ParseIntError },
    Config(cartel_pg::ConfigError),
}

fn read_env<'a>(variable: &'a str, default: &str) -> Result<String, InputError<'a>> {
    match env::var(variable) {
        Ok(value) => Ok(value),
        Err(VarError::NotPresent) => Ok(default.to_owned()),
        Err(cause) => Err(InputError::Environment { variable, cause }),
    }
}

struct Input {
    address: SocketAddr,
    credentials: cartel_pg::Config,
}

impl Input {
    fn from_env<'a>() -> Result<Self, InputError<'a>> {
        let host = read_env("PG_HOST", "127.0.0.1")?;
        let port = read_env("PG_PORT", "5432")?;
        let port = match port.parse::<u16>() {
            Ok(port) => port,
            Err(cause) => return Err(InputError::Port { value: port, cause }),
        };
        let address = (host.as_str(), port)
            .to_socket_addrs()
            .and_then(|mut addrs| {
                addrs.next().ok_or_else(|| {
                    io::Error::new(io::ErrorKind::AddrNotAvailable, "PG_HOST resolved empty")
                })
            })
            .map_err(|cause| InputError::Host { value: host, cause })?;
        let auth = cartel_pg::Config::new(
            read_env("PG_USER", "bench")?,
            read_env("PG_PASSWORD", "bench")?,
            read_env("PG_DATABASE", "bench")?,
        )
        .map_err(InputError::Config)?;
        Ok(Self {
            address,
            credentials: auth,
        })
    }

    fn run(self, cfg: config::Config, report: &mut Diagnostic) -> Result<Setting, ExitCode> {
        let Self {
            address,
            credentials: auth,
        } = self;
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let assembly = port::Port::<Schema>::plan(auth, cfg)
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot,
                Duration::from_millis(500),
                Duration::from_secs(512),
            )
            .map_err(|cause| fail(format_args!("PostgreSQL topology: {cause:?}")))?;
        let outcome = dope_fiber::fiber!((assembly, report) => async |db| {
                    let mut rows = Setting::by_name(&db, "server_version");
                    let result = match rows.next().await {
                        Ok(Some(row)) => match rows.next().await {
                            Ok(None) => row.into_owned().map_err(ReadError::Decode),
                            Ok(Some(_)) => Err(ReadError::Duplicate),
                            Err(error) => Err(ReadError::Read(error)),
                        },
                        Ok(None) => Err(ReadError::Missing),
                        Err(error) => Err(ReadError::Read(error)),
                    };
                    match result {
                        Ok(value) => Ok(value),
                        Err(error) => Err(match &error {
                            ReadError::Missing => fail(format_args!("PostgreSQL setting is missing")),
                            ReadError::Duplicate => fail(format_args!("PostgreSQL setting is duplicated")),
                            ReadError::Decode(cause) => fail(format_args!("decode PostgreSQL setting: {cause:?}")),
                            ReadError::Read(cause) => fail(format_args!("read PostgreSQL setting: {:?}", cause.kind())),
                        }),
                    }
                }
        );
        match outcome {
            Ok(result) => result,
            Err(error) => {
                let code = fail(format_args!(
                    "PostgreSQL: {:?}; output={:?}",
                    error.cause(),
                    error.output()
                ));
                Err(match error.output() {
                    Some(Ok(Err(previous))) if code != ExitCode::from(2) => *previous,
                    _ => code,
                })
            }
        }
    }
}

enum ReadError<'d> {
    Read(reply::Error<'d>),
    Decode(cartel_pg::Error),
    Missing,
    Duplicate,
}

cartel_pg::pg_database! {
    #[catalog]
    struct Schema;
    #[derive(Debug)]
    #[table("pg_catalog.pg_settings")]
    struct Setting {
        pub name: String,
        pub setting: String,
    }

    impl Setting {
        pub fn by_name(name: &str) -> cartel_pg::Rows<Setting> {
            Self::filter(|setting| setting.name.eq(name)).stream()
        }
    }
}

const CONNECTION_COUNT: usize = 1;
const REQUEST_FRAMES: usize = 16;
const REQUEST_FRAME_BYTES: usize = 4 * 1024;
const RESPONSE_ITEMS: usize = 65_536;
const RESPONSE_BYTES: usize = 256 * 1024 * 1024;
const RESPONSE_FRAME_BYTES: usize = 16 * 1024 * 1024;
const INFLIGHT: usize = 16;
const WAITERS: usize = 16;
const NOTIFICATIONS: usize = 1024;
const NOTIFICATION_BYTES: usize = 4 * 1024 * 1024;

struct Diagnostic(ExitCode);

impl Report for Diagnostic {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        if fail(format_args!("PostgreSQL completion: {event:?}")) == ExitCode::from(2) {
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

fn main() -> ExitCode {
    let input = match Input::from_env() {
        Ok(input) => input,
        Err(error) => {
            return match &error {
                InputError::Environment { variable, cause } => {
                    let cause = match cause {
                        VarError::NotPresent => "not present",
                        VarError::NotUnicode(_) => "not Unicode",
                    };
                    fail(format_args!("read {}: {cause}", variable))
                }
                InputError::Host { value, cause } => {
                    fail(format_args!("resolve host {value:?}: {cause:?}"))
                }
                InputError::Port { value, cause } => {
                    fail(format_args!("parse port {value:?}: {cause:?}"))
                }
                InputError::Config(cause) => {
                    fail(format_args!("database configuration: {cause:?}"))
                }
            };
        }
    };
    let cfg = match config::Config::new(config::Capacities {
        connections: CONNECTION_COUNT,
        inflight: INFLIGHT,
        admission_waiters: WAITERS,
        requests: config::Request {
            frames: REQUEST_FRAMES,
            frame_bytes: REQUEST_FRAME_BYTES,
        },
        responses: config::Response {
            items: RESPONSE_ITEMS,
            bytes: RESPONSE_BYTES,
            frame_bytes: RESPONSE_FRAME_BYTES,
        },
        notifications: config::Notification {
            items: NOTIFICATIONS,
            bytes: NOTIFICATION_BYTES,
        },
    }) {
        Ok(config) => config,
        Err(error) => {
            return fail(format_args!(
                "build PostgreSQL port configuration: {error:?}"
            ));
        }
    };
    let mut report = Diagnostic(ExitCode::SUCCESS);
    let code = match input.run(cfg, &mut report) {
        Ok(version) => {
            match writeln!(io::stdout().lock(), "{}={}", version.name, version.setting) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => fail(format_args!("write PostgreSQL setting: {error}")),
            }
        }
        Err(failed) => failed,
    };
    if report.0 == ExitCode::SUCCESS {
        report.0 = code;
    }
    report.0
}
