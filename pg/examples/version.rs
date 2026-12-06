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
        client::provider,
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

const SETTING: &str = "server_version";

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

    fn run(self, cfg: config::Config) -> ExitCode {
        let Self {
            address,
            credentials: auth,
        } = self;
        let snapshot = service::Snapshot::from_one(
            service::Revision::new(1),
            service::Endpoint::new(address, address),
        );
        let assembly = match port::Port::<Schema>::plan(auth, cfg)
            .assemble::<Bundle<Tcp, Identity, Throughput>>(
                snapshot,
                Duration::from_millis(500),
                Duration::from_secs(512),
            ) {
            Ok(assembly) => assembly,
            Err(cause) => return fail(format_args!("PostgreSQL topology: {cause:?}")),
        };
        let mut report = Diagnostic(ExitCode::SUCCESS);
        dope_fiber::fiber!((assembly, &mut report, Diagnostic::finish) => |app| {
                let db = app.root_client();
                let read = dope_fiber::fiber!('_ => async move {
                    let mut rows = Setting::by_name(&db, SETTING);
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
                });
                app.drive(read)
            }
        )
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
        pub fn by_name(name: &str) -> cartel_pg::Rows<String> {
            Self::filter(|setting| setting.name.eq(name))
                .select(|setting| setting.setting)
                .stream()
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

impl Diagnostic {
    fn finish(
        &mut self,
        result: provider::Finished<'_, impl fmt::Debug, Result<String, ExitCode>>,
    ) -> ExitCode {
        let code = match result {
            Ok(Ok(version)) => match writeln!(io::stdout().lock(), "{SETTING}={version}") {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => fail(format_args!("write PostgreSQL setting: {error}")),
            },
            Ok(Err(code)) => code,
            Err(error) => {
                let code = fail(format_args!(
                    "PostgreSQL: {:?}; output={:?}",
                    error.cause, error.output
                ));
                match error.output {
                    Some(Ok(Err(previous))) if code != ExitCode::from(2) => *previous,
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
    input.run(cfg)
}
