use std::{
    fmt,
    io::{self, Write as _},
    mem,
    net::ToSocketAddrs as _,
    process::ExitCode,
    time::Duration,
};

use cartel_pg::{
    api::traits::Stream as _,
    port::{self, config},
    reply,
};
use clap::{
    Command, arg,
    builder::{StringValueParser, TypedValueParser as _},
    error::ErrorKind,
    value_parser,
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

struct Input {
    host: String,
    port: u16,
    user: String,
    password: zeroize::Zeroizing<String>,
    database: String,
    search: Option<String>,
}

const SETTING: &str = "server_version";

impl Input {
    fn try_parse() -> Result<Self, clap::Error> {
        let mut args = Command::new("version")
            .args([
                arg!(--host <HOST>)
                    .env("PG_HOST")
                    .default_value("127.0.0.1"),
                arg!(--port <PORT>)
                    .env("PG_PORT")
                    .default_value("5432")
                    .value_parser(value_parser!(u16)),
                arg!(--user <USER>).env("PG_USER").default_value("bench"),
                arg!(--password <PASSWORD>)
                    .env("PG_PASSWORD")
                    .default_value("bench")
                    .hide_env_values(true)
                    .hide_default_value(true)
                    .value_parser(StringValueParser::new().map(zeroize::Zeroizing::new)),
                arg!(--database <DATABASE>)
                    .env("PG_DATABASE")
                    .default_value("bench"),
                arg!(--search <SEARCH>),
            ])
            .try_get_matches()?;
        let (Some(host), Some(port), Some(user), Some(password), Some(database)) = (
            args.remove_one("host"),
            args.remove_one("port"),
            args.remove_one("user"),
            args.remove_one("password"),
            args.remove_one("database"),
        ) else {
            return Err(clap::Error::raw(
                ErrorKind::MissingRequiredArgument,
                "database configuration",
            ));
        };
        Ok(Self {
            host,
            port,
            user,
            password,
            database,
            search: args.remove_one("search"),
        })
    }

    fn run(mut self, cfg: config::Config) -> ExitCode {
        let address =
            match (self.host.as_str(), self.port)
                .to_socket_addrs()
                .and_then(|mut addrs| {
                    addrs.next().ok_or_else(|| {
                        io::Error::new(io::ErrorKind::AddrNotAvailable, "PG_HOST resolved empty")
                    })
                }) {
                Ok(address) => address,
                Err(cause) => return fail(format_args!("resolve host {:?}: {cause:?}", self.host)),
            };
        drop(self.host);
        let auth = match cartel_pg::Config::new(
            self.user,
            mem::take(&mut *self.password),
            self.database,
        ) {
            Ok(auth) => auth,
            Err(cause) => return fail(format_args!("database configuration: {cause:?}")),
        };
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
        let search = self.search;
        let mut report = Diagnostic {
            code: ExitCode::SUCCESS,
            search: search.is_some(),
        };
        dope_fiber::fiber!((assembly, &mut report, Diagnostic::finish) => |app| {
                let db = app.root_client();
                let read = dope_fiber::fiber!('_ => async move {
                    let row = if let Some(term) = search.as_deref() {
                        Setting::search(&db, term).await.map_err(read_error)?
                    } else {
                        let mut rows = Setting::by_name(&db, SETTING);
                        let row = rows.next().await.map_err(read_error)?;
                        if row.is_some() && rows.next().await.map_err(read_error)?.is_some() {
                            return Err(fail(format_args!("PostgreSQL setting is duplicated")));
                        }
                        row
                    };
                    row.ok_or_else(|| fail(format_args!("PostgreSQL setting is missing")))?
                        .into_owned()
                        .map_err(|cause| fail(format_args!("decode PostgreSQL setting: {cause:?}")))
                });
                app.drive(read)
            }
        )
    }
}

fn read_error(cause: reply::Error<'_>) -> ExitCode {
    fail(format_args!("read PostgreSQL setting: {:?}", cause.kind()))
}

cartel_pg::pg_database! {
    #[catalog]
    struct Schema;
    #[derive(Debug)]
    #[table("pg_catalog.pg_settings")]
    struct Setting {
        pub name: String,
        pub setting: String,
        pub short_desc: String,
    }

    impl Setting {
        pub fn search(term: &str) -> Option<String> {
            Self::filter(|setting| to_tsvector(setting.short_desc).fts_match(phraseto_tsquery(term)))
                .order_by_desc(|setting| ts_rank(to_tsvector(setting.short_desc), phraseto_tsquery(term)))
                .order_by(|setting| setting.name)
                .select(|setting| setting.name)
                .first()
        }

        pub fn by_name(name: &str) -> cartel_pg::Rows<String> {
            Self::filter(|setting| setting.name == name)
                .select(|setting| setting.setting)
                .stream()
        }
    }
}

struct Diagnostic {
    code: ExitCode,
    search: bool,
}

impl Diagnostic {
    fn finish(
        &mut self,
        result: Result<
            Result<String, ExitCode>,
            provider::Diagnostic<'_, impl fmt::Debug, Result<String, ExitCode>>,
        >,
    ) -> ExitCode {
        let code = match result {
            Ok(Ok(value)) => {
                let key = if self.search { "setting" } else { SETTING };
                match writeln!(io::stdout().lock(), "{key}={value}") {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(error) => fail(format_args!("write PostgreSQL setting: {error}")),
                }
            }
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
        if self.code == ExitCode::SUCCESS {
            code
        } else {
            self.code
        }
    }
}

impl Report for Diagnostic {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        if fail(format_args!("PostgreSQL completion: {event:?}")) == ExitCode::from(2) {
            self.code = ExitCode::from(2);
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
    let input = match Input::try_parse() {
        Ok(input) => input,
        Err(error) => {
            return match error.print() {
                Ok(()) => ExitCode::from(u8::from(error.use_stderr())),
                Err(_) => ExitCode::from(2),
            };
        }
    };
    let cfg = match config::Config::new(config::Capacities {
        connections: 1,
        inflight: 16,
        admission_waiters: 16,
        requests: config::Request {
            frames: 16,
            frame_bytes: 4 * 1024,
        },
        responses: config::Response {
            items: 65_536,
            bytes: 256 * 1024 * 1024,
            frame_bytes: 16 * 1024 * 1024,
        },
        notifications: config::Notification {
            items: 1024,
            bytes: 4 * 1024 * 1024,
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
