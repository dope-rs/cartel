use std::{
    convert::Infallible,
    fmt,
    io::{self, Write as _},
    mem::{self, MaybeUninit},
    net::ToSocketAddrs as _,
    process::ExitCode,
    time::Duration,
};

use cartel_pg::{
    port::{self, config},
    reply,
    sql::Cursor as _,
};
use clap::{
    Command, arg,
    builder::{StringValueParser, TypedValueParser as _},
};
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
use o3::base::cell::region::Seed;

const SETTING: &str = "server_version";

fn run() -> Result<(), ExitCode> {
    let mut args = Command::new("version")
        .args([
            arg!(--host <HOST>)
                .env("PG_HOST")
                .default_value("127.0.0.1"),
            arg!(--port <PORT>)
                .env("PG_PORT")
                .default_value("5432")
                .value_parser(clap::value_parser!(u16)),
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
        .try_get_matches()
        .map_err(|error| {
            error.print().map_or(ExitCode::from(2), |()| {
                ExitCode::from(u8::from(error.use_stderr()))
            })
        })?;
    let (Some(host), Some(port), Some(user), Some(mut password), Some(database)) = (
        args.remove_one::<String>("host"),
        args.remove_one::<u16>("port"),
        args.remove_one("user"),
        args.remove_one::<zeroize::Zeroizing<String>>("password"),
        args.remove_one("database"),
    ) else {
        return Err(fail(format_args!("missing PostgreSQL connection settings")));
    };
    let search = args.remove_one::<String>("search");
    drop(args);
    let cfg = <config::Config>::new(config::Capacities {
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
    })
    .map_err(|error| {
        fail(format_args!(
            "build PostgreSQL port configuration: {error:?}"
        ))
    })?;
    let address = (host.as_str(), port)
        .to_socket_addrs()
        .and_then(|mut addrs| {
            addrs.next().ok_or_else(|| {
                io::Error::new(io::ErrorKind::AddrNotAvailable, "PG_HOST resolved empty")
            })
        })
        .map_err(|cause| fail(format_args!("resolve host {host:?}: {cause:?}")))?;
    drop(host);
    let auth = cartel_pg::Config::new(user, mem::take(&mut *password), database)
        .map_err(|cause| fail(format_args!("database configuration: {cause:?}")))?;
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address, address),
    );
    let node: port::Node<Schema> = port::Port::plan(auth, cfg)
        .assemble(snapshot, Duration::from_millis(500), Duration::from_secs(512))
        .map_err(|cause| fail(format_args!("PostgreSQL topology: {cause:?}")))?;
    let key = if search.is_some() { "setting" } else { SETTING };
    let mut report = Diagnostic(Ok(()));
    let mut place = Place::default();
    let mut close = MaybeUninit::uninit();
    let result = match node.config() {
        Err(cause) => Err(Failure::Build(BranchError::First(cause))),
        Ok(config) => match ().try_build(config, &mut place) {
            Err(cause) => Err(Failure::Create(cause)),
            Ok(driver) => Failure::resolve(
                driver.run((), (node, search), worker, &mut report),
                &mut close,
            ),
        },
    };
    report.0.and(match result {
        Ok(Ok(value)) => writeln!(io::stdout().lock(), "{key}={value}")
            .map_err(|error| fail(format_args!("write PostgreSQL setting: {error}"))),
        Ok(Err(code)) => Err(code),
        Err(failure) => {
            let error = failure.diagnostic();
            write_diagnostic(format_args!(
                "PostgreSQL: {:?}; output={:?}", error.cause, error.output
            ))?;
            Err(match error.output {
                Some(Ok(Err(previous))) => *previous,
                _ => ExitCode::FAILURE,
            })
        }
    })
}

type Install = BranchError<Claim, provider::Build<port::Build, creation::Error>>;
type Output = (Result<Result<String, ExitCode>, drive::Error>, Option<Shutdown>);

fn worker<'d>(
    (node, search): (port::Node<Schema>, Option<String>),
    _: Loan<'_, '_, 'd, ()>,
    core: &mut Core<'_, 'd, (), Diagnostic>,
    domains: &'d mut <port::Node<Schema> as Resource>::Domains,
    seed: Seed<'d, ((), ())>,
) -> Result<Output, lending::Error<Install, Infallible>> {
    let (_, route) = seed.split().1.split();
    dope_fiber::fiber!((node, core, (domains, route.rank::<0>())) => async move |db| {
        let missing = || fail(format_args!("PostgreSQL setting is missing"));
        if let Some(term) = search.as_deref() {
            Setting::search(&db, term).await.map_err(read_error)?
                .ok_or_else(missing)
        } else {
            let mut rows = Setting::by_name(&db, SETTING);
            let row = rows.next().await.map_err(read_error)?.ok_or_else(missing)?;
            let row = <String as cartel_pg::schema::Field>::into_owned(row)
                .map_err(|error| read_error(reply::Error::Decode(error)))?;
            if rows.next().await.map_err(read_error)?.is_some() {
                return Err(fail(format_args!("PostgreSQL setting is duplicated")));
            }
            Ok(row)
        }
    })
}

fn read_error(cause: reply::Error<'_>) -> ExitCode {
    match cause {
        reply::Error::Decode(cause) => fail(format_args!("decode PostgreSQL setting: {cause:?}")),
        cause => fail(format_args!("read PostgreSQL setting: {cause:?}")),
    }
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
                .optional_value()
        }

        pub fn by_name(name: &str) -> cartel_pg::Rows<String> {
            Self::filter(|setting| setting.name == name)
                .select(|setting| setting.setting)
                .cursor()
        }
    }
}

struct Diagnostic(Result<(), ExitCode>);

impl Report for Diagnostic {
    type Event = <Arena as host::raw::Drain>::Reported;

    fn report(&mut self, event: Self::Event) {
        self.0 = self.0.and(write_diagnostic(format_args!(
            "PostgreSQL completion: {event:?}"
        )));
    }
}

fn write_diagnostic(message: fmt::Arguments<'_>) -> Result<(), ExitCode> {
    writeln!(io::stderr().lock(), "{message}").or(Err(ExitCode::from(2)))
}

fn fail(message: fmt::Arguments<'_>) -> ExitCode {
    write_diagnostic(message).err().unwrap_or(ExitCode::FAILURE)
}

fn main() -> ExitCode {
    run().err().unwrap_or(ExitCode::SUCCESS)
}
