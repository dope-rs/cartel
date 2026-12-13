use std::{
    convert::Infallible,
    io::{self, Write as _},
    mem::{self, MaybeUninit},
    net::ToSocketAddrs as _,
    process::ExitCode,
    time::Duration,
};

use cartel_example::Cli;
use cartel_pg::{
    port::{self, config},
    reply,
    sql::Cursor as _,
};
use clap::{
    Arg, Command, arg,
    builder::{StringValueParser, TypedValueParser as _},
    value_parser,
};
use dope::{
    core::{
        BranchError,
        client::provider::{self, Failure, Setup as _},
        driver::{
            life::{Core, domain::Place},
            settings::{Resource, errors::Claim},
            storage::Loan,
        },
        executor::{Build as _, drive, session::Shutdown},
        topology::lending,
    },
    manifold::{app::creation, service},
};
use o3::{base::cell::region::Seed, mem::slot};
use zeroize::Zeroizing;

const SETTING: &str = "server_version";

struct Startup {
    host: String,
    port: u16,
    user: String,
    password: Zeroizing<String>,
    database: String,
    search: Option<String>,
}

fn startup() -> Result<Startup, ExitCode> {
    let option = |arg: Arg, key, value| arg.env(key).default_value(value);
    let mut args = Command::new("version")
        .args([
            option(arg!(--host <HOST>), "PG_HOST", "127.0.0.1"),
            option(arg!(--port <PORT>), "PG_PORT", "5432").value_parser(value_parser!(u16)),
            option(arg!(--user <USER>), "PG_USER", "bench"),
            option(arg!(--password <PASSWORD>), "PG_PASSWORD", "bench")
                .hide_env_values(true)
                .hide_default_value(true)
                .value_parser(StringValueParser::new().map(Zeroizing::new)),
            option(arg!(--database <DATABASE>), "PG_DATABASE", "bench"),
            arg!(--search <SEARCH>),
        ])
        .try_get_matches()
        .map_err(Cli::exit)?;
    Ok(Startup {
        host: Cli::required(args.remove_one("host")),
        port: Cli::required(args.remove_one("port")),
        user: Cli::required(args.remove_one("user")),
        password: Cli::required(args.remove_one("password")),
        database: Cli::required(args.remove_one("database")),
        search: args.remove_one("search"),
    })
}

fn run(mut options: Startup) -> Result<(), ExitCode> {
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
        Cli::fail(format_args!(
            "build PostgreSQL port configuration: {error:?}"
        ))
    })?;
    let address = (options.host.as_str(), options.port)
        .to_socket_addrs()
        .and_then(|mut addrs| {
            addrs.next().ok_or_else(|| {
                io::Error::new(io::ErrorKind::AddrNotAvailable, "PG_HOST resolved empty")
            })
        })
        .map_err(|cause| Cli::fail(format_args!("resolve host {:?}: {cause:?}", options.host)))?;
    drop(options.host);
    let auth = cartel_pg::Config::try_new(
        options.user,
        mem::take(&mut *options.password),
        options.database,
    )
    .map_err(|cause| Cli::fail(format_args!("database configuration: {cause:?}")))?;
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address, address),
    );
    let node = port::Port::plan(auth, cfg)
        .assemble(
            snapshot,
            Duration::from_millis(500),
            Duration::from_secs(512),
        )
        .map_err(|cause| Cli::fail(format_args!("PostgreSQL topology: {cause:?}")))?;
    let key = if options.search.is_some() {
        "setting"
    } else {
        SETTING
    };
    let mut report = Cli("PostgreSQL", Ok(()));
    let mut place = Place::default();
    let mut close = MaybeUninit::uninit();
    let mut input = MaybeUninit::uninit();
    let input = slot::Vacant::new(&mut input).insert((node, options.search));
    let result = match input.0.config() {
        Err(cause) => Err(Failure::Build(BranchError::First(cause))),
        Ok(config) => match ().try_build(config, &mut place) {
            Err(cause) => Err(Failure::Create(cause)),
            Ok(driver) => Failure::resolve(driver.run((), input, worker, &mut report), &mut close),
        },
    };
    report.1.and(match result {
        Ok(Ok(value)) => writeln!(io::stdout().lock(), "{key}={value}")
            .map_err(|error| Cli::fail(format_args!("write PostgreSQL setting: {error}"))),
        Ok(Err(code)) => Err(code),
        Err(failure) => {
            let error = failure.diagnostic();
            Cli::write(format_args!(
                "PostgreSQL: {:?}; output={:?}",
                error.cause, error.output
            ))?;
            Err(match error.output {
                Some(Ok(Err(previous))) => *previous,
                _ => ExitCode::FAILURE,
            })
        }
    })
}

type Install = BranchError<Claim, provider::Build<port::Build, creation::Error>>;
type Output = (
    Result<Result<String, ExitCode>, drive::Error>,
    Option<Shutdown>,
);

fn worker<'d>(
    input: slot::Occupied<'_, (port::Node<Schema>, Option<String>)>,
    _: Loan<'_, '_, 'd, ()>,
    core: &mut Core<'_, 'd, (), Cli<'_>>,
    domains: &'d mut <port::Node<Schema> as Resource>::Domains,
    seed: Seed<'d, ((), ())>,
) -> Result<Output, lending::Error<Install, Infallible>> {
    let (node, search) = input.into_inner();
    let (_, route) = seed.split().1.split();
    dope_fiber::fiber!((node, core, (domains, route.rank::<0>())) => async move |db| {
        let missing = || Cli::fail(format_args!("PostgreSQL setting is missing"));
        if let Some(term) = search.as_deref() {
            Setting::search(&db, term).await.map_err(read_error)?
                .ok_or_else(missing)
        } else {
            let mut rows = Setting::by_name(&db, SETTING);
            let row = rows.next().await.map_err(read_error)?.ok_or_else(missing)?;
            let row = <String as cartel_pg::schema::Field>::into_owned(row)
                .map_err(|error| read_error(reply::Error::Decode(error)))?;
            if rows.next().await.map_err(read_error)?.is_some() {
                return Err(Cli::fail(format_args!("PostgreSQL setting is duplicated")));
            }
            Ok(row)
        }
    })
}

fn read_error(cause: reply::Error<'_>) -> ExitCode {
    match cause {
        reply::Error::Decode(cause) => {
            Cli::fail(format_args!("decode PostgreSQL setting: {cause:?}"))
        }
        cause => Cli::fail(format_args!("read PostgreSQL setting: {:?}", cause.kind())),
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

fn main() -> ExitCode {
    startup().and_then(run).err().unwrap_or(ExitCode::SUCCESS)
}
