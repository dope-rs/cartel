use std::{
    env, fmt,
    io::{self, Write as _},
    net::SocketAddr,
    process::ExitCode,
    str,
};

use cartel_redis::{
    client::{
        Redis, ReplyError, plan,
        settings::{self, DEFAULT_BACKOFF, DEFAULT_BACKOFF_MAXIMUM, init},
    },
    value::Bytes,
};
use dope::{
    core::executor::{drive, session},
    manifold::network::wire::Identity,
    manifold::{app::env::Bundle, service, timing::Throughput},
    net::tcp::Tcp,
};
use dope_fiber::BlockOn;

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
    let plan = match plan::Plan::<0>::new(config)
        .assemble::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            snap,
            DEFAULT_BACKOFF,
            DEFAULT_BACKOFF_MAXIMUM,
            init::Plan::new(),
        ) {
        Ok(plan) => plan,
        Err(cause) => return fail(format_args!("Redis topology: {cause:?}")),
    };
    let layout = match dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Throughput>())
    {
        Ok(layout) => layout,
        Err(cause) => return fail(format_args!("Redis resource layout: {cause:?}")),
    };
    let mut attempt = dope::core::driver::life::creation::Attempt::new();
    let generation = match dope::core::executor::Build::try_build((), &mut attempt, layout) {
        Ok(generation) => generation,
        Err(error) => return fail(format_args!("Redis runtime: {:?}", error.kind())),
    };
    let mut teardown = dope::core::driver::life::domain::Teardown::default();
    let mut failed = false;
    let mut done = session::Completion::new();
    let outcome = dope::core::executor::enter(
        generation,
        &mut teardown,
        (),
        Startup {
            node: plan,
            report: &mut done,
        },
        |report| {
            failed |= fail(format_args!("redis reclaimed done: {report:?}")) == ExitCode::from(2);
        },
    );
    let result = match outcome {
        Ok(Ok(Ok(Ok(code)))) => code,
        Ok(Ok(Ok(Err(cause)))) => fail(format_args!("Redis probe: {cause:?}")),
        Ok(Ok(Err(error))) => {
            let code = fail(format_args!("Redis session: {:?}", error.cause()));
            if code == ExitCode::from(2) {
                return code;
            }
            match error.output() {
                Some(Ok(code)) if *code != ExitCode::SUCCESS => *code,
                Some(Ok(_) | Err(_)) | None => ExitCode::FAILURE,
            }
        }
        Ok(Err(cause)) => fail(format_args!("Redis installation: {cause:?}")),
        Err(error) => fail(format_args!("Redis runtime: {:?}", error.cause())),
    };
    if failed { ExitCode::from(2) } else { result }
}

struct Startup<'report> {
    node: cartel_redis::client::Node<0, Bundle<Tcp, Identity, Throughput>>,
    report: &'report mut session::Completion,
}

impl<'report> dope::core::executor::Op<(), ()> for Startup<'report> {
    type Output = Result<
        session::Result<'report, Result<ExitCode, drive::Error>>,
        dope::manifold::BuildError<cartel_redis::client::plan::Error>,
    >;

    fn run<'scope, 'life, 'p, 'd>(
        self,
        _: dope::core::driver::storage::Loan<'life, 'p, 'd, ()>,
        mut stage: session::Session<'scope, 'life, 'd, ()>,
    ) -> Self::Output
    where
        'd: 'p,
        'p: 'life,
        'life: 'scope,
        Self: 'd,
    {
        let Self { node, report } = self;
        let cartel_redis::client::Node {
            config,
            set,
            plan,
            init,
        } = node;
        let parser = cartel_redis::protocol::parser::storage::Storage::try_new(config.parser())
            .map_err(cartel_redis::client::plan::Error::from)
            .map_err(dope::manifold::BuildError::Factory)?;
        let root = cartel_redis::Port::<0>::try_new(config, &parser, &mut stage.driver())
            .map_err(dope::manifold::BuildError::Factory)?;
        let root = std::pin::pin!(root);
        let root = root.as_ref().get_ref();
        let memory = config.memory_bound().ingress;
        let ingress = dope::manifold::client::session::ingress::Plan::local(
            dope::manifold::client::session::ingress::Bytes::from_limit(memory.retained),
            memory.owners,
        );
        let redis_bound = dope::manifold::service::bindings::Bound::bind(root, init);
        let setup = dope::manifold::client::session::Setup::new(redis_bound, ingress);
        let hash = dope::runtime::random::HashState::new(
            &mut stage.driver(),
            dope::manifold::service::health::Domain::for_id(0),
        );
        let host = plan.bind(dope::manifold::network::wire::domain::Local::new(Identity), hash)
            .prepare::<_, _, dope::manifold::service::sync::Replace, _, Bundle<Tcp, Identity, Throughput>, 16>(
                setup, set, &mut stage.driver(),
            )
            .map_err(dope::manifold::BuildError::Create)?;
        Ok::<_, dope::manifold::BuildError<cartel_redis::client::plan::Error>>({
            stage.with_app(report, host, |mut app| probe(app.root_client(), &mut app))
        })
    }
}

fn probe<'app, 's: 'app, 'd: 's, B: ?Sized>(
    redis: Redis<'app, 's, 'd, B>,
    app: &mut impl BlockOn<'d>,
) -> Result<ExitCode, drive::Error> {
    let probe = dope_fiber::fiber!('_ => async move {
        redis.wait_active().await.map_err(Error::Ready)?;
        redis.command::<(), _>(&[b"PING"]).await.map_err(Error::Ping)?;
        let id = {
            let mut conn = redis.connection().await.map_err(Error::Acquire)?;
            conn.command::<u64, _>(&[b"CLIENT", b"ID"]).await.map_err(Error::Identity)?
        };
        let info = redis.command::<Bytes<'app, 'd>, _>(&[b"INFO", b"server"]).await.map_err(Error::Info)?;
        Ok::<_, Error<cartel_redis::Error<'d>, ReplyError<'app, 'd>>>((id, info))
    });
    match app.block_on(probe)? {
        Ok((id, info)) => {
            let text = match str::from_utf8(info.as_ref()) {
                Ok(text) => text,
                Err(error) => return Ok(fail(format_args!("Redis INFO UTF-8: {error}"))),
            };
            let ver = text
                .lines()
                .find(|line| line.starts_with("redis_version:"))
                .unwrap_or("redis_version: unknown");
            Ok(
                match writeln!(io::stdout().lock(), "client_id={id} {ver}") {
                    Ok(()) => ExitCode::SUCCESS,
                    Err(error) => fail(format_args!("Redis probe output: {error}")),
                },
            )
        }
        Err(error) => Ok(fail(format_args!("Redis probe: {:?}", error.diagnostic()))),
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
