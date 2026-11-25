use crate::common::{
    self,
    port::{Queries, Reply},
    wire::checked::Database,
};
use cartel_pg::{
    api::{
        Client,
        results::Row,
        traits::{self, Client as _, Status as _},
    },
    port::{self, config, replies::Payload},
    schema::{self, result},
};
use dope::{
    core::driver::{
        route::Id,
        settings::errors::Claim,
    },
    manifold::{
        app::env::{self, Bundle},
        service::{self, health},
        timing::{self, Throughput},
    },
    manifold::network::wire::Identity,
    net::{Transport, tcp::Tcp},
    runtime::executor::session,
};
use dope_fiber::BlockOn as _;
use dope_test::{harness::GUARD, harness::peer::TcpScript, reclaim::Reports};
use std::{marker::PhantomData, net::SocketAddr, pin::Pin, time::Duration};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
pub struct App<'d, C, L> {
    #[pin]
    #[app]
    connector: C,
    #[pin]
    #[manifold]
    listener: L,
    #[dispatcher(state)]
    scope: PhantomData<&'d ()>,
}

impl<'d, C, L> App<'d, C, L> {
    pub fn new(connector: C, listener: L) -> Self {
        Self {
            connector,
            listener,
            scope: PhantomData,
        }
    }

    pub fn connector(self: Pin<&Self>) -> Pin<&C> {
        self.project_ref().connector
    }
}

#[derive(Debug)]
pub enum Error {
    Health(health::Error),
    Claim(Claim),
}

pub fn try_new<I: port::Instance, E>(
    plan: port::Plan<I>,
    address: <E::Transport as Transport>::Addr,
    base: Duration,
    maximum: Duration,
) -> Result<(dope::core::driver::settings::Config, port::Node<I, 0, E>), Error>
where
    E: env::Spec<Wire = Identity>,
    E::Transport: Transport<Addr: Clone>,
{
    let snapshot = service::Snapshot::from_one(
        service::Revision::new(1),
        service::Endpoint::new(address.clone(), address),
    );
    let node = plan.assemble::<E>(snapshot, base, maximum).map_err(Error::Health)?;
    let layout = dope::core::driver::settings::claim::Needs::from_tree(&node)
        .and_then(|needs| needs.resolve::<Throughput>())
        .map_err(Error::Claim)?;
    Ok((layout, node))
}

pub(super) type Host<'port, 'w, 'd, I, Timing = Throughput> =
    port::Host<'port, 'w, 'd, I, 0, Bundle<Tcp, Identity, Throughput, Timing>>;

pub fn run<I: port::Instance + 'static, Timing: timing::Policy + 'static, R>(
    plan: port::Plan<I>,
    address: SocketAddr,
    (base_ms, max_ms): (u64, u64),
    _: Timing,
    scenario: impl for<'app, 'life, 'port, 'w, 'd> FnOnce(
        session::App<'app, 'life, 'd, Host<'port, 'w, 'd, I, Timing>>,
    ) -> R,
) -> R {
    let prepared = try_new::<_, Bundle<Tcp, Identity, Throughput, Timing>>(
        plan,
        address,
        Duration::from_millis(base_ms),
        Duration::from_millis(max_ms),
    )
    .expect("PostgreSQL topology");
    let mut reports = Reports::new(prepared.0, [Id::fixed::<0>()]);
    let mut completion = session::Completion::new();
    let result = dope_test::scope::Driver::new(prepared.0).run(
            (), dope_test::scope::Run::new(|_, mut stage| {
            let node = prepared.1;
            {
                let cartel_pg::port::Node { settings, set, plan } = node;
                let (port, logic, ingress) = settings.prepare(&mut stage.driver())
                    .map_err(dope::manifold::BuildError::Factory)?;
                let port = std::pin::pin!(port);
                let port = port.as_ref().get_ref();
                let pg_bound = dope::manifold::service::bindings::Bound::bind(port, logic);
                let pg_setup = dope::manifold::client::session::Setup::new(pg_bound, ingress);
                let mode = dope::manifold::client::side::Enabled::new(port.cancellations());
                let wire = dope::manifold::network::wire::domain::Local::new(Identity);
                let hash = dope::runtime::random::HashState::new(&mut stage.driver(), dope::manifold::service::health::Domain::for_id(0));
                let pool = plan.bind(wire, hash)
                    .prepare::<_, _, _, dope::manifold::service::sync::Replace, _, Bundle<Tcp, Identity, Throughput, Timing>, 16>(
                        pg_setup, mode, set, &mut stage.driver(),
                    )
                    .map_err(dope::manifold::BuildError::Create)?;
                let host = dope::manifold::app::Host::new(pool);
                Ok::<_, dope::manifold::BuildError<cartel_pg::port::Build>>({
                    stage.with_quiesce(&mut completion, host, GUARD, scenario)
                })
            }
        }),
            |event| reports.push(event),
            |entry| entry.map_err(common::entry_error).expect("PostgreSQL entry"),
        )
        .expect("PostgreSQL installation");
    assert!(
        result.is_ok(),
        "PostgreSQL session: {:?}",
        result.as_ref().err().map(session::Error::cause)
    );
    let result = result.ok().expect("PostgreSQL session");
    let events = reports.events().expect("native PostgreSQL reclamation");
    assert!(events.is_empty(), "unexpected PostgreSQL reclamation: {reports:?}");
    result
}

pub fn startup_driver_error(address: SocketAddr, capacity: config::Capacities) -> Option<cartel_pg::Error> {
    let plan = port::Port::<Queries>::plan(
        Queries::try_config().expect("database config"),
        config::Config::new(capacity).expect("port config"),
    );
    run(plan, address, (1, 1_000), Throughput, |mut runtime| {
        let client = runtime.root_client();
        let ready = client.status().wait_ready();
        match dope_test::fibers::TEST.try_run(&mut runtime, ready).expect("driver") {
            Err(cartel_pg::reply::Error::Driver(reason)) => Some(reason),
            _ => None,
        }
    })
}

pub fn with_row<Q>(
    bytes: &[u8],
    check: impl for<'port, 'd> FnOnce(Row<Payload<'port, 'd>, Q::Row>),
) -> [usize; 4]
where
    Q: schema::TypedQuery<Result = result::Rows>,
    Database: schema::HasGroup<Q::Group>,
    for<'p> Q::Params<'p>: Default,
{
    TcpScript::with(
        |socket| Database::serve_rows(socket, [bytes]),
        |server| {
            let login = cartel_pg::Config::new("user".into(), "password".into(), "database".into())
                .expect("database credentials");
            let config = Database::config().expect("bounded PostgreSQL config");
            let plan = port::Port::<Database>::plan(login, config);
            let counts = run(plan, server.addr(), (1, 1_000), Throughput, |mut app| {
                let client: Client<
                    cartel_pg::api::Context<
                        '_,
                        '_,
                        '_,
                        _,
                        Database,
                    >,
                > = app.root_client();
                app.block_on(client.status().wait_ready())
                    .expect("driver ready")
                    .ok()
                    .expect("PostgreSQL ready");
                dope_test::alloc::Tracker::measure(|| {
                    let row = app
                        .block_on(traits::Query::run_one::<Q>(client, Default::default()))
                        .expect("driver query")
                        .map_err(|error| format!("{:?}", Reply::from(&error)))
                        .expect("query row");
                    check(row)
                }).1
            });
            server
                .finish()
                .expect("script execution")
                .expect("PostgreSQL script");
            counts
        },
    )
    .expect("script listener")
}
