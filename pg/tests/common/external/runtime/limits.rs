use crate::common::{Runtime, env, external::Tables, port::Empty, topology};
use cartel_pg::{
    api,
    port::{self, ready::RoundRobin},
    schema,
};
use dope::manifold::{network::client::topology::plan::Mode, timing::Throughput};
use dope_fiber::session::Drive as _;
use std::net::SocketAddr;
use std::num::NonZero;

use cartel_pg::port::config;
use o3::base::time::Positive;

use crate::common::external::runtime::{Error, Operation, try_name};
use std::convert::Infallible;

pub struct Limits {
    pub connections: NonZero<usize>,
    pub window: Option<Positive>,
    pub groups: Option<config::Groups>,
}

impl Default for Limits {
    fn default() -> Self {
        Self::new(NonZero::<usize>::MIN)
    }
}

impl Limits {
    pub const fn new(max: NonZero<usize>) -> Self {
        Self {
            connections: max,
            window: None,
            groups: None,
        }
    }

    pub fn try_config<M: Mode>(self) -> Result<config::Config<RoundRobin, M>, Error> {
        let frames = self
            .connections
            .checked_mul(NonZero::<usize>::MIN.saturating_add(15))
            .ok_or(Error::Frames(self.connections))?;
        let caps = config::Capacities {
            connections: self.connections.get(),
            inflight: frames.get(),
            admission_waiters: frames.get(),
            requests: config::Request {
                frames: frames.get(),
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
        };
        let settings = match self.window {
            Some(window) => config::Config::with_window(caps, window),
            None => config::Config::new(caps),
        }
        .map_err(Error::Config)?;
        match self.groups {
            Some(groups) => settings.with_groups(groups).map_err(Error::Config),
            None => Ok(settings),
        }
    }

    pub fn try_database<I: Tables>(
        self,
        f: impl for<'app, 'life, 'port, 'd> FnOnce(
            &mut Runtime<'app, 'life, 'port, 'd, I>,
            api::Client<'app, 'port, 'd, I>,
        ) -> Result<(), Operation>,
    ) -> Result<(), Error> {
        let input = env::Env::try_load()?;
        let name: &str = &try_name("cartel_pg_test_")?;
        let config = input
            .try_database(input.database())?
            .try_schema(name)
            .map_err(Error::Identifier)?;
        let (address, boot) = input.try_target()?;
        let boot = boot.try_schema(name).map_err(Error::Identifier)?;
        Self::default().try_run::<Empty>(
            "PostgreSQL fixture",
            (address, boot),
            None,
            |rt, client| {
                rt.drive(
                    (),
                    dope_fiber::fiber!('_ => async move {
                        client.wait_ready().await?;
                        client.command(&format!("CREATE SCHEMA {name}")).await?;
                        client.migrate(I::SETUP).await
                    }),
                )?
                .map_err(Operation::from)
            },
        )?;
        self.try_run::<I>(
            "PostgreSQL fixture",
            (address, config),
            Some(name),
            |rt, client| {
                rt.drive((), client.wait_ready())??;
                f(rt, client)
            },
        )
    }

    pub fn try_run<I: schema::QuerySet>(
        self,
        context: &str,
        (address, config): (SocketAddr, cartel_pg::Config),
        cleanup: Option<&str>,
        f: impl for<'app, 'life, 'port, 'd> FnOnce(
            &mut Runtime<'app, 'life, 'port, 'd, I>,
            api::Client<'app, 'port, 'd, I>,
        ) -> Result<(), Operation>,
    ) -> Result<(), Error> {
        let settings = self.try_config()?;
        let (body, cleanup) = topology::Scope::<_, Infallible>::default()
            .session::<false, _, _>(
                port::Port::<I>::plan(config, settings),
                address,
                (500, 512_000),
                Throughput,
                move |runtime, _| {
                    let client = runtime.root_client();
                    let body = f(runtime, client);
                    let cleanup =
                        cleanup
                            .filter(|_| !client.is_failed())
                            .map_or(Ok(()), |schema| {
                                runtime.drive(
                                    (),
                                    client.command(&format!(
                                        "DROP SCHEMA IF EXISTS {schema} CASCADE"
                                    )),
                                )??;
                                Ok(())
                            });
                    Ok((body, cleanup))
                },
            )
            .map_err(|error| Error::Session(topology::describe(context, error)))?;
        match body {
            Err(error) => Err(Error::Body(error, cleanup.err().map(Box::new))),
            Ok(()) => cleanup.map_err(Error::Cleanup),
        }
    }
}
