use crate::common::topology;
use cartel_pg::{
    api,
    port::{self, ready::RoundRobin},
    reply, schema,
};
use dope::{
    core::{
        client::provider,
        driver::life::creation,
        executor::{drive, session, task::Ready},
    },
    manifold::{self, app::env::Bundle, network::wire::Identity, timing::Throughput},
    net::tcp::Tcp,
};
use dope_test::reclaim::Reports;
use std::num::NonZero;
use std::{convert::Infallible, net::SocketAddr};

use cartel_pg::port::config;
use o3::base::time::Positive;

use crate::common::external::runtime::Error;

pub struct Limits {
    pub connections: NonZero<usize>,
    pub inflight: Option<NonZero<usize>>,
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
            inflight: None,
            window: None,
            groups: None,
        }
    }

    pub fn try_config(self) -> Result<config::Config, Error> {
        let frames = self
            .connections
            .checked_mul(NonZero::<usize>::MIN.saturating_add(15))
            .ok_or(Error::Frames(self.connections))?;
        let caps = config::Capacities {
            connections: self.connections.get(),
            inflight: self.inflight.unwrap_or(frames).get(),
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
}

impl Limits {
    pub fn try_run<I: schema::QuerySet>(
        self,
        address: SocketAddr,
        config: cartel_pg::Config,
        schema: String,
        cleanup: bool,
        f: impl for<'app, 'life, 'port, 'd> FnOnce(
            &mut session::App<
                'app,
                'life,
                'd,
                <port::Port<'d, (I, RoundRobin)> as provider::Bind<
                    'd,
                    port::Prepared<0, Bundle<Tcp, Identity, Throughput>>,
                >>::Root<'port>,
                Reports<1>,
            >,
            api::Client<'app, 'port, 'd, (I, RoundRobin)>,
        ) -> Result<(), drive::Error>,
        check: impl for<'d> Fn(Result<(), reply::Error<'d>>),
        finish: impl for<'error> FnOnce(
            Result<
                Result<
                    Result<
                        (Result<(), drive::Error>, Result<(), drive::Error>),
                        session::Error<(Result<(), drive::Error>, Result<(), drive::Error>)>,
                    >,
                    manifold::BuildError<port::Build>,
                >,
                creation::Cause<'error, &'error Infallible>,
            >,
        ) -> (Result<(), drive::Error>, Result<(), drive::Error>),
    ) -> Result<(), Error> {
        let settings = self.try_config()?;
        let name =
            cartel_pg::Identifier::try_from(&mut schema.clone()).map_err(Error::Identifier)?;
        let (body, cleanup) = topology::try_run(
            port::Port::<I>::plan(config.search_path(name), settings),
            address,
            (500, 512_000),
            Throughput,
            move |runtime| {
                let client = runtime.root_client();
                let body = runtime
                    .drive(Ready::new(()))
                    .and_then(|()| f(runtime, client));
                let cleanup = if cleanup && !client.is_failed() {
                    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                    runtime.drive(dope_fiber::fiber!('_ => async move {
                        check(client.command(&sql).await);
                    }))
                } else {
                    Ok(())
                };
                (body, cleanup)
            },
            finish,
        )
        .map_err(Error::Topology)?;
        match (body, cleanup) {
            (Ok(()), Ok(())) => Ok(()),
            (body, cleanup) => Err(Error::Drive { body, cleanup }),
        }
    }
}
