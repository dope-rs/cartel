use crate::common::{Runtime, topology};
use cartel_pg::{
    api,
    port::{self, ready::RoundRobin},
    schema,
};
use dope::{core::executor::task::Ready, manifold::timing::Throughput};
use std::net::SocketAddr;
use std::num::NonZero;

use cartel_pg::port::config;
use o3::base::time::Positive;

use crate::common::external::{
    Failure,
    runtime::{Drive, Error, Operation},
};
use std::convert::identity;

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
            &mut Runtime<'app, 'life, 'port, 'd, (I, RoundRobin)>,
            api::Client<'app, 'port, 'd, (I, RoundRobin)>,
        ) -> Result<(), Operation>,
    ) -> Result<(), Failure> {
        let settings = self.try_config().map_err(Failure::build)?;
        let name = cartel_pg::Identifier::try_from(&mut schema.clone())
            .map_err(|error| Failure::build(Error::Identifier(error)))?;
        topology::try_session::<false, _, _, _, _, _>(
            port::Port::<I>::plan(config.search_path(name), settings),
            address,
            (500, 512_000),
            Throughput,
            move |runtime| {
                let client = runtime.root_client();
                let body = runtime
                    .drive(Ready::new(()))
                    .map_err(Operation::Drive)
                    .and_then(|()| f(runtime, client));
                let cleanup = if cleanup && !client.is_failed() {
                    let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                    runtime
                        .drive(dope_fiber::fiber!('_ => async move {
                            client.command(&sql).await.map_err(Operation::from)
                        }))
                        .map_err(Operation::Drive)
                        .and_then(identity)
                } else {
                    Ok(())
                };
                match (body, cleanup) {
                    (Ok(()), Ok(())) => Ok(()),
                    (body, cleanup) => Err(Drive { body, cleanup }),
                }
            },
        )
    }
}
