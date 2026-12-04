use crate::common::topology::{self, Error};
use cartel_pg::port::{self, ready::RoundRobin};
use cartel_pg::{port::config, reply, schema};
use dope::core::executor::task::wait;
use dope::{
    core::{
        driver::life::creation,
        executor::{drive, session},
    },
    manifold::{self, timing::Throughput},
};
use std::num::NonZero;
use std::{convert::Infallible, net::SocketAddr};

#[derive(Debug)]
pub struct Reply<'a, 'd> {
    pub kind: reply::Kind<'a, 'd>,
    pub wake: Option<(NonZero<u32>, u32)>,
}

impl<'a, 'd> From<&'a reply::Error<'d>> for Reply<'a, 'd> {
    fn from(error: &'a reply::Error<'d>) -> Self {
        let wake = match error {
            reply::Error::Wait(error) | reply::Error::Admission { error, .. } => match error {
                wait::Error::QueueFull { wake, .. } | wait::Error::SlotFull(wake) => {
                    Some((wake.key().slot(), wake.key().generation().get()))
                }
                wait::Error::Foreign => None,
            },
            _ => None,
        };
        Self {
            kind: error.kind(),
            wake,
        }
    }
}

pub struct Queries;

impl schema::QuerySet for Queries {
    type Groups = ();
    const PREPARE: schema::Prepare<Self> = schema::Prepare::fixed::<
        { schema::Prepare::<Self>::size() },
        { schema::Prepare::<Self>::QUERIES },
    >();
}

impl Queries {
    pub fn try_config() -> Result<cartel_pg::Config, cartel_pg::ConfigError> {
        cartel_pg::Config::new(
            String::from("user"),
            String::from("password"),
            String::from("database"),
        )
    }

    pub fn try_cancel() -> Result<config::Config, config::Error> {
        config::Config::new(Self::capacity())
    }

    pub fn capacity() -> config::Capacities {
        config::Capacities {
            connections: 1,
            inflight: 2,
            admission_waiters: 2,
            requests: config::Request {
                frames: 2,
                frame_bytes: 512,
            },
            responses: config::Response {
                items: 2,
                bytes: 256,
                frame_bytes: 128,
            },
            notifications: config::Notification {
                items: 1,
                bytes: 128,
            },
        }
    }

    pub fn try_groups(
        records: NonZero<usize>,
        bytes: NonZero<usize>,
    ) -> Result<config::Config, config::Error> {
        let config = config::Config::new(config::Capacities {
            connections: 1,
            inflight: 8,
            admission_waiters: 2,
            requests: config::Request {
                frames: 8,
                frame_bytes: 1024,
            },
            responses: config::Response {
                items: 16,
                bytes: 4096,
                frame_bytes: 1024,
            },
            notifications: config::Notification {
                items: 1,
                bytes: 128,
            },
        })?;
        config.with_groups(config::Groups {
            active: NonZero::<usize>::MIN,
            records,
            bytes,
        })
    }

    pub fn try_reply() -> Result<config::Config, config::Error> {
        config::Config::new(config::Capacities {
            connections: 1,
            inflight: 2,
            admission_waiters: 2,
            requests: config::Request {
                frames: 2,
                frame_bytes: 512,
            },
            responses: config::Response {
                items: 2,
                bytes: 2_048,
                frame_bytes: 1_024,
            },
            notifications: config::Notification {
                items: 1,
                bytes: 128,
            },
        })
    }
}

impl Queries {
    pub fn startup<T>(
        address: SocketAddr,
        capacity: config::Capacities,
        finish: impl for<'error> FnOnce(
            Result<
                Result<
                    Result<
                        Result<Option<cartel_pg::Error>, drive::Error>,
                        session::Error<Result<Option<cartel_pg::Error>, drive::Error>>,
                    >,
                    manifold::BuildError<port::Build>,
                >,
                creation::Cause<'error, &'error Infallible>,
            >,
        ) -> T,
    ) -> Result<T, Error> {
        let plan = port::Port::<Queries>::plan(
            Queries::try_config().map_err(Error::Credentials)?,
            config::Config::<RoundRobin>::new(capacity).map_err(Error::Config)?,
        );
        topology::try_run(
            plan,
            address,
            (1, 1_000),
            Throughput,
            |runtime| {
                let client = runtime.root_client();
                match runtime.drive(client.wait_ready())? {
                    Err(reply::Error::Driver(reason)) => Ok(Some(reason)),
                    _ => Ok(None),
                }
            },
            finish,
        )
    }
}
