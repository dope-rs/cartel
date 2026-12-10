use crate::common::{Runtime, external::runtime::Operation, topology, wire::checked::Database};
use cartel_pg::port::config::setup::Plan;
use cartel_pg::port::{self, Instance, ready::RoundRobin};
use cartel_pg::{api::Client, port::config, reply};
use dope::core::{BranchError, executor::task::wait};
use dope::{
    core::executor::drive,
    manifold::{network::client::topology::plan::Standard, timing},
};
use o3::base::time::Positive;
use std::net::SocketAddr;
use std::num::NonZero;

#[derive(Debug)]
pub struct Reply<'a, 'd> {
    pub kind: &'a reply::Error<'d>,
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
        Self { kind: error, wake }
    }
}

cartel_pg::pg_database! {
    #[catalog()]
    pub struct Empty;
}

pub struct Queries;

impl Instance for Queries {
    type Queries = Empty;
    type Policy = RoundRobin;
    type Installation = Standard;
}

type Startup = Result<Option<cartel_pg::Error>, drive::Error>;
type PlanError = BranchError<cartel_pg::ConfigError, config::Error>;

pub(crate) fn try_plan<I: Instance>(capacity: config::Capacities) -> Result<Plan<I>, PlanError> {
    plan(config::Config::new(capacity))
}

fn plan<I: Instance>(
    config: Result<config::Config<I::Policy, I::Installation>, config::Error>,
) -> Result<Plan<I>, PlanError> {
    let config = config.map_err(BranchError::Second)?;
    Ok(port::Port::<I>::plan(
        Queries::try_config().map_err(BranchError::First)?,
        config,
    ))
}

impl Queries {
    pub const CAPACITY: config::Capacities = config::Capacities {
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
    };

    pub const ONE_INFLIGHT: config::Capacities = config::Capacities {
        inflight: 1,
        requests: config::Request {
            frames: 1,
            frame_bytes: 128,
        },
        responses: config::Response {
            items: 1,
            bytes: 128,
            ..Self::CAPACITY.responses
        },
        ..Self::CAPACITY
    };

    pub const REPLY_CAPACITY: config::Capacities = config::Capacities {
        responses: config::Response {
            bytes: 2_048,
            frame_bytes: 1_024,
            ..Self::CAPACITY.responses
        },
        ..Self::CAPACITY
    };

    pub const MIN_GROUPS: config::Groups = config::Groups {
        active: NonZero::<usize>::MIN,
        records: NonZero::<usize>::MIN,
        bytes: NonZero::<usize>::MIN,
    };

    pub const GROUPS: config::Groups = config::Groups {
        records: NonZero::<usize>::MIN.saturating_add(2),
        bytes: NonZero::<usize>::MIN.saturating_add(255),
        ..Self::MIN_GROUPS
    };

    pub fn try_config() -> Result<cartel_pg::Config, cartel_pg::ConfigError> {
        cartel_pg::Config::new(
            String::from("user"),
            String::from("password"),
            String::from("database"),
        )
    }

    pub fn try_groups<I: Instance<Queries = Database>>(
        limits: config::Groups,
        window: Positive,
    ) -> Result<Plan<I>, PlanError> {
        let config = config::Config::with_window(
            config::Capacities {
                inflight: 8,
                requests: config::Request {
                    frames: 8,
                    frame_bytes: 1024,
                },
                responses: config::Response {
                    items: 16,
                    bytes: 4096,
                    frame_bytes: 1024,
                },
                ..Self::CAPACITY
            },
            window,
        );
        plan(config.and_then(|config| config.with_groups(limits)))
    }

    #[track_caller]
    pub fn startup(
        address: SocketAddr,
        capacity: config::Capacities,
    ) -> Result<Startup, BranchError<PlanError, topology::Failure>> {
        let plan = try_plan::<Empty>(capacity).map_err(BranchError::First)?;
        topology::try_run(plan, address, (1, 1_000), timing::Throughput, |runtime| {
            let client = runtime.root_client();
            match runtime.drive((), client.wait_ready())? {
                Err(reply::Error::Driver(reason)) => Ok(Some(reason)),
                _ => Ok(None),
            }
        })
        .map_err(BranchError::Second)
    }

    pub fn try_ready<'app, 'port: 'app, 'd: 'port, I: port::Instance + 'port, P: timing::Policy>(
        runtime: &mut Runtime<'app, '_, 'port, 'd, I, P>,
    ) -> Result<Client<'app, 'port, 'd, I>, Operation> {
        let client = runtime.root_client();
        runtime.drive((), client.wait_ready())??;
        Ok(client)
    }
}
