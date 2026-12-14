use crate::common::{Probe as _, postgres};
use crate::common::{Runtime, external::runtime::Operation, topology, wire::checked::Database};
use cartel_pg::port::config::setup::Plan;
use cartel_pg::port::{self, Instance};
use cartel_pg::{api::Client, port::config, reply, schema::QuerySet};
use dope::core::BranchError;
use dope::{
    core::driver::schedule::clock::timer::{Alarm, Timer},
    manifold::timing,
};
use dope_fiber::{
    session::Drive,
    task::{Fiber, wait},
};
use dope_test::{harness::peer, turn};
use o3::base::time::Positive;
use std::iter;
use std::num::NonZero;

#[derive(Debug)]
pub struct Reply<'a, 'd, const ID: u8> {
    pub kind: reply::Kind<'a, 'd, ID>,
    pub wake: Option<(NonZero<u32>, u32)>,
}

impl<'a, 'd, const ID: u8> From<&'a reply::Error<'d, ID>> for Reply<'a, 'd, ID> {
    fn from(error: &'a reply::Error<'d, ID>) -> Self {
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

cartel_pg::pg_database! {
    #[catalog()]
    pub struct Empty;
}

pub struct Queries;

type PlanError = BranchError<cartel_pg::ConfigError, config::Error>;

pub(crate) fn try_plan<I: Instance>(cap: config::Capacities) -> Result<Plan<I>, PlanError> {
    try_window(cap, config::DEFAULT_OPERATION_WINDOW)
}

pub(crate) fn try_window<I: Instance>(
    cap: config::Capacities,
    win: Positive,
) -> Result<Plan<I>, PlanError> {
    plan(config::Config::with_window(cap, win))
}

#[track_caller]
pub(crate) fn assert_pending<'d>(rt: &mut impl Drive<'d>, query: impl Fiber<'d>) {
    let poll = rt.drive((), turn::TEST.poll_once(query));
    assert!(
        matches!(poll, Ok(None)),
        "one poll: {:?}",
        poll.map(|out| out.is_none())
    );
}

pub(crate) fn try_drive<'d, T>(
    rt: &mut impl Drive<'d>,
    query: impl Fiber<'d, Output = Result<T, reply::Error<'d>>>,
) -> Result<T, Operation> {
    Ok(rt.drive((), query)??)
}

fn plan<I: Instance>(
    cfg: Result<config::Config<I::Policy, I::Installation>, config::Error>,
) -> Result<Plan<I>, PlanError> {
    let cfg = cfg.map_err(BranchError::Second)?;
    Ok(port::Port::<I>::plan(
        Queries::try_config().map_err(BranchError::First)?,
        cfg,
    ))
}

impl Queries {
    pub fn alarms(timer: Timer<'_>) -> Vec<Alarm<'_>> {
        iter::from_fn(|| timer.try_alarm().ok()).collect()
    }

    pub const CAPACITY: config::Capacities = Self::slots(1, 2);

    pub const fn slots(peers: usize, inflight: usize) -> config::Capacities {
        config::Capacities {
            connections: peers,
            inflight,
            admission_waiters: 2,
            requests: config::Request {
                frames: inflight,
                frame_bytes: 512,
            },
            responses: config::Response {
                items: inflight,
                bytes: 256,
                frame_bytes: 128,
            },
            notifications: config::Notification {
                items: 1,
                bytes: 128,
            },
        }
    }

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
        cartel_pg::Config::try_new(
            String::from("user"),
            String::from("password"),
            String::from("database"),
        )
    }

    pub fn try_groups<I: Instance<Queries = Database>>(
        limits: config::Groups,
        win: Positive,
    ) -> Result<Plan<I>, PlanError> {
        let cfg = config::Config::with_window(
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
            win,
        );
        plan(cfg.and_then(|cfg| cfg.with_groups(limits)))
    }

    pub fn startup<Q: QuerySet>(
        server: peer::Script<'_, Result<(), postgres::Error>, peer::TcpScript>,
        plan: Plan<Q>,
    ) -> Result<Result<(), Operation>, topology::Failure> {
        let address = server.addr();
        let result = topology::try_run(plan, address, (1, 1_000), timing::Throughput, |rt| {
            Self::try_ready(rt).map(drop)
        })?;
        server.finish()??;
        Ok(result)
    }

    pub fn try_ready<'app, 'port: 'app, 'd: 'port, I: port::Instance + 'port, P: timing::Policy>(
        rt: &mut Runtime<'app, '_, 'port, 'd, I, P>,
    ) -> Result<Client<'app, 'port, 'd, I>, Operation> {
        let client = rt.root_client();
        try_drive(rt, client.wait_ready())?;
        Ok(client)
    }
}
