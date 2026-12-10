use cartel_pg::port::{self, config, ready::RoundRobin};
use dope::{
    core::{driver::route::table::conn, io::transfer},
    manifold::{client::side, network::client::topology::plan::Standard},
};
use o3::{base::time::Positive, buffer::pool::LayoutError};
use std::num::NonZero;

use crate::common::port::Queries;

pub mod common;

#[test]
fn validates_capacities() {
    let build = <config::Config>::new;
    let plain = config::Config::<RoundRobin, Standard>::new;
    let valid = config::Capacities {
        connections: 2,
        inflight: 3,
        admission_waiters: 5,
        requests: config::Request {
            frames: 4,
            frame_bytes: 1024,
        },
        responses: config::Response {
            items: 8,
            bytes: 4096,
            frame_bytes: 1024,
        },
        notifications: config::Notification {
            items: 7,
            bytes: 2048,
        },
    };
    fn rejects(caps: config::Capacities, expected: config::Error) {
        assert_eq!(<config::Config>::new(caps).err(), Some(expected));
    }

    let mut caps = valid;
    caps.connections = 0;
    assert!(matches!(build(caps),
        Err(config::Error::Connections(config::Connection::Primary(primary)))
            if conn::Capacity::try_from(caps.connections) == Err(primary)
    ));
    caps.connections = 0x0080_0000;
    let primary = conn::Capacity::try_from(caps.connections).expect("valid primary");
    let sides = <side::Capacity>::try_new(primary)
        .err()
        .expect("side capacity");
    rejects(
        caps,
        config::Error::Connections(config::Connection::Side(sides)),
    );
    caps.inflight = caps.connections;
    caps.requests.frames = caps.connections;
    caps.responses.items = caps.connections;
    caps.responses.frame_bytes = 5;
    assert_eq!(
        plain(caps).expect("primary slots").socket_limit(),
        caps.connections
    );

    let mut caps = valid;
    caps.inflight = 1;
    rejects(
        caps,
        config::Error::Inflight {
            actual: 1,
            minimum: 2,
            maximum: 4,
        },
    );

    let mut caps = valid;
    caps.admission_waiters = 0;
    rejects(caps, config::Error::AdmissionWaitersZero);

    let mut caps = valid;
    caps.requests.frames = 2;
    rejects(
        caps,
        config::Error::Inflight {
            actual: 3,
            minimum: 2,
            maximum: 2,
        },
    );

    let mut caps = valid;
    caps.responses.items = 2;
    rejects(
        caps,
        config::Error::ResponseItems {
            actual: 2,
            minimum: 3,
            maximum: u32::MAX as usize,
        },
    );

    let mut caps = valid;
    caps.responses.bytes = 0;
    rejects(caps, config::Error::ResponseBytesZero);

    let mut caps = valid;
    caps.responses.frame_bytes = 4097;
    rejects(
        caps,
        config::Error::ResponseFrameExceedsLaneCapacity {
            frame_bytes: 4097,
            payload_bytes: 4092,
            available_payload_bytes: 3072,
        },
    );
    caps.responses.frame_bytes = 4102;
    rejects(
        caps,
        config::Error::ResponseFrameExceedsCapacity {
            frame_bytes: 4102,
            payload_bytes: 4097,
            available_payload_bytes: 4096,
        },
    );

    let mut caps = valid;
    caps.notifications.items = 0;
    rejects(caps, config::Error::NotificationItemsZero);
    let mut caps = valid;
    caps.notifications.bytes = 0;
    rejects(caps, config::Error::NotificationBytesZero);
    caps.notifications.bytes = usize::MAX;
    assert!(matches!(build(caps), Err(config::Error::Memory(_))));
    let maximum = transfer::MAX_BYTES;
    let boundary = config::Capacities {
        connections: 1,
        inflight: 1,
        requests: config::Request {
            frames: 1,
            frame_bytes: maximum,
        },
        responses: config::Response {
            items: 1,
            bytes: maximum,
            frame_bytes: maximum,
        },
        ..valid
    };
    assert!(build(boundary).is_ok());
    for (base, request, response) in [(valid, 0, 4), (boundary, maximum + 1, maximum + 1)] {
        let mut caps = base;
        caps.requests.frame_bytes = request;
        rejects(
            caps,
            config::Error::RequestFrameBytes {
                actual: request,
                maximum,
            },
        );
        let mut caps = base;
        caps.responses.frame_bytes = response;
        rejects(
            caps,
            config::Error::ResponseFrameBytes {
                actual: response,
                minimum: 5,
                maximum,
            },
        );
    }
    let config = build(valid).expect("valid port config");
    assert!(config.capacities() == valid);
    let memory = config.memory_bound();
    assert_eq!(config.socket_limit(), 4);
    assert_eq!(memory.request_bytes, 10240);
    assert_eq!(memory.cancel_bytes, 32);
    let standard = plain(valid).expect("primary only");
    let bound = *standard.memory_bound();
    let plan = port::Port::<Queries>::plan(Queries::try_config().expect("credentials"), standard);
    let standard = plan.config();
    assert!(standard.capacities() == valid);
    assert!(*standard.memory_bound() == bound);
    assert_eq!(standard.socket_limit(), 2);
    assert_eq!(standard.memory_bound().cancel_bytes, 0);
    assert_eq!(
        standard.memory_bound().total_bytes.bytes() + 32,
        memory.total_bytes.bytes()
    );
    assert_eq!(memory.response_bytes, 4096);
    assert_eq!(memory.ingress.active, 2048);
    assert_eq!(memory.ingress.owners.get(), 17);
    assert_eq!(memory.resident_bytes.bytes(), 42_024);
    assert_eq!(memory.notification_bytes, 2048);
    assert_eq!(memory.diagnostic_bytes, 1024);
    assert_eq!(memory.total_bytes.bytes(), 53_608);
    let empty = build(config::Capacities {
        responses: config::Response {
            frame_bytes: 5,
            ..valid.responses
        },
        ..valid
    })
    .expect("empty response payload");
    assert_eq!(empty.memory_bound().ingress.retained.bytes(), 10_290);
    let window = Positive::from_millis::<17>();
    assert!(
        <config::Config>::with_window(valid, window).is_ok(),
        "timed port config"
    );

    let one = NonZero::<usize>::MIN;
    let large = config::Groups {
        active: one.saturating_add(1),
        records: one.saturating_add(5),
        bytes: one.saturating_add(3071),
    };
    let small = Queries::MIN_GROUPS;
    let bytes = NonZero::<usize>::MAX;
    for (active, error) in [
        (
            large.active,
            config::Error::GroupBytesOverflow {
                groups: large.active,
                bytes,
            },
        ),
        (one, config::Error::GroupPool(LayoutError::CapacityTooLarge)),
    ] {
        let limits = config::Groups {
            active,
            bytes,
            ..small
        };
        assert_eq!(config.clone().with_groups(limits).err(), Some(error));
    }
    let initial = config.clone().with_groups(large).expect("large groups");
    let replaced = initial.with_groups(small).expect("replace groups");
    let direct = config.with_groups(small).expect("small groups");
    assert_eq!(replaced.groups(), Some(small));
    assert!(replaced.capacities() == valid);
    assert!(replaced.memory_bound() == direct.memory_bound());
}
