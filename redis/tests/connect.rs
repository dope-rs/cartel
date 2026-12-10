use cartel_redis::client::{
    self, settings,
    settings::{Builder, Bulk},
};
use dope::core::executor::task::wait;

#[test]
fn capacities_match() {
    let cap = settings::Capacities {
        connections: 2,
        admission_waiters: 3,
        inflight: 4,
        request_frame_bytes: 6,
        response_bytes: 8,
        response_values: 9,
        response_frame_bytes: 6,
        response_frame_values: 7,
    };
    let config = Builder::new(cap).build().expect("valid Redis capacities");
    assert_eq!(config.connections(), 2);
    assert!(config.waiters() == wait::Capacity::new(3));
    assert_eq!(config.inflight(), 4);
    assert_eq!(config.max_frame().get(), 6);
    assert_eq!(config.frame_values().get(), 7);
    assert_eq!(config.memory_bound().request_bytes, 24);
    assert_eq!(
        config.memory_bound().ingress.owners.get(),
        cap.connections + cap.inflight
    );
    let bulk = Builder::new(cap)
        .bulk(Bulk::new(2, 100))
        .build()
        .expect("valid Redis bulk capacities");
    assert_eq!(bulk.memory_bound().request_bytes, 224);

    assert!(matches!(
        client::settings::Builder::new(cap)
            .bulk(client::settings::Bulk::new(1, 6))
            .build(),
        Err(client::settings::Error::NotGreater {
            field: client::settings::Field::BulkFrame,
            actual: 6,
            base: 6,
        })
    ));
    assert!(matches!(
        client::settings::Builder::new(cap)
            .bulk(client::settings::Bulk::new(
                1,
                client::settings::MAX_FRAME_CAPACITY + 1,
            ))
            .build(),
        Err(client::settings::Error::Above {
            field: client::settings::Field::BulkFrame,
            actual,
            maximum: client::settings::MAX_FRAME_CAPACITY,
        }) if actual == client::settings::MAX_FRAME_CAPACITY + 1
    ));
    assert!(matches!(
        client::settings::Builder::new(cap)
            .bulk(client::settings::Bulk::new(usize::MAX, 100))
            .build(),
        Err(client::settings::Error::BulkPool(
            o3::buffer::pool::LayoutError::SlotsTooLarge,
        ))
    ));
}

#[test]
fn staging_counts_warm_pool() {
    let cap = settings::Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight: 5,
        request_frame_bytes: 1,
        response_bytes: 32_768,
        response_values: 5,
        response_frame_bytes: 32_768,
        response_frame_values: 1,
    };
    let config = Builder::new(cap).build().expect("valid staging capacity");
    assert_eq!(config.memory_bound().resident_bytes.bytes(), 245_760);
}

#[test]
fn parser_tape_bound() {
    let cap = settings::Capacities {
        connections: 2,
        admission_waiters: 2,
        inflight: 2,
        request_frame_bytes: 1,
        response_bytes: 10,
        response_values: 9,
        response_frame_bytes: 8,
        response_frame_values: 7,
    };
    let config = Builder::new(cap).parser_lanes(1).build();
    let config = config.expect("one parser lane must be valid");
    assert_eq!(config.memory_bound().parse_tape_bytes, (6 + 7) * 16);
    assert!(matches!(
        client::settings::Builder::new(cap).parser_lanes(0).build(),
        Err(client::settings::Error::Zero(
            client::settings::Field::ParserLane,
        ))
    ));
    assert!(matches!(
        client::settings::Builder::new(cap).parser_lanes(3).build(),
        Err(client::settings::Error::Above {
            field: client::settings::Field::ParserLane,
            actual: 3,
            maximum: 2,
        })
    ));
}

#[test]
fn egress_credit_bounds() {
    let overflow = Builder::new(settings::Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight: 257,
        request_frame_bytes: settings::MAX_FRAME_CAPACITY,
        response_bytes: 1024,
        response_values: 257,
        response_frame_bytes: 1024,
        response_frame_values: 257,
    })
    .build();
    let cause = overflow.err();
    assert!(
        matches!(
            cause,
            Some(client::settings::Error::Above {
                field: client::settings::Field::EgressResident,
                ..
            })
        ),
        "{cause:?}"
    );
}

#[test]
fn invalid_capacity_fails() {
    let minimum = settings::Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight: 1,
        request_frame_bytes: 1,
        response_bytes: 1,
        response_values: 1,
        response_frame_bytes: 1,
        response_frame_values: 1,
    };
    assert!(matches!(
        Builder::new(settings::Capacities {
            admission_waiters: usize::MAX / 4 + 2,
            ..minimum
        }).build(),
        Err(settings::Error::Above {
            field: settings::Field::Waiter,
            actual,
            maximum,
        }) if actual == usize::MAX / 4 + 2 && maximum == usize::MAX / 4 + 1
    ));
    assert!(matches!(
        Builder::new(settings::Capacities {
            connections: 0,
            ..minimum
        })
        .build(),
        Err(settings::Error::Zero(settings::Field::Connection))
    ));
    const LARGE: usize = settings::MAX_FRAME_CAPACITY + 1;
    let large = settings::Capacities {
        response_bytes: LARGE,
        response_frame_bytes: LARGE,
        ..minimum
    };
    assert!(matches!(
        Builder::new(large).build(),
        Err(settings::Error::Above {
            field: settings::Field::ResponseFrame,
            actual,
            maximum: settings::MAX_FRAME_CAPACITY,
        }) if actual == LARGE
    ));
    let config = Builder::new(large)
        .frame_limit::<LARGE>()
        .build()
        .expect("larger frame");
    assert_eq!(config.max_frame().get(), LARGE);
    let maximum = u32::MAX as usize;
    let lanes = maximum / 2;
    let result = Builder::new(settings::Capacities {
        connections: lanes,
        inflight: lanes,
        response_values: maximum,
        response_frame_values: maximum,
        ..minimum
    })
    .parser_lanes(lanes)
    .build();
    assert_eq!(
        result.err(),
        Some(settings::Error::Above {
            field: settings::Field::ParserValue,
            actual: lanes * maximum + maximum,
            maximum,
        })
    );
}
