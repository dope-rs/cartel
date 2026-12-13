use cartel_redis::client::settings::{Builder, Bulk, Capacities, Error, Field, MAX_FRAME_CAPACITY};
use dope_fiber::task::wait;
use o3::buffer::pool::LayoutError;

const MINIMUM: Capacities = Capacities {
    connections: 1,
    admission_waiters: 1,
    inflight: 1,
    request_frame_bytes: 1,
    response_bytes: 1,
    response_values: 1,
    response_frame_bytes: 1,
    response_frame_values: 1,
};

const DIRECT: Builder = Builder::new(Capacities {
    connections: 2,
    admission_waiters: 3,
    inflight: 4,
    request_frame_bytes: 6,
    response_bytes: 8,
    response_values: 9,
    response_frame_bytes: 6,
    response_frame_values: 7,
});
const TAPE: Builder = Builder::new(Capacities {
    connections: 2,
    admission_waiters: 2,
    inflight: 2,
    response_bytes: 10,
    response_values: 9,
    response_frame_bytes: 8,
    response_frame_values: 7,
    ..MINIMUM
});
const LARGE: usize = MAX_FRAME_CAPACITY + 1;
const WIDE: Builder = Builder::new(Capacities {
    response_bytes: LARGE,
    response_frame_bytes: LARGE,
    ..MINIMUM
});

#[test]
fn capacities_match() {
    let config = DIRECT.build().expect("direct pool");
    assert_eq!(config.connections(), 2);
    assert_eq!(config.request_pool().slots(), 4);
    assert!(config.waiters() == wait::Capacity::new(3));
    let bound = config.memory_bound();
    assert_eq!((bound.request_bytes, bound.ingress.owners.get()), (24, 6));
    assert_eq!(bound.ingress.active, 2 * 6);
    assert_eq!(bound.parse_tape_bytes, (2 * 6 + 7) * 16);
    let bulk = DIRECT.bulk(Bulk::new(2, 100)).build().expect("bulk pool");
    assert_eq!(bulk.memory_bound().request_bytes, 224);

    let warm = Builder::new(Capacities {
        inflight: 5,
        response_bytes: 32_768,
        response_values: 5,
        response_frame_bytes: 32_768,
        ..MINIMUM
    })
    .build()
    .expect("warm pool");
    assert_eq!(warm.memory_bound().resident_bytes.bytes(), 245_760);
    let parser = TAPE.parser_lanes(1).build().expect("one lane");
    assert_eq!(parser.memory_bound().parse_tape_bytes, (6 + 7) * 16);
    let wide = WIDE.frame_limit::<LARGE>().build().expect("larger frame");
    assert_eq!(wide.memory_bound().ingress.active, LARGE);
}

#[test]
fn invalid_capacity_fails() {
    use Error::{Above, BulkPool, NotGreater, Zero};

    let maximum = u32::MAX as usize;
    let lanes = maximum / 2;
    let waiters = usize::MAX / 4 + 1;
    let egress = Builder::new(Capacities {
        inflight: 257,
        request_frame_bytes: MAX_FRAME_CAPACITY,
        response_bytes: 1024,
        response_values: 257,
        response_frame_bytes: 1024,
        response_frame_values: 257,
        ..MINIMUM
    });
    let parser = Builder::new(Capacities {
        connections: lanes,
        inflight: lanes,
        response_values: maximum,
        response_frame_values: maximum,
        ..MINIMUM
    })
    .parser_lanes(lanes);
    let queue = Builder::new(Capacities {
        admission_waiters: waiters + 1,
        ..MINIMUM
    });
    let empty = Builder::new(Capacities {
        connections: 0,
        ..MINIMUM
    });
    for (builder, field, actual, maximum) in [
        (
            DIRECT.bulk(Bulk::new(1, LARGE)),
            Field::BulkFrame,
            LARGE,
            MAX_FRAME_CAPACITY,
        ),
        (TAPE.parser_lanes(3), Field::ParserLane, 3, 2),
        (
            egress,
            Field::EgressResident,
            257 * MAX_FRAME_CAPACITY,
            maximum,
        ),
        (queue, Field::Waiter, waiters + 1, waiters),
        (WIDE, Field::ResponseFrame, LARGE, MAX_FRAME_CAPACITY),
        (
            parser,
            Field::ParserValue,
            lanes * maximum + maximum,
            maximum,
        ),
    ] {
        assert_eq!(
            builder.build().err(),
            Some(Above {
                field,
                actual,
                maximum
            })
        );
    }
    for (builder, expected) in [
        (empty, Zero(Field::Connection)),
        (TAPE.parser_lanes(0), Zero(Field::ParserLane)),
        (
            DIRECT.bulk(Bulk::new(1, 6)),
            NotGreater {
                field: Field::BulkFrame,
                actual: 6,
                base: 6,
            },
        ),
        (
            DIRECT.bulk(Bulk::new(usize::MAX, 100)),
            BulkPool(LayoutError::SlotsTooWide),
        ),
    ] {
        assert_eq!(builder.build().err(), Some(expected));
    }
}
