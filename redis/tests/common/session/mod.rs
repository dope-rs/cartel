use cartel_redis::client::{settings, settings::Builder};
use o3::base::time::Positive;

pub mod deadline;
pub mod held;
pub mod hello;

pub const CAPACITIES: settings::Capacities = settings::Capacities {
    connections: 1,
    admission_waiters: 2,
    inflight: 2,
    request_frame_bytes: 128,
    response_bytes: 128,
    response_values: 2,
    response_frame_bytes: 128,
    response_frame_values: 2,
};

pub const BASE: Builder = Builder::new(CAPACITIES).window(Positive::from_secs::<1>());

pub const TRANSACTION: &[(&[u8], &[u8])] = &[
    (b"*1\r\n$5\r\nMULTI\r\n", b"+OK\r\n"),
    (b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n*2\r\n$6\r\nSTRLEN\r\n$1\r\na\r\n*2\r\n$3\r\nGET\r\n$1\r\nc\r\n*1\r\n$4\r\nEXEC\r\n",
     b"+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n$1\r\nx\r\n-WRONGTYPE integer\r\n$2\r\n-2\r\n$-1\r\n"),
    (b"*1\r\n$5\r\nMULTI\r\n", b"+OK\r\n"),
    (b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*1\r\n$4\r\nEXEC\r\n", b"+QUEUED\r\n*-1\r\n"),
    (b"*1\r\n$5\r\nMULTI\r\n", b"+OK\r\n"),
    (b"*1\r\n$7\r\nDISCARD\r\n", b"+OK\r\n"),
    (b"*1\r\n$5\r\nMULTI\r\n", b"-NOPERM MULTI\r\n"),
];
