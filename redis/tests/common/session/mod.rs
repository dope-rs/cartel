use crate::common::command::Changed;
use cartel_redis::{
    client::{settings, settings::Builder},
    transaction,
};
use o3::base::time::Positive;
use std::num::NonZero;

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

pub const MULTI: (&[u8], &[u8]) = (b"*1\r\n$5\r\nMULTI\r\n", b"+OK\r\n");

transaction! { pub fn empty() { () } }
transaction! { pub fn five_pings() { (ping(), ping(), ping(), ping(), ping()) } }
transaction! { pub fn read(key: &[u8]) { (get(key),) } }
transaction! { pub fn mixed() { (get(b"a"), incr(b"b"), strlen(b"a"), get(b"c")) } }
transaction! {
    pub fn variadic(pairs: &[(&[u8], &[u8])], keys: &[&[u8]], fields: Changed<'_>) {
        (mset(pairs), mget(keys), hset_iter(b"h", NonZero::<usize>::MIN, fields))
    }
}

pub const TRANSACTION: &[(&[u8], &[u8])] = &[
    MULTI,
    (b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*2\r\n$4\r\nINCR\r\n$1\r\nb\r\n*2\r\n$6\r\nSTRLEN\r\n$1\r\na\r\n*2\r\n$3\r\nGET\r\n$1\r\nc\r\n*1\r\n$4\r\nEXEC\r\n",
     b"+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*4\r\n$1\r\nx\r\n-WRONGTYPE integer\r\n$2\r\n-2\r\n$-1\r\n"),
    MULTI,
    (b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n*1\r\n$4\r\nEXEC\r\n", b"+QUEUED\r\n*-1\r\n"),
    MULTI,
    (b"*1\r\n$7\r\nDISCARD\r\n", b"+OK\r\n"),
    (MULTI.0, b"-NOPERM MULTI\r\n"),
    (held::PING, b"+PONG\r\n"),
];

pub const VARIADIC_ROWS: &[u8] = b"*2\r\n$1\r\nx\r\n$-1\r\n";
pub const VARIADIC: &[(&[u8], &[u8])] = {
    const GET: &[u8] = b"*3\r\n$4\r\nMGET\r\n$1\r\na\r\n$1\r\nb\r\n";
    const SET: &[u8] = b"*5\r\n$4\r\nMSET\r\n$1\r\na\r\n$1\r\nx\r\n$1\r\nb\r\n$1\r\ny\r\n";
    const EXEC: &[u8] = b"*1\r\n$4\r\nEXEC\r\n";
    &[
        (GET, VARIADIC_ROWS),
        MULTI,
        (EXEC, b"*0\r\n"),
        (SET, b"+OK\r\n"),
        MULTI,
        (SET, b""),
        (EXEC, b"+QUEUED\r\n*1\r\n+OK\r\n"),
        MULTI,
        (SET, b""),
        (GET, b""),
        (
            b"*4\r\n$4\r\nHSET\r\n$1\r\nh\r\n$1\r\na\r\n$1\r\nx\r\n",
            b"",
        ),
        (
            EXEC,
            b"+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n*3\r\n*2\r\n-ERR \xff\r\n-ERR later\r\n",
        ),
    ]
};
