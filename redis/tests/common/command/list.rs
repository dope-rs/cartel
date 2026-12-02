use cartel_redis::client::settings::{self, Builder};
use o3::base::time::Positive;

pub const MEMBERS: &[u8] = b"*2\r\n$8\r\nSMEMBERS\r\n$3\r\nset\r\n";
pub const ENTRIES: &[u8] = b"*2\r\n$7\r\nHGETALL\r\n$4\r\nhash\r\n";
pub const ARRAY: &[u8] = b"*3\r\n$3\r\none\r\n$3\r\ntwo\r\n$5\r\nthree\r\n";

pub const REPLIES: [&[u8]; 2] = [
    b"*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n",
    b"*4\r\n$1\r\nx\r\n$1\r\n3\r\n$1\r\ny\r\n$1\r\n4\r\n",
];

pub fn try_config(inflight: usize) -> Result<settings::Config, settings::Error> {
    Builder::new(settings::Capacities {
        connections: 1,
        admission_waiters: 1,
        inflight,
        request_frame_bytes: 128,
        response_bytes: 128,
        response_values: 8,
        response_frame_bytes: 128,
        response_frame_values: 8,
    })
    .window(Positive::from_millis::<1000>())
    .build()
}
