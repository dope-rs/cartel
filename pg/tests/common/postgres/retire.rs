use dope::manifold::timing::{Policy, Throughput};
use o3::base::time::Positive;

pub struct ShortIdle;

impl Policy for ShortIdle {
    const CONNECT_DEADLINE: Positive = Throughput::CONNECT_DEADLINE;
    const IDLE_WINDOW: Positive = Positive::from_millis::<250>();
    const SEND_DEADLINE: Positive = Throughput::SEND_DEADLINE;
}

pub const ASYNCHRONOUS_PARTIAL: [(&[u8], &[u8]); 3] = [
    (
        b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05TN\0\0\0\x25SNO",
        b"TICE\0VNOTICE\0C00000\0Mpartial\0\0",
    ),
    (
        b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05TA\0\0\0\x16\0\0\0",
        b"\x07partial\0ready\0",
    ),
    (
        b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05TS\0\0\0\x19cli",
        b"ent_encoding\0UTF8\0",
    ),
];
pub const BEGUN: &[u8] = b"C\0\0\0\x0aBEGIN\0Z\0\0\0\x05T";
pub const TRANSACTION_SELECT: &[u8] = b"C\0\0\0\x0dSELECT 1\0Z\0\0\0\x05T";
pub const COMMITTED: &[u8] = b"C\0\0\0\x0bCOMMIT\0Z\0\0\0\x05I";
pub const ROLLED_BACK: &[u8] = b"C\0\0\0\x0dROLLBACK\0Z\0\0\0\x05I";
