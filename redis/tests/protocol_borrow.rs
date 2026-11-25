use cartel_redis::value::{self, source::Reader as _};
use cartel_redis::{protocol, protocol::parser::capacity, protocol::parser::storage::Storage};
use common::{protocol::config, protocol::new_codec, protocol::try_with_budget};
use o3::buffer::{hold, storage::Shared};

pub mod common;

#[test]
fn pairs_frames() {
    let first = Shared::try_copy(b"$3\r\none\r\n").expect("first input");
    let second = Shared::try_copy(b"$3\r\ntwo\r\n").expect("second input");
    let one = first[4..].as_ptr();
    let two = second[4..].as_ptr();
    let store =
        Storage::try_new(capacity::Capacity::try_new(2, 1, 2).expect("capacity")).expect("storage");
    let codec = new_codec(config(16, 1).expect("limits"), &store);
    let mut first = codec.decoder(first);
    let mut second = codec.decoder(second);
    try_with_budget(0, |budget| {
        let Ok(protocol::Decoded::Frame(first_frame, _first_lane)) = first.read(&budget, hold::Policy::share()) else { panic!("first frame") };
        let Ok(protocol::Decoded::Frame(second_frame, _second_lane)) = second.read(&budget, hold::Policy::share()) else { panic!("second frame") };
        let mut left = first_frame.reader();
        let mut right = second_frame.reader();
        assert!(matches!(left.next_event(), Some(value::Event::Bulk(bytes)) if bytes == b"one" && bytes.as_ptr() == one));
        assert!(matches!(right.next_event(), Some(value::Event::Bulk(bytes)) if bytes == b"two" && bytes.as_ptr() == two));
        assert!(first.source().is_empty() && second.source().is_empty());
    }).expect("budget");
}

#[test]
fn borrows_small_frame() {
    let mut input = vec![0; 256 * 1024];
    input[..10].copy_from_slice(b"+OK\r\n:17\r\n");
    common::protocol::assert_borrowed_frame(&input, 5);
}

#[test]
fn borrows_large_frame() {
    let body = 80 * 1024;
    let prefix = format!("${body}\r\n");
    let len = prefix.len() + body + 2;
    let mut input = vec![0; 256 * 1024];
    input[..prefix.len()].copy_from_slice(prefix.as_bytes());
    input[prefix.len()..prefix.len() + body].fill(b'x');
    input[len - 2..len].copy_from_slice(b"\r\n");
    input[len..len + 5].copy_from_slice(b":17\r\n");
    common::protocol::assert_borrowed_frame(&input, len);
}
