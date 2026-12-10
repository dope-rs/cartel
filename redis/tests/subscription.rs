use cartel_redis::{protocol::parser::frame::Plan, value::Event};
use common::{
    session::held::Socket as _,
    topology::{Prepared, ReplyError},
};
use dope_test::harness::{GUARD, peer::AcceptScript};

pub mod common;

#[test]
fn receives_queued_pushes() -> Result<(), ReplyError> {
    AcceptScript::with(
        |peer| {
            let socket = peer.accept()?;
            socket.read_wait(Some(GUARD))?;
            socket.replies(GUARD, &[
                (b"*2\r\n$5\r\nHELLO\r\n$1\r\n3\r\n", b"%1\r\n+proto\r\n:3\r\n"),
                (b"*2\r\n$9\r\nSUBSCRIBE\r\n$4\r\nfeed\r\n", b">3\r\n+subscribe\r\n$4\r\nfeed\r\n:1\r\n>3\r\n+message\r\n$4\r\nfeed\r\n$1\r\na\r\n>3\r\n+message\r\n$4\r\nfeed\r\n$1\r\nb\r\n"),
            ])?;
            socket.wait_closed()
        },
        |server| {
            let config = Prepared::commands(1).build().map_err(ReplyError::Config)?;
            Prepared::try_new(config, server.addr(), Plan::new().resp3())
                .map_err(ReplyError::Topology)?
                .try_run(|runtime, redis, _| {
                    let conn = runtime.drive((), redis.connection()).expect("drive lease").expect("lease");
                    let mut sub = runtime.drive((), conn.subscribe(b"feed")).expect("drive subscribe").expect("subscribe");
                    for expected in [b"a", b"b"] {
                        let reply = runtime.drive((), sub.recv()).expect("drive push").expect("push");
                        let Event::Array(array) = reply.value() else { panic!("array") };
                        let mut reader = array.reader();
                        assert!(matches!(reader.next_event(), Some(Event::Status(b"message"))));
                        assert!(matches!(reader.next_event(), Some(Event::Bulk(b"feed"))));
                        assert!(matches!(reader.next_event(), Some(Event::Bulk(value)) if value == expected));
                        reader.finish().expect("message");
                    }
                }).map_err(ReplyError::Reclaim)?;
            ReplyError::finish(server)
        },
    )?
}
