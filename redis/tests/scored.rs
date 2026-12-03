use cartel_redis::{
    protocol::parser::frame::raw::{self, Groups},
    value,
    value::reply,
};
use common::{
    command::{list, scored::*},
    topology,
};
use dope_test::harness::peer::TcpScript;
use std::time::Duration;

pub mod common;

#[test]
fn scored_reply_contracts() {
    for case in [
        Scored::Valid,
        Scored::Odd,
        Scored::Member,
        Scored::Score,
        Scored::ScoreEncoding,
        Scored::Text,
    ] {
        let config = list::try_config(1).expect("valid redis configuration");
        let reply = case.reply();
        TcpScript::with(
            move |socket| {
                (socket.read_wait(Some(Duration::from_secs(1)))).expect("read timeout");
                let mut request = [0_u8; REQUEST.len()];
                (socket.read_exact(&mut request)).expect("ZREVRANGE request");
                assert_eq!(request, REQUEST);
                (socket.write_all(reply)).expect("ZREVRANGE response");
            },
            |server| {
                let addr = server.addr();

                {
                    let reports = topology::Prepared::try_from((
                        config,
                        addr,
                    ))
                        .expect("Redis topology")
                        .run(
                            |runtime| {
                                let redis = runtime.root_client();

                                assert!(matches!(runtime.drive(redis.wait_active()), Ok(Ok(()))));
                                let result = runtime
                                    .drive(redis.range::<Groups<'_, '_, '_, 2, raw::Scored>, _>(
                                        b"ZREVRANGE",
                                        &[b"WITHSCORES"],
                                        b"board",
                                        0,
                                        -1,
                                    ))
                                    .expect("drive scored reply");
                                match case {
                                    Scored::Valid => {
                                        let values = result
                                            .map_err(|error| format!("{:?}", error.diagnostic()))
                                            .expect("valid scored reply");
                                        let mut iter = values.iter();
                                        assert_eq!(iter.size_hint(), (2, Some(2)));
                                        assert_eq!(iter.next(), Some((&b"alice"[..], 42.5)));
                                        assert_eq!(iter.size_hint(), (1, Some(1)));
                                        assert_eq!(iter.next(), Some((&b"bob"[..], -7.0)));
                                        assert_eq!(iter.size_hint(), (0, Some(0)));
                                        assert_eq!(iter.next(), None);
                                        assert_eq!(iter.size_hint(), (0, Some(0)));
                                        assert_eq!(iter.next(), None);
                                        assert_eq!(iter.size_hint(), (0, Some(0)));
                                        drop(iter);
                                        let text = values
                                            .try_text()
                                            .map_err(|error| error.into_parts().1)
                                            .expect("valid member text");
                                        assert!(text.iter().eq([("alice", 42.5), ("bob", -7.0)]));
                                    },
                                    Scored::Odd => {
                                        assert!(matches!(
                                            result,
                                            Err(reply::Failure::Decode(
                                                value::reply::Decode::ArrayMultiple {
                                                    width: 2,
                                                    actual: 3,
                                                }
                                            ))
                                        ));
                                    },
                                    Scored::Member => {
                                        let error = result.err().expect("status member was accepted");
                                        assert!(
                                            matches!(&error,
                                                reply::Failure::Decode(value::reply::Decode::Expected {
                                                    expected: value::reply::Expectation::Bulk,
                                                    actual: value::reply::Actual::Status(bytes),
                                                }) if bytes.as_ref() == b"alice"
                                            ),
                                            "wrong member failure"
                                        );
                                    },
                                    Scored::Score => {
                                        let error = result.err().expect("invalid score was accepted");
                                        assert_eq!(error.kind(), reply::Kind::Number);
                                        assert!(
                                            matches!(&error,
                                                reply::Failure::Number(value::reply::Number::Float {
                                                    value: bytes,
                                                    cause: reply::Float::Parse {
                                                        error,
                                                        cause: Some(value::reply::Invalid::Byte {
                                                            offset: 0,
                                                            actual: b'x',
                                                        }),
                                                    },
                                                }) if bytes.as_ref() == b"x.y"
                                                    && *error == "x.y".parse::<f64>().err().expect("invalid float")
                                            ),
                                            "wrong score failure"
                                        );
                                    },
                                    Scored::ScoreEncoding => {
                                        assert!(matches!(
                                            result,
                                            Err(reply::Failure::Number(reply::Number::Float {
                                                value,
                                                cause: reply::Float::Invalid(reply::Invalid::Byte { offset: 1, actual: 0xff }),
                                            })) if value.as_ref() == b"+\xff"
                                        ));
                                    },
                                    Scored::Text => {
                                        let values = result
                                            .map_err(|error| format!("{:?}", error.diagnostic()))
                                            .expect("valid binary scored reply");
                                        let before = values.iter().nth(1).expect("second member").0.as_ptr();
                                        let (values, (index, error)) = values.try_text().err().expect("invalid member text").into_parts();
                                        assert_eq!(index, 1);
                                        assert_eq!(error.valid_up_to(), 0);
                                        let mut iter = values.iter();
                                        assert_eq!(iter.next(), Some((&b"alice"[..], 42.5)));
                                        let (member, score) = iter.next().expect("unchanged invalid member");
                                        assert_eq!((member, score), (&b"\xff"[..], -7.0));
                                        assert_eq!(member.as_ptr(), before);
                                    },
                                }
                            },
                            |native| native.expect("native runtime").expect("Redis build").expect("Redis session"),
                        );
                    reports.events().expect("valid reclaim observations");
                };
                assert!(server.finish().is_ok(), "finish Redis peer");
            },
        )
        .expect("spawn Redis peer");
    }
}
