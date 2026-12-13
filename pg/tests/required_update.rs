use cartel_pg::schema::{TypedQuery as _, desc::Count};
use cartel_pg::{
    Error,
    api::ExtractUnit,
    protocol::Reason,
    reply::Error::{Driver, Server},
};
use dope::manifold::timing::Throughput;
use dope_fiber::{
    session::Drive as _,
    task::{Join, Task},
};
use dope_test::{harness::peer::TcpScript, turn};
use std::pin::pin;

use common::{
    Probe as _,
    external::runtime::Operation,
    port::{Queries, try_plan},
    required::{
        Case::{Arity, BadTag, Prefix, Reject, Settle},
        Database, Item, ItemRename,
    },
    topology,
};

pub mod common;

#[test]
fn required_update() -> Result<(), topology::Failure> {
    assert_eq!(ItemRename::N_RESULT_COLS, 0);
    assert_eq!(
        ItemRename::SQL,
        "UPDATE \"items\" AS q0_0 SET \"name\" = $2 WHERE q0_0.\"id\" = $1"
    );
    for case in [
        Prefix(1),
        Prefix(7),
        Arity(-2),
        Arity(1),
        Settle,
        BadTag,
        Reject(b'I'),
        Reject(b'G'),
        Reject(b'T'),
        Reject(b't'),
    ] {
        TcpScript::with(move |socket| case.serve(socket), |server| {
            let plan = try_plan::<Database>(Queries::CAPACITY).expect("capacity");
            topology::try_run(plan, server.addr(), (1, 1_000), Throughput, |rt| {
                match (case, Queries::try_ready(rt)) {
                    (Prefix(_) | Arity(_), Err(Operation::Driver(err))) => assert!(matches!((case, err),
                        (Prefix(1), Error::ParamCount(Count::Truncated { actual: 1 }))
                        | (Prefix(7), Error::DescriptionParameterOidTruncated { index: 1, actual: 1 })
                        | (Arity(-2), Error::ParamCount(Count::Negative { actual: -2 }))
                        | (Arity(1), Error::ParamCount(Count::Mismatch { actual: 1, expected: 2 }))
                    )),
                    (Settle, Ok(client)) => {
                        for late in [false, true] {
                            let first = Item::rename(rt.drive((), client.acquire())??, 1, &String::from("next"));
                            let mut first = pin!(Task::new(first));
                            assert!(rt.drive((), turn::TEST.poll_once(first.as_mut()))?.is_none());
                            assert_eq!(rt.drive((), client.next())??.channel(), "required");
                            assert!(rt.drive((), turn::TEST.poll_once(first.as_mut()))?.is_none());
                            let (first, second) = rt.drive((), Join::new(first.as_mut(), Item::rename(client, 2, "after")))?;
                            if late {
                                assert!(matches!(first, Err(Server(error)) if error.primary().code.as_str() == "23505"));
                            } else {
                                assert!(matches!(first, Err(Driver(Error::NotFound))));
                            }
                            second?;
                        }
                        {
                            let mut task = pin!(Task::new(Item::rename(client, 1, "cancel")));
                            assert!(rt.drive((), turn::TEST.poll_once(task.as_mut()))?.is_none());
                            rt.drive((), client.next())??;
                        }
                        rt.drive((), ItemRename::run::<_, _, _, _, _, ExtractUnit<true>, (), _>(client, (2, "after cancel")))??;
                        rt.drive((), ItemRename::run::<_, _, _, _, _, ExtractUnit, (), _>(client, (1, "optional")))??;
                    }
                    (BadTag | Reject(_), Ok(client)) => assert!(match (case, rt.drive((), Item::rename(client, 1, "bad"))?) {
                        (BadTag, Err(Driver(Error::Protocol(Reason::ControlPayload { tag: b'C', actual })))) => actual.get() == 10,
                        (Reject(tag), Err(Driver(Error::UnexpectedReadyMessage(actual)))) => actual == tag,
                        _ => false,
                    }),
                    (_, Err(error)) => return Err(error),
                    (_, Ok(_)) => unreachable!("params"),
                }
                Ok(())
            })?.expect("required update");
            server.finish()?.map_err(topology::Failure::from)
        }).expect("peer")?;
    }
    Ok(())
}
