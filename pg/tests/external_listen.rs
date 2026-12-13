use crate::common::{
    Probe as _,
    env::Env,
    external::runtime::{self, Limits, try_name},
    port::Empty,
};
use cartel_pg::api::Client;
use dope_fiber::session::Drive as _;
use dope_test::turn;
use std::num::NonZero;

pub mod common;

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn listen_cancel() -> Result<(), runtime::Error> {
    let target = Env::try_load()?.try_target()?;
    let channel = try_name("cartel_cancel_")?;
    Limits::default().try_run::<Empty>("PostgreSQL runtime", target, None, |rt, client| {
        rt.drive(
            (),
            dope_fiber::fiber!('_ => async move {
                client.wait_ready().await?;
                let notify = format!("NOTIFY \"{channel}\"");
                for opening in [true, false] {
                    if opening {
                        assert!(turn::TEST.poll_once(client.listen(&channel)).await.is_none());
                    } else {
                        let guard = client.listen(&channel).await?;
                        assert!(turn::TEST.poll_once(guard.unlisten()).await.is_none());
                    }
                    client.command(&notify).await?;
                    assert!(turn::TEST.poll_once(client.next()).await.is_none());
                }
                Ok(())
            }),
        )?
    })
}

#[test]
#[ignore = "requires CARTEL_PG_TEST and PostgreSQL"]
fn listen_notify_delivery() -> Result<(), runtime::Error> {
    let target = Env::try_load()?.try_target()?;
    let channel = try_name("cartel_notify_\"")?;
    let notify = format!("NOTIFY \"{}\", 'hello world'", channel.replace('"', "\"\""));
    Limits::new(NonZero::<usize>::MIN.saturating_add(1)).try_run::<Empty>(
        "PostgreSQL runtime",
        target,
        None,
        |rt, client| {
            rt.drive(
                (),
                dope_fiber::fiber!('_ => async move {
                    client.wait_ready().await?;
                    let bytes = channel.as_bytes().as_ptr_range();
                    let guard = client.listen(channel).await?;
                    assert_eq!(guard.channel().as_bytes().as_ptr_range(), bytes);
                    client.command(&notify).await?;
                    let notice = Client::from(&guard).next().await?;
                    assert_eq!(notice.channel(), guard.channel());
                    assert_eq!(notice.payload(), "hello world");
                    assert!(notice.pid() > 0);
                    guard.unlisten().await?;
                    Ok(())
                }),
            )?
        },
    )
}
