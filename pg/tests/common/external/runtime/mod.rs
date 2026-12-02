pub mod fixtures;
pub mod limits;
use std::{net::SocketAddr, num::NonZero};

use crate::common::{
    port::Reply,
    topology::{self, Host},
};
use cartel_pg::{api, port, port::config, schema};
use dope::core::executor::task::Ready;
use dope::{
    core::executor::{drive, session},
    manifold::timing::Throughput,
};
use dope_test::reclaim::Reports;
use limits::Limits;

#[derive(Debug)]
pub enum Error {
    Frames(NonZero<usize>),
    Config(config::Error),
    Identifier(cartel_pg::ParseError),
}

pub fn run<I: schema::QuerySet + 'static>(
    address: SocketAddr,
    config: cartel_pg::Config,
    limits: Limits,
    schema: String,
    cleanup: bool,
    f: impl for<'app, 'life, 'port, 'w, 'd> FnOnce(
        &mut session::App<
            'app,
            'life,
            'd,
            Host<'port, 'w, 'd, (I, port::ready::RoundRobin)>,
            Reports<1>,
        >,
        api::Client<'app, 'port, 'd, (I, port::ready::RoundRobin)>,
    ) -> Result<(), drive::Error>,
) -> Result<(), Error> {
    let settings = limits.try_config()?;
    let name = cartel_pg::Identifier::try_from(&mut schema.clone()).map_err(Error::Identifier)?;
    let (body, cleanup) = topology::run(
        port::Port::<I>::plan(config.search_path(name), settings),
        address,
        (500, 512_000),
        Throughput,
        move |runtime| {
            let client = runtime.root_client();
            let body = runtime
                .drive(Ready::new(()))
                .and_then(|()| f(runtime, client));
            let cleanup = if cleanup && !client.is_failed() {
                let prior = &body;
                let sql = format!("DROP SCHEMA IF EXISTS {schema} CASCADE");
                runtime.drive(dope_fiber::fiber!('_ => async move {
                    let result = client.command(&sql).await;
                    assert!(
                        result.is_ok(),
                        "{sql} after {prior:?}: {:?}",
                        result.as_ref().err().map(Reply::from),
                    );
                }))
            } else {
                Ok(())
            };
            (body, cleanup)
        },
    );
    assert!(
        matches!((&body, &cleanup), (Ok(()), Ok(()))),
        "PostgreSQL runtime: {body:?}, cleanup: {cleanup:?}",
    );
    Ok(())
}
