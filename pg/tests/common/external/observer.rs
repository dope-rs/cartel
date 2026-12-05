use cartel_pg::{
    api::{self, results},
    port::ready::RoundRobin,
    protocol::value::encode::{Arguments, Parameters},
    schema::{self, result},
};
use dope::core::executor::task::{Fiber, time::sleep};
use dope_test::fibers;
use o3::buffer::pool;

use crate::common::external::{own, own::Convert as _};

pub struct Observer;

impl schema::QuerySet for Observer {
    type Groups = (Observer, ());
    const PREPARE: schema::Prepare<'_, Self> = schema::Prepare::fixed::<
        { schema::Prepare::<Self>::size() },
        { schema::Prepare::<Self>::QUERIES },
    >();
}

impl schema::TypedQuery for Observer {
    type Wire<'d> = pool::Span;
    type Params<'p> = (i32, &'p str, &'p str);
    type Row = bool;
    type Result = result::Rows;

    const STATEMENT_NAME: &str = "sleeping";
    const SQL: &str = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND datname::text = $2 AND current_database()::text = $3 AND state = 'active' AND wait_event_type = 'Timeout' AND wait_event = 'PgSleep')";
    const PARAM_OIDS: &[u32] = &[23, 25, 25];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 1;
}

impl<'p> Parameters<Observer> for (i32, &'p str, &'p str) {
    fn bind(params: &Self) -> impl Arguments {
        (&params.0, (params.1, (params.2, ())))
    }
}

impl schema::QueryGroup for Observer {
    type Items = (Self, ());
}

type Observed<'d> = Result<Option<Result<(), own::Error<'d, 1>>>, sleep::Error>;

impl Observer {
    /// Each SELECT ends at Sync, so activity is read in a fresh transaction.
    pub fn observe<'app, 'port: 'app, 'd: 'port>(
        client: api::Client<'app, 'port, 'd, (Self, RoundRobin), 1>,
        pid: i32,
        main_db: &str,
        audit_db: &str,
    ) -> impl Fiber<'d, Output = Observed<'d>> {
        fibers::TEST.within(dope_fiber::fiber!('d => async move {
            client.wait_ready().await.map_err(own::Error::Query)?;
            loop {
                if client
                    .run_first::<Self, _, _, results::Row<'port, 'd, bool>>((pid, main_db, audit_db))
                    .await
                    .try_own()?
                {
                    return Ok::<(), own::Error<'d, 1>>(());
                }
            }
        }))
    }
}
