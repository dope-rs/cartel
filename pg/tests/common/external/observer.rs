use cartel_pg::{
    protocol::value::encode::Arguments,
    schema::{self, result},
};
use dope_fiber::{abi::Fiber, task::time::sleep};
use dope_test::fibers;

use crate::common::external::{own, own::Convert as _};

cartel_pg::pg_instance!(pub Observer: Observer);

impl schema::TypedQuery for Observer {
    type Params<'p> = (i32, &'p str, &'p str);
    type Row = bool;
    type Result = result::Rows;
    type Group = Observer;

    const STATEMENT_NAME: &str = "sleeping";
    const SQL: &str = "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND datname::text = $2 AND current_database()::text = $3 AND state = 'active' AND wait_event_type = 'Timeout' AND wait_event = 'PgSleep')";
    const PARAM_OIDS: &[u32] = &[23, 25, 25];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 1;

    fn bind(params: &Self::Params<'_>) -> impl Arguments {
        (&params.0, (params.1, (params.2, ())))
    }
}

impl schema::QueryGroup for Observer {
    type Items = (Self, ());
}

type Observed<'d> = Result<Option<Result<(), own::Error<'d, 1>>>, sleep::Error>;

impl Observer {
    /// Each SELECT ends at Sync, so activity is read in a fresh transaction.
    pub fn observe<'app, 'port: 'app, 'd: 'port, B: ?Sized>(
        client: cartel_pg::api::Client<cartel_pg::api::Context<'app, 'port, 'd, B, Self, 1>>,
        pid: i32,
        main_db: &str,
        observer_db: &str,
    ) -> impl Fiber<'d, Output = Observed<'d>> {
        fibers::TEST.within(dope_fiber::fiber!('d => async move {
            client.status().wait_ready().await.map_err(own::Error::Query)?;
            loop {
                if client.run_one::<Self>((pid, main_db, observer_db)).await.try_own()? {
                    return Ok::<(), own::Error<'d, 1>>(());
                }
            }
        }))
    }
}
