cartel_pg::pg_database! {
    #[catalog]
    pub struct Pg;

    impl Pg {
        /// Each SELECT ends at Sync, so activity is read in a fresh transaction.
        #[query(value)]
        pub fn waits(pid: i32, main_db: &str, audit_db: &str, sql: &str) -> bool {
            (
                "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_stat_activity WHERE pid = $1 AND datname::text = $2 AND current_database()::text = $3 AND usename = current_user AND query = $4 AND state = 'active' AND wait_event_type = 'Timeout' AND wait_event = 'PgSleep')",
                (pid, main_db, audit_db, sql),
            )
        }

        #[query(value)]
        pub fn cancel_backend(pid: i32) -> bool {
            ("SELECT pg_catalog.pg_cancel_backend($1)", (pid,))
        }
    }
}
