pub mod common;

/// PostgreSQL 18 has them, the server of this test may be older
const NEWER: [&str; 10] = [
    "array_reverse",
    "array_sort",
    "casefold",
    "crc32",
    "crc32c",
    "gamma",
    "lgamma",
    "pg_get_acl",
    "uuidv4",
    "uuidv7",
];

/// so begin the names that `known.txt` leaves out: they stay in the session, run a text as SQL or are the server's own
const LEFT: [&str; 31] = [
    "RI_FKey_",
    "amvalidate",
    "binary_upgrade_",
    "currtid2",
    "cursor_to_xml",
    "event_trigger_in",
    "internal_in",
    "language_handler_in",
    "pg_advisory_lock",
    "pg_advisory_unlock",
    "pg_backup_start",
    "pg_backup_stop",
    "pg_extension_config_dump",
    "pg_isolation_test_session_is_blocked",
    "pg_nextoid",
    "pg_replication_origin_session_",
    "pg_replication_origin_xact_",
    "pg_stat_clear_snapshot",
    "pg_stat_force_next_flush",
    "pg_stop_making_pinned_objects",
    "pg_try_advisory_lock",
    "plpgsql_call_handler",
    "plpgsql_validator",
    "query_to_xml",
    "setseed",
    "suppress_redundant_updates_trigger",
    "trigger_in",
    "ts_rewrite",
    "ts_stat",
    "tsvector_update_trigger",
    "unique_key_recheck",
];

#[test]
fn known() -> Result<(), common::Error> {
    use crate::common::Cluster;
    use std::collections::BTreeSet;
    const KNOWN: &str = include_str!("../src/stmt/known.txt");
    let server = Cluster::start("")?;
    let names = server.sql(
        "SELECT DISTINCT proname FROM pg_proc WHERE pronamespace = 'pg_catalog'::regnamespace
         AND NOT 'internal'::regtype = ANY (proargtypes)",
    )?;
    let names = names.lines().collect::<BTreeSet<_>>();
    let known = KNOWN.lines().collect::<BTreeSet<_>>();
    let mut gone = known.difference(&names).collect::<Vec<_>>();
    gone.retain(|name| !NEWER.contains(name));
    assert!(gone.is_empty(), "no function of this server: {gone:?}");
    let mut more = names.difference(&known).collect::<Vec<_>>();
    more.retain(|name| !LEFT.iter().any(|left| name.starts_with(left)));
    assert!(more.is_empty(), "left out, and nobody says why: {more:?}");
    Ok(())
}
