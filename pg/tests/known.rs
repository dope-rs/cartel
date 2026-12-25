pub mod common;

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

/// reserved words behind which no expression begins, so a name behind them is not looked at
const ENDS: [&str; 37] = [
    "ARRAY",
    "AS",
    "AUTHORIZATION",
    "BINARY",
    "CAST",
    "COLLATION",
    "CONCURRENTLY",
    "CONSTRAINT",
    "CURRENT_CATALOG",
    "CURRENT_DATE",
    "CURRENT_ROLE",
    "CURRENT_SCHEMA",
    "CURRENT_TIME",
    "CURRENT_TIMESTAMP",
    "CURRENT_USER",
    "DEFERRABLE",
    "FALSE",
    "FOREIGN",
    "FREEZE",
    "INITIALLY",
    "INTO",
    "ISNULL",
    "LOCALTIME",
    "LOCALTIMESTAMP",
    "NOTNULL",
    "NULL",
    "PRIMARY",
    "REFERENCES",
    "SESSION_USER",
    "SYSTEM_USER",
    "TABLE",
    "TRUE",
    "UNIQUE",
    "USER",
    "VARIADIC",
    "VERBOSE",
    "WINDOW",
];

/// a name that this server lacks is of another version, and does no harm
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
    let mut more = names.difference(&known).collect::<Vec<_>>();
    more.retain(|name| !LEFT.iter().any(|left| name.starts_with(left)));
    assert!(more.is_empty(), "left out, and nobody says why: {more:?}");

    // a reserved word is no alias, so what stands behind it is called
    let words = server.sql(
        "SELECT upper(word) FROM pg_get_keywords() WHERE catcode IN ('R', 'T') ORDER BY word",
    )?;
    let is_seen = |word: &str| {
        use pg::Stmt;
        let told = Stmt::refusal(&format!("SELECT 1 {word} pay(1)"), None, true);
        told.is_some_and(|told| told.text().starts_with("pay() is no function"))
    };
    let unseen = words
        .lines()
        .filter(|word| !is_seen(word) && !ENDS.contains(word));
    assert_eq!(unseen.collect::<Vec<_>>(), [""; 0]);

    // a type that we name is named as the server does
    let types = server.sql(
        "SELECT oid, typarray, replace(format_type(oid, NULL), ' without time zone', '')
         FROM pg_type WHERE typnamespace = 'pg_catalog'::regnamespace AND typcategory <> 'A'",
    )?;
    let mut count = 0;
    for line in types.lines() {
        use pg::Error;
        let mut parts = line.splitn(3, '|');
        let [wanted, found] = [(); 2].map(|()| parts.next().and_then(|part| part.parse().ok()));
        let (Some(wanted), Some(found), Some(own)) = (wanted, found, parts.next()) else {
            panic!("no type: {line}")
        };
        let (name, column) = ("Q", 1);
        let told = Error::Type {
            name,
            column,
            wanted,
            found,
        }
        .to_string();
        if !told.ends_with(&format!("type {wanted} of this database")) {
            count += 1;
            let many = match found {
                0 => "type 0 of this database".into(),
                _ => format!("{own}[]"),
            };
            assert_eq!(
                told,
                format!("Q column 1 is {many}, the program declares {own}")
            );
        }
    }
    assert_eq!(count, 38);
    Ok(())
}
