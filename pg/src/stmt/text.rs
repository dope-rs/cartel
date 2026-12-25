use crate::sql;

#[derive(Clone, Copy)]
pub(crate) struct Text<'a>(pub(crate) &'a str);

/// locks that stay in the connection
const LOCKS: &str = "pg_advisory_lock pg_advisory_lock_shared pg_try_advisory_lock \
                     pg_try_advisory_lock_shared pg_advisory_unlock pg_advisory_unlock_shared \
                     pg_advisory_unlock_all";
/// functions that mean something only within a transaction
const LOCAL: &str = "pg_advisory_xact_lock pg_advisory_xact_lock_shared \
                     pg_try_advisory_xact_lock pg_try_advisory_xact_lock_shared currval lastval \
                     lo_open lo_close lo_lseek lo_lseek64 loread lowrite lo_tell lo_tell64 \
                     lo_truncate lo_truncate64 pg_export_snapshot";
/// functions of PostgreSQL that write, or that others notice
pub(super) const ACTS: &str = "setval pg_notify set_config lo_close lo_creat lo_create lo_export \
                    lo_from_bytea lo_import lo_lseek lo_lseek64 lo_open lo_put lo_tell lo_tell64 \
                    lo_truncate lo_truncate64 lo_unlink loread lowrite pg_advisory_xact_lock \
                    pg_advisory_xact_lock_shared pg_try_advisory_xact_lock \
                    pg_try_advisory_xact_lock_shared pg_cancel_backend pg_terminate_backend \
                    pg_reload_conf pg_rotate_logfile pg_switch_wal pg_create_restore_point \
                    pg_promote pg_wal_replay_pause pg_wal_replay_resume \
                    pg_log_backend_memory_contexts pg_log_standby_snapshot \
                    pg_logical_emit_message pg_import_system_collations pg_export_snapshot \
                    pg_copy_logical_replication_slot pg_copy_physical_replication_slot \
                    pg_create_logical_replication_slot pg_create_physical_replication_slot \
                    pg_drop_replication_slot pg_replication_slot_advance \
                    pg_sync_replication_slots pg_logical_slot_get_binary_changes \
                    pg_logical_slot_get_changes pg_replication_origin_advance \
                    pg_replication_origin_create pg_replication_origin_drop \
                    pg_clear_attribute_stats pg_clear_relation_stats pg_restore_attribute_stats \
                    pg_restore_relation_stats pg_stat_reset pg_stat_reset_backend_stats \
                    pg_stat_reset_replication_slot pg_stat_reset_shared \
                    pg_stat_reset_single_function_counters pg_stat_reset_single_table_counters \
                    pg_stat_reset_slru pg_stat_reset_subscription_stats brin_desummarize_range \
                    brin_summarize_new_values brin_summarize_range gin_clean_pending_list";

/// functions of PostgreSQL that give a set
pub(super) const SETS: &str = "aclexplode generate_series generate_subscripts json_array_elements \
                    json_array_elements_text json_each json_each_text json_object_keys \
                    json_populate_recordset json_to_recordset jsonb_array_elements \
                    jsonb_array_elements_text jsonb_each jsonb_each_text jsonb_object_keys \
                    jsonb_path_query jsonb_path_query_tz jsonb_populate_recordset \
                    jsonb_to_recordset pg_available_extension_versions pg_available_extensions \
                    pg_available_wal_summaries pg_config pg_cursor pg_event_trigger_ddl_commands \
                    pg_event_trigger_dropped_objects pg_extension_update_paths pg_get_aios \
                    pg_get_backend_memory_contexts pg_get_catalog_foreign_keys pg_get_keywords \
                    pg_get_loaded_modules pg_get_multixact_members pg_get_publication_tables \
                    pg_get_replication_slots pg_get_shmem_allocations \
                    pg_get_shmem_allocations_numa pg_get_wait_events pg_get_wal_resource_managers \
                    pg_hba_file_rules pg_ident_file_mappings pg_listening_channels pg_lock_status \
                    pg_logical_slot_get_binary_changes pg_logical_slot_get_changes \
                    pg_logical_slot_peek_binary_changes pg_logical_slot_peek_changes \
                    pg_ls_archive_statusdir pg_ls_dir pg_ls_logdir pg_ls_logicalmapdir \
                    pg_ls_logicalsnapdir pg_ls_replslotdir pg_ls_summariesdir pg_ls_tmpdir \
                    pg_ls_waldir pg_mcv_list_items pg_options_to_table pg_partition_ancestors \
                    pg_partition_tree pg_prepared_statement pg_prepared_xact \
                    pg_show_all_file_settings pg_show_all_settings \
                    pg_show_replication_origin_status pg_snapshot_xip pg_stat_get_activity \
                    pg_stat_get_backend_idset pg_stat_get_backend_io pg_stat_get_io \
                    pg_stat_get_progress_info pg_stat_get_recovery_prefetch pg_stat_get_slru \
                    pg_stat_get_subscription pg_stat_get_wal_senders pg_tablespace_databases \
                    pg_timezone_abbrevs pg_timezone_abbrevs_abbrevs pg_timezone_abbrevs_zone \
                    pg_timezone_names pg_wal_summary_contents regexp_matches \
                    regexp_split_to_table string_to_table ts_debug ts_parse ts_token_type \
                    txid_snapshot_xip unnest";

/// words of the grammar that stand before `(`, and never name a function
pub(super) const WORDS: &str = "all and any array as between case cast character coalesce current_time \
                                current_timestamp decimal default distinct else except exists float for from \
                                greatest group grouping having in intersect json json_array json_arrayagg \
                                json_exists json_objectagg json_query json_scalar json_serialize json_table \
                                json_value lateral least limit localtime localtimestamp national nchar not \
                                nullif offset on only or precision returning row select some then to treat \
                                trim union using values when where with xmlattributes xmlconcat xmlelement \
                                xmlforest xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable";

/// words of the grammar that stand before `(` too, and that a function may be named by: a login asks for these
const GRAMMAR: &str = "by\ncube\nescape\nfilter\nilike\nis\njoin\nmaterialized\nof\noperator\nover\nrollup\n\
                       rows\nset\nsets\nvarying\nwithin\nzone\n";

/// functions of 17 and 18, without those that stay in the session, run a text as SQL or are the server's own
///
/// ```sql
/// SELECT DISTINCT proname FROM pg_proc WHERE pronamespace = 'pg_catalog'::regnamespace
///     AND NOT 'internal'::regtype = ANY (proargtypes)
/// ```
const KNOWN: &str = include_str!("known.txt");

const _: () = assert!(
    is_sorted(KNOWN) && is_sorted(GRAMMAR),
    "the names are searched in the order of their bytes"
);

const fn is_sorted(names: &str) -> bool {
    let names = names.as_bytes();
    let (mut last, mut next, mut at) = (0, 0, 0);
    while next + at < names.len() {
        if names[last + at] == names[next + at] && names[next + at] != b'\n' {
            at += 1;
            continue;
        }
        if last != next && names[last + at] >= names[next + at] {
            return false;
        }
        last = next;
        while names[next] != b'\n' {
            next += 1;
        }
        next += 1;
        at = 0;
    }
    true
}

impl<'a> Text<'a> {
    const fn foreign(self) -> Option<&'a str> {
        let mut called = sql::Words::<false>(self.0).called();
        while let Some(call) = called.next(WORDS) {
            if !call.is_known(KNOWN) && !call.is_known(GRAMMAR) {
                return Some(call.text);
            }
        }
        None
    }

    pub(super) const fn is_write(self) -> bool {
        let words = sql::Words::<false>(self.0);
        words.verb().is_write() || words.has_call(ACTS)
    }

    pub(super) const fn refusal(
        self,
        calls: Option<crate::Calls>,
        gives: bool,
    ) -> Option<sql::Told> {
        use crate::{sql::GIVES, stmt::look::Names};
        if let Some(why) = self.session() {
            return Some(sql::Told::of(&[why]));
        }
        let words = sql::Words::<false>(self.0);
        let verb = words.verb();
        let acts = words.has_call(ACTS);
        let writes = acts || verb.is_write();
        let why = match (self.foreign(), calls) {
            (_, Some(crate::Calls::Write)) if writes => {
                "this SQL writes by itself, remove `#[write]`"
            }
            (_, Some(crate::Calls::Read)) if writes => "this SQL writes, remove `#[read]`",
            (None, Some(_)) if Names::of(self.0).is_empty() => {
                "this SQL calls no function that can be one of yours, remove `#[read]` or `#[write]`"
            }
            (Some(name), None) if !writes => {
                return Some(sql::Told::of(&[
                    name,
                    "() is no function that we know: `#[write]` above this query if it changes anything, `#[read]` if it only reads",
                ]));
            }
            (None, None) if !writes && Names::of(self.0).all().is_none() => {
                "it calls more functions than a login asks for: `#[read]` above this query if it only reads, `#[write]` if it changes anything"
            }
            _ if gives
                || acts
                || verb.is_write() && !verb.is_query()
                || matches!(calls, Some(crate::Calls::Write)) =>
            {
                return None;
            }
            _ => GIVES,
        };
        Some(sql::Told::of(&[why]))
    }

    const fn is_temp(self) -> bool {
        const TEMP: &str = "TEMP TEMPORARY";
        let words = sql::Words::<false>(self.0);
        words
            .verb()
            .is_pair("CREATE", "TEMP TEMPORARY LOCAL GLOBAL")
            || words.has_pair("INTO", TEMP)
    }

    const fn is_dropped(self) -> bool {
        sql::Words::<false>(self.0).has_pair("COMMIT", "DROP")
    }

    const fn session(self) -> Option<&'static str> {
        let words = sql::Words::<false>(self.0);
        let verb = words.verb();
        Some(if verb.is_pair("PREPARE", "TRANSACTION") {
            "PREPARE TRANSACTION ends a transaction that `tx` still believes to be open, two-phase commit is not offered"
        } else if verb.is_among("PREPARE EXECUTE DEALLOCATE") {
            "every query of a model is prepared on each connection by itself: write the statement as a query and run it"
        } else if let Some(why) = verb.refusal() {
            why
        } else if verb.is_among("LISTEN UNLISTEN") {
            "LISTEN is no query: the service takes a `pg::Listen`, and `news.listen(\"orders\").await?` gives the listener"
        } else if verb.is_among("COPY") && words.has_any("STDIN STDOUT") {
            "COPY with STDIN or STDOUT leaves the protocol of queries: `INSERT INTO t SELECT * FROM unnest($1, $2)` writes many rows at once, a `Stream<T>` reads them"
        } else if words.has_call(LOCKS) {
            "this lock stays in the connection after you, and its unlock may meet another connection: `pg_advisory_xact_lock` within `db.begin()` ends with the transaction"
        } else if !words.is_local() {
            "this stays in the connection and meets who uses it after you: `set_config(name, value, true)` within `db.begin()`"
        } else if self.is_temp() && !self.is_dropped() {
            use crate::sql::TEMP;
            TEMP
        } else if verb.is_session() {
            "this stays in the connection and meets who uses it after you: `SET LOCAL` within `db.begin()`, or `application_name` and `search_path` in the URL"
        } else {
            return None;
        })
    }

    pub(super) const fn is_local(self) -> bool {
        let words = sql::Words::<false>(self.0);
        words.verb().is_among("SET LOCK DECLARE FETCH MOVE CLOSE")
            || words.has_call(LOCAL)
            || words.has_call("set_config")
            || self.is_temp()
    }

    pub(crate) const fn admits(self) {
        let words = sql::Words::<false>(self.0);
        assert!(
            !words.is_locked(),
            "the lock of FOR UPDATE ends with this statement: run it in a transaction, `run(&tx)`"
        );
        assert!(
            !self.is_local(),
            "this means something only within a transaction: `let mut tx = db.begin().await?`, then `run(&tx)`"
        );
    }
}
