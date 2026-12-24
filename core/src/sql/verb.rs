use crate::sql::parse;

/// what a statement does: its first word, and the one behind its WITH
#[derive(Clone, Copy)]
pub struct Verb<'a, const LITE: bool> {
    pub(super) first: &'a [u8],
    pub(super) rest: &'a [u8],
    pub(super) main: &'a [u8],
}

impl<const LITE: bool> Verb<'_, LITE> {
    pub const fn is_among(self, words: &str) -> bool {
        parse::is_among(self.first, words)
    }

    pub const fn is_pair(self, first: &str, second: &str) -> bool {
        let mut rest = self.rest;
        self.is_among(first)
            && matches!(parse::token::<LITE>(&mut rest), Some(word) if parse::is_among(word, second))
    }

    pub const fn is_empty(self) -> bool {
        self.main.is_empty()
    }

    pub const fn is_query(self) -> bool {
        self.main.eq_ignore_ascii_case(b"SELECT")
    }

    pub const fn is_counted(self) -> bool {
        parse::is_dml(self.main) || parse::is_among(self.main, "REPLACE COPY")
    }

    pub const fn is_write(self) -> bool {
        const VERBS: &str = "CREATE ALTER DROP TRUNCATE REFRESH CALL REPLACE REINDEX ANALYZE \
                             VACUUM GRANT REVOKE COMMENT DO COPY CLUSTER SET RESET LOCK NOTIFY \
                             CHECKPOINT DISCARD IMPORT REASSIGN SECURITY";
        if parse::is_dml(self.first) || self.is_among(VERBS) {
            return true;
        }
        let (mut rest, mut prev) = (self.rest, self.first);
        while let Some(key) = parse::token::<LITE>(&mut rest) {
            if !matches!(prev, b".")
                && (parse::is_dml(key) || key.eq_ignore_ascii_case(b"INTO"))
                && !(key.eq_ignore_ascii_case(b"UPDATE") && parse::is_among(prev, "FOR KEY"))
            {
                return true;
            }
            prev = key;
        }
        false
    }

    pub const fn is_control(self) -> bool {
        const WORDS: &str = "BEGIN START COMMIT END ABORT ROLLBACK SAVEPOINT RELEASE PREPARE";
        self.is_among(WORDS) && (LITE || !self.is_pair("COMMIT ROLLBACK", "PREPARED"))
    }

    pub const fn refusal(self) -> Option<&'static str> {
        if self.is_among("SAVEPOINT RELEASE") {
            Some(
                "a savepoint is no query: `let mut point = tx.savepoint().await?`, then `point.release()` or `point.rollback()`",
            )
        } else if self.is_control() {
            Some(
                "a transaction is no query, this one would take in what others write on the same connection: `let mut tx = db.begin().await?`, then `tx.commit()` or `tx.rollback()`",
            )
        } else {
            None
        }
    }
}

impl Verb<'_, false> {
    /// it stays in the connection
    pub const fn is_session(self) -> bool {
        if self.is_among("SET") {
            return !self.is_pair("SET", "LOCAL TRANSACTION CONSTRAINTS");
        }
        if self.is_among("DECLARE") {
            let (mut rest, mut prev) = (self.rest, self.first);
            while let Some(key) = parse::token::<false>(&mut rest) {
                if key.eq_ignore_ascii_case(b"HOLD") {
                    return !prev.eq_ignore_ascii_case(b"WITHOUT");
                }
                prev = key;
            }
        }
        self.is_among("RESET DISCARD DEALLOCATE LISTEN UNLISTEN LOAD")
    }
}
