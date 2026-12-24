use crate::conn::sealed::db;

/// what the opening knows about the rows of a statement
#[derive(Clone, Copy)]
pub(crate) enum Kind {
    Plain,
    /// gives one row at most, so no second step is made
    Single,
    /// `*` may grow, so its width is looked at in each run
    Star,
}

impl Kind {
    /// a read is `Single` when SQLite's own program of it cannot come to its row twice
    pub(super) fn of(db: &db::Db, stmt: &crate::Stmt) -> Result<Self, crate::Error> {
        const JUMPS: &str = "MustBeInt IsNull NotNull If IfNot Eq Ne Lt Le Gt Ge SeekRowid \
                             NotExists NotFound SeekGE SeekLE IdxGE IdxGT IdxLE IdxLT Rewind Last \
                             DecrJumpZero";
        const PLAIN: &str = "Transaction TableLock OpenRead Variable Integer Int64 Real String8 \
                             Blob Null Copy SCopy Affinity RealAffinity Cast Function PureFunc Add \
                             Subtract Multiply Divide Remainder Concat Not And Or CollSeq \
                             DeferredSeek IdxRowid Rowid Column AggStep AggFinal Count Close Halt \
                             Noop";
        if stmt.is_star {
            return Ok(Self::Star);
        }
        if !stmt.reads {
            return Ok(Self::Plain);
        }
        let mut next = db.prepare(&format!("EXPLAIN {}", stmt.sql))?.next()?;
        let (mut tail, mut rows) = (0, 0);
        while let Some(mut stand) = next {
            use std::cell::Cell;
            let room = Cell::new(32);
            let mut line = stand.line(&room);
            let (at, name) = (line.pop().integer()?, line.pop().text()?);
            line.pop();
            let to = line.pop().integer()?;
            let is_among = |words: &str| words.split_ascii_whitespace().any(|word| word == name);
            match name {
                "Init" if at == 0 => tail = to,
                "ResultRow" => rows += 1,
                "Next" | "Prev" if rows == 0 => {}
                "Goto" if at > tail && to == 1 => {}
                _ if at < to && to < tail && is_among(JUMPS) => {}
                _ if is_among(PLAIN) && (at + 1 != tail || name == "Halt") => {}
                _ => return Ok(Self::Plain),
            }
            next = stand.leave().next()?;
        }
        Ok(if rows == 1 { Self::Single } else { Self::Plain })
    }
}
