use crate::{
    conn::{
        active, home, kind,
        sealed::{db, program},
        tx,
    },
    row::shape,
    stmt::{answer, args, index, owned},
};

/// a statement of the catalog, which is away while it runs
struct Entry {
    program: Option<program::Program>,
    kind: kind::Kind,
}

/// the one connection of a worker, its statements before it: SQLite closes none that has one
pub struct Link {
    entries: Vec<Entry>,
    pub(crate) tx: tx::Tx,
    pub(crate) active: active::Active,
    pub(crate) limits: crate::Limits,
    pub(crate) home: home::Home,
}

impl Link {
    pub(crate) fn new(db: db::Db, limits: crate::Limits) -> Result<Box<Self>, crate::Error> {
        Ok(Box::new(Self {
            entries: Vec::new(),
            tx: tx::Tx::new(db)?,
            active: active::Active::default(),
            limits,
            home: home::Home::default(),
        }))
    }

    pub(crate) fn install(
        &mut self,
        lists: &'static [&'static [crate::Stmt]],
    ) -> Result<(), crate::Error> {
        use cartel_core::Place;
        self.entries.clear();
        self.entries.reserve_exact(Place::count(lists));
        let mut wrong = Vec::new();
        let mut judged: Vec<&crate::Stmt> = Vec::new();
        for &list in lists {
            for stmt in list {
                if let Some(model) = stmt.model
                    && !judged.iter().any(|one| one.is_like(stmt))
                {
                    judged.push(stmt);
                    model.judge(&stmt.columns, &self.tx.db, &mut wrong)?;
                }
                let program = match self.tx.db.prepare(stmt.sql) {
                    Ok(program) => program,
                    Err(error) => {
                        wrong.push(error.refusal(stmt.name, stmt.sql)?);
                        continue;
                    }
                };
                stmt.judge(&program, &mut wrong);
                self.entries.push(Entry {
                    kind: kind::Kind::of(&self.tx.db, stmt)?,
                    program: Some(program),
                });
            }
        }
        if wrong.is_empty() {
            Ok(())
        } else {
            Err(crate::Error::Refused(wrong.into()))
        }
    }

    fn take(&mut self, place: u16) -> Option<(program::Program, kind::Kind)> {
        let entry = self.entries.get_mut(usize::from(place))?;
        Some((entry.program.take()?, entry.kind))
    }

    pub(crate) fn put(&mut self, mut program: program::Program) {
        program.reset();
        if self.active.is_held {
            let pad = &self.tx.db.pad;
            if pad.is_over() {
                program.clear();
            }
            pad.clean();
        }
        if let Some(entry) = self.entries.get_mut(usize::from(self.active.place)) {
            entry.program = Some(program);
        }
    }

    pub(crate) fn start<A: answer::Answer, P: args::Args>(
        &mut self,
        index: index::Index<A>,
        params: &P,
    ) -> Result<Option<program::Stand>, crate::Error> {
        let (place, counts) = (index.at(), index.is_counted());
        let Some((mut program, known)) = self.take(place) else {
            return Err(crate::Error::Index(place));
        };
        self.active = active::Active {
            place,
            is_held: true,
            is_counted: counts,
            rows: self.limits.rows,
            room: self.limits.bytes.into(),
            total: if A::COUNT && !counts {
                self.tx.db.total()
            } else {
                0
            },
        };
        self.tx.db.clock.begin();
        match params.bind(&mut program, &self.tx.db.pad, 1) {
            Ok(is_held) => self.active.is_held = is_held,
            Err(error) => return Err(self.fault(program, error)),
        }
        let stand = match self.land(program.step()) {
            Ok(stand) => stand,
            Err((program, code)) => return self.over(program, code).map(|()| None),
        };
        match known {
            kind::Kind::Plain => {}
            kind::Kind::Single if stand.is_intact() => self.active.rows = active::Active::LAST,
            kind::Kind::Single => {}
            kind::Kind::Star => {
                use crate::value::Cause;
                use std::cmp::Ordering;
                let width = const { <A::Row as shape::Shape>::COLUMNS.count() as i32 };
                match stand.width().cmp(&width) {
                    Ordering::Less => return Err(self.fault(stand.leave(), Cause::Short.into())),
                    Ordering::Equal => {}
                    Ordering::Greater => {
                        return Err(self.fault(stand.leave(), Cause::Left.into()));
                    }
                }
            }
        }
        Ok(Some(stand))
    }

    fn land(&mut self, step: program::Step) -> program::Step {
        use libsqlite3_sys::SQLITE_ROW;
        match step {
            Ok(stand) if self.active.count().is_none() => Err((stand.leave(), SQLITE_ROW)),
            step => step,
        }
    }

    pub(crate) fn rows<A: owned::Owned>(
        &mut self,
        mut stand: program::Stand,
        held: &mut A::Held,
    ) -> Result<Option<program::Stand>, crate::Error> {
        while !self.tx.db.clock.is_late() {
            if let Err(error) = A::row(held, stand.line(&self.active.room)) {
                return Err(self.fault(stand.leave(), error));
            }
            if self.active.rows == active::Active::LAST {
                self.put(stand.leave());
                return Ok(None);
            }
            stand = match self.land(stand.leave().step()) {
                Ok(stand) => stand,
                Err((program, code)) => return self.over(program, code).map(|()| None),
            };
        }
        Ok(Some(stand))
    }

    pub(crate) fn over(
        &mut self,
        program: program::Program,
        code: i32,
    ) -> Result<(), crate::Error> {
        if let Err(error) = program.end(code) {
            return Err(self.fault(program, error));
        }
        self.put(program);
        Ok(())
    }

    pub(crate) fn changed<A: answer::Answer>(&self) -> u64 {
        let is_told =
            A::COUNT && (self.active.is_counted || self.tx.db.total() != self.active.total);
        if is_told {
            self.tx.db.changes() as u64
        } else {
            0
        }
    }

    pub(crate) fn fault(
        &mut self,
        mut program: program::Program,
        error: crate::Error,
    ) -> crate::Error {
        self.tx.look();
        let is_alone = self.tx.is_none();
        let error = match error {
            crate::Error::Database(report) => self.kept(report),
            error => error,
        };
        let is_open = program.is_open();
        if is_open && is_alone {
            program.undo();
        }
        self.put(program);
        if is_open && !is_alone {
            return error.after(self.tx.lose());
        }
        error
    }

    #[cold]
    fn kept(&mut self, report: Box<crate::Report>) -> crate::Error {
        use libsqlite3_sys::SQLITE_CONSTRAINT;
        let kept = if self.active.is_counted && report.code & 255 == SQLITE_CONSTRAINT {
            self.tx.db.changes()
        } else {
            0
        };
        if kept == 0 {
            return crate::Error::Database(report);
        }
        if self.tx.is_none() {
            return crate::Error::Partial(kept, report);
        }
        let end = self.tx.rollback();
        crate::Error::Database(report).after(end)
    }

    pub(crate) fn settle(&self) {
        self.tx.db.clock.settle(self.limits.hold);
    }
}
