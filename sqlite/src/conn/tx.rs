use crate::conn::{control, sealed::db};

/// a connection, its statements before it, and how deep its transaction is: one more for each savepoint
pub(crate) struct Tx {
    controls: control::Controls,
    pub(crate) db: db::Db,
    depth: usize,
}

impl Tx {
    pub(crate) const NONE: usize = 0;
    pub(crate) const WHOLE: usize = 1;

    pub(super) fn new(db: db::Db) -> Result<Self, crate::Error> {
        Ok(Self {
            controls: control::Controls::new(&db)?,
            db,
            depth: Self::NONE,
        })
    }

    pub(crate) fn control(&mut self, what: control::Control) -> Result<(), crate::Error> {
        self.db.clock.begin();
        if let Err(error) = self.controls.run(what) {
            self.look();
            return Err(error);
        }
        self.depth = match what {
            control::Control::Begin | control::Control::Immediate | control::Control::Exclusive => {
                Self::WHOLE
            }
            control::Control::Commit | control::Control::Rollback => Self::NONE,
            control::Control::Point => self.depth + 1,
            control::Control::Back => self.depth,
            control::Control::Release => self.depth - 1,
        };
        Ok(())
    }

    pub(super) const fn is_none(&self) -> bool {
        self.depth == Self::NONE
    }

    /// SQLite may leave a transaction by itself, but only with an error
    pub(super) fn look(&mut self) {
        if self.db.is_auto() {
            self.depth = Self::NONE;
        }
    }

    pub(super) fn rollback(&mut self) -> Result<(), crate::Error> {
        self.control(control::Control::Rollback)
    }

    pub(crate) fn undo(&mut self) -> Result<(), crate::Error> {
        self.enter(Self::NONE)
    }

    pub(crate) fn enter(&mut self, depth: usize) -> Result<(), crate::Error> {
        if self.depth == depth {
            return Ok(());
        }
        self.leave(depth)
    }

    /// what lies deeper goes, and what was lost is told
    #[cold]
    fn leave(&mut self, depth: usize) -> Result<(), crate::Error> {
        if depth == Self::NONE {
            return self.rollback();
        }
        while self.depth > depth {
            self.control(control::Control::Back)?;
            self.control(control::Control::Release)?;
        }
        if self.depth == depth {
            Ok(())
        } else {
            Err(crate::Error::Aborted)
        }
    }

    /// the innermost savepoint goes, or the transaction if there is none
    pub(super) fn lose(&mut self) -> Result<(), crate::Error> {
        self.leave(self.depth.saturating_sub(1))
    }

    pub(crate) fn point(&mut self, depth: usize) -> Result<usize, crate::Error> {
        self.enter(depth)?;
        self.control(control::Control::Point)?;
        Ok(self.depth)
    }

    pub(crate) fn back(&mut self, depth: usize) -> Result<(), crate::Error> {
        if self.depth + 1 == depth {
            return self.point(self.depth).map(drop);
        }
        self.enter(depth)?;
        self.control(control::Control::Back)
    }

    pub(crate) fn release(&mut self, depth: usize) -> Result<(), crate::Error> {
        self.enter(depth)?;
        self.control(control::Control::Release)
    }

    pub(crate) fn failed(&mut self, error: crate::Error) -> crate::Error {
        self.look();
        error.after(self.undo())
    }
}
