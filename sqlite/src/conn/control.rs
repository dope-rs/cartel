use crate::conn::sealed::{db, program};

#[derive(Clone, Copy)]
pub enum Control {
    Begin,
    Immediate,
    Exclusive,
    Commit,
    Rollback,
    Point,
    Back,
    Release,
}

pub(super) struct Controls([program::Program; 8]);

impl Controls {
    /// in the order of `Control`
    pub(super) fn new(db: &db::Db) -> Result<Self, crate::Error> {
        Ok(Self([
            db.prepare("BEGIN")?,
            db.prepare("BEGIN IMMEDIATE")?,
            db.prepare("BEGIN EXCLUSIVE")?,
            db.prepare("COMMIT")?,
            db.prepare("ROLLBACK")?,
            db.prepare("SAVEPOINT p")?,
            db.prepare("ROLLBACK TO p")?,
            db.prepare("RELEASE p")?,
        ]))
    }

    pub(super) fn run(&mut self, what: Control) -> Result<(), crate::Error> {
        self.0[what as usize].run()
    }
}
