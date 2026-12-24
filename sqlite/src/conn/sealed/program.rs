use crate::conn::sealed::{calls, line};
use std::{cell, marker, ptr};

/// a statement that lends no row
#[repr(transparent)]
pub struct Program(ptr::NonNull<libsqlite3_sys::sqlite3_stmt>);

/// a statement that stands on a row
pub(crate) struct Stand(Program);

/// a row, or the statement with SQLite's last word
pub(crate) type Step = Result<Stand, (Program, i32)>;

/// a statement that lives
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(super) struct Live<'p>(
    ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    marker::PhantomData<&'p Program>,
);

/// a statement that nobody reads from meanwhile
#[repr(transparent)]
pub(super) struct Held<'p>(
    ptr::NonNull<libsqlite3_sys::sqlite3_stmt>,
    marker::PhantomData<&'p mut Program>,
);

impl Drop for Program {
    fn drop(&mut self) {
        // SAFETY: the one owner ends its statement, and no loan is left
        unsafe {
            use crate::conn::sealed::calls::sqlite3_finalize;
            sqlite3_finalize(self.held());
        }
    }
}

impl Program {
    const fn live(&self) -> Live<'_> {
        Live(self.0, marker::PhantomData)
    }

    pub(super) const fn held(&mut self) -> Held<'_> {
        Held(self.0, marker::PhantomData)
    }

    pub(crate) fn params(&self) -> usize {
        use crate::conn::sealed::calls::sqlite3_bind_parameter_count;
        sqlite3_bind_parameter_count(self.live()) as usize
    }

    pub(crate) fn columns(&self) -> usize {
        use crate::conn::sealed::calls::sqlite3_column_count;
        sqlite3_column_count(self.live()) as usize
    }

    pub(crate) fn is_read(&self) -> bool {
        use crate::conn::sealed::calls::sqlite3_stmt_readonly;
        sqlite3_stmt_readonly(self.live()) != 0
    }

    #[cold]
    pub(super) fn error(&self, action: crate::Action, code: i32) -> crate::Error {
        use crate::conn::sealed::db::Db;
        Db::fault(calls::sqlite3_db_handle(self.live()), action, code)
    }

    pub(crate) fn step(mut self) -> Step {
        use libsqlite3_sys::SQLITE_ROW;
        match calls::sqlite3_step(self.held()) {
            SQLITE_ROW => Ok(Stand(self)),
            code => Err((self, code)),
        }
    }

    pub(crate) fn end(&self, code: i32) -> Result<(), crate::Error> {
        use libsqlite3_sys::{SQLITE_DONE, SQLITE_ROW};
        match code {
            SQLITE_DONE => Ok(()),
            SQLITE_ROW => Err(crate::Error::Rows),
            code => Err(self.error(crate::Action::Step, code)),
        }
    }

    pub(crate) fn next(self) -> Result<Option<Stand>, crate::Error> {
        match self.step() {
            Ok(stand) => Ok(Some(stand)),
            Err((program, code)) => program.end(code).map(|()| None),
        }
    }

    pub(crate) fn run(&mut self) -> Result<(), crate::Error> {
        let code = calls::sqlite3_step(self.held());
        let end = self.end(code);
        self.reset();
        end
    }

    /// a write that has not come to its end
    pub(crate) fn is_open(&self) -> bool {
        use crate::conn::sealed::calls::sqlite3_stmt_busy;
        sqlite3_stmt_busy(self.live()) != 0 && !self.is_read()
    }

    pub(crate) fn undo(&mut self) {
        use crate::conn::sealed::calls::sqlite3_interrupt;
        sqlite3_interrupt(calls::sqlite3_db_handle(self.live()));
        calls::sqlite3_step(self.held());
    }

    pub(crate) fn reset(&mut self) {
        use crate::conn::sealed::calls::sqlite3_reset;
        sqlite3_reset(self.held());
    }

    /// what SQLite has copied of the arguments goes
    pub(crate) fn clear(&mut self) {
        self.reset();
        // SAFETY: after a reset no row is left that points to the values
        unsafe {
            use crate::conn::sealed::calls::sqlite3_clear_bindings;
            sqlite3_clear_bindings(self.held());
        }
    }
}

impl Stand {
    /// on to the next row in its place, which is empty when no row is taken
    pub(crate) fn next<E>(place: &mut Option<(E, Self)>, more: bool) -> Option<(E, Program, i32)> {
        use libsqlite3_sys::SQLITE_ROW;
        let code = calls::sqlite3_step(place.as_mut()?.1.0.held());
        if code == SQLITE_ROW && more {
            return None;
        }
        let (link, stand) = place.take()?;
        Some((link, stand.0, code))
    }

    /// SQLite has not prepared it anew since the opening judged it
    pub(crate) fn is_intact(&self) -> bool {
        use crate::conn::sealed::calls::{Counter, sqlite3_stmt_status};
        sqlite3_stmt_status(self.0.live(), Counter::Prepares, 0) == 0
    }

    pub(crate) fn width(&self) -> i32 {
        use crate::conn::sealed::calls::sqlite3_data_count;
        sqlite3_data_count(self.0.live())
    }

    pub(crate) const fn line<'l>(&'l mut self, room: &'l cell::Cell<u32>) -> line::Line<'l> {
        line::Line::new(self.0.live(), room)
    }

    pub(crate) fn leave(self) -> Program {
        self.0
    }
}
