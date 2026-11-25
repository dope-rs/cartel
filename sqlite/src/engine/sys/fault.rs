use crate::sys;
use cartel_core::deadline;

#[derive(Clone, Copy)]
pub(crate) struct Fault {
    action: sys::Action,
    code: sys::Code,
    kind: Kind,
}

#[derive(Clone, Copy)]
#[repr(u8)]
enum Kind {
    Sqlite,
    Busy,
    Locked,
    Interrupt,
    Limited,
    Transaction,
    Aborted,
}

pub(crate) enum Failure {
    Native(Fault),
    Final(crate::Error),
}

impl From<crate::Error> for Failure {
    fn from(error: crate::Error) -> Self {
        Self::Final(error)
    }
}

impl From<Fault> for Failure {
    fn from(fault: Fault) -> Self {
        Self::Native(fault)
    }
}

impl Failure {
    pub(crate) fn charged(self, work: &crate::api::work::Work) -> Self {
        match self {
            Self::Native(fault) => Self::Native(fault.charged(work)),
            error => error,
        }
    }

    pub(crate) fn finish(self) -> crate::Error {
        match self {
            Self::Native(fault) => fault.error(),
            Self::Final(error) => error,
        }
    }
}

impl Fault {
    pub(crate) const fn new(action: sys::Action, code: sys::Code) -> Self {
        let kind = match code.primary() {
            libsqlite3_sys::SQLITE_BUSY => Kind::Busy,
            libsqlite3_sys::SQLITE_LOCKED => Kind::Locked,
            libsqlite3_sys::SQLITE_INTERRUPT => Kind::Interrupt,
            _ => Kind::Sqlite,
        };
        Self { action, code, kind }
    }

    pub(crate) const fn abort(mut self) -> Self {
        self.kind = Kind::Aborted;
        self
    }

    pub(crate) const fn transaction(mut self) -> Self {
        self.kind = Kind::Transaction;
        self
    }

    pub(crate) const fn is_aborted(self) -> bool {
        matches!(self.kind, Kind::Aborted)
    }

    pub(crate) const fn is_busy(self) -> bool {
        matches!(self.kind, Kind::Busy)
    }

    pub(crate) fn charged(mut self, work: &crate::api::work::Work) -> Self {
        if matches!(self.kind, Kind::Interrupt) && !work.available() {
            self.kind = Kind::Limited;
        }
        self
    }

    /// Finalization reports the last step error again after destroying its statement.
    pub(super) fn is_repeated(&self, error: &Failure) -> bool {
        match error {
            Failure::Native(fault) => {
                fault.action == sys::Action::Step && fault.code == self.code
            }
            _ => false,
        }
    }

    pub(crate) const fn error(self) -> crate::Error {
        let Self { action, code, kind } = self;
        match kind {
            Kind::Sqlite | Kind::Interrupt => crate::Error::Sqlite { action, code },
            Kind::Busy => self.busy(),
            Kind::Locked => crate::Error::Locked { action, code },
            Kind::Limited => crate::Error::WorkLimit { action, code },
            Kind::Transaction => crate::Error::TransactionBusy { action, code },
            Kind::Aborted => crate::Error::TransactionAborted { action, code },
        }
    }

    pub(crate) const fn busy(self) -> crate::Error {
        crate::Error::Busy {
            action: self.action,
            code: self.code,
        }
    }

    pub(crate) const fn timeout(self) -> crate::Error {
        crate::Error::RequestTimeout {
            elapsed: deadline::Elapsed::new(deadline::RequestPhase::Contention),
            action: self.action,
            code: self.code,
        }
    }
}

const _: () = {
    assert!(size_of::<Fault>() <= size_of::<usize>());
    assert!(size_of::<Option<Fault>>() <= size_of::<usize>());
};
