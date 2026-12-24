use crate::config;
use dope_manifold::log;

static MORE: crate::Error =
    crate::Error::Broken("too many different refusals, the log of the server has them");

/// what a pool has logged of its statements, so that each word is said once
pub(crate) struct Journal {
    causes: cartel_core::Causes<crate::Error>,
    refused: Vec<&'static crate::Error>,
    told: Vec<(&'static str, String)>,
}

impl Journal {
    pub(crate) const fn new() -> Self {
        Self {
            causes: cartel_core::Causes::new(&MORE),
            refused: Vec::new(),
            told: Vec::new(),
        }
    }

    /// what the server says when it refuses a session, or ends it
    pub(crate) fn denied(&mut self, cause: crate::Error) -> crate::Fault {
        crate::Fault::Denied(self.causes.keep(cause))
    }

    pub(crate) fn refuse<L: log::Log>(
        &mut self,
        at: &config::Address,
        cause: crate::Error,
    ) -> &'static crate::Error {
        let cause = self.causes.keep(cause);
        if !self.refused.contains(&cause) {
            L::error(format_args!("{}: {cause}", at.peer));
            self.accept(cause.statement());
            self.refused.push(cause);
        }
        cause
    }

    pub(crate) fn accept(&mut self, name: Option<&str>) {
        self.refused.retain(|last| last.statement() != name);
    }

    pub(crate) fn tell<L: log::Log>(
        &mut self,
        at: &config::Address,
        name: &'static str,
        why: &str,
    ) {
        if !self.told.iter().any(|last| last.0 == name && last.1 == why) {
            L::info(format_args!(
                "{}: {name} asks a second round trip, because {why}",
                at.peer
            ));
            self.told.retain(|last| last.0 != name);
            self.told.push((name, why.into()));
        }
    }
}
