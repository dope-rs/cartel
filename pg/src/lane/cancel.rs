use crate::lane;
use dope::{timer, wake};
use dope_manifold::{desk, keep};

/// how long the first question under way has had no answer
pub(super) enum Slow {
    Not,
    Soon(timer::Due),
    /// the pool knows, nobody is put behind it
    Late(timer::Due),
    /// our cancel is on its way; the question may have ended meanwhile
    Asked {
        ended: bool,
    },
    /// the server has the cancel, this is the last wait
    Told(timer::Due),
}

pub(super) struct Cancel {
    pub(super) slow: Slow,
    /// so many of the questions under way may have been hit by our cancel
    pub(super) met: usize,
}

impl Cancel {
    pub(super) const fn moved(&mut self) {
        if !matches!(self.slow, Slow::Asked { .. }) {
            self.slow = Slow::Not;
        }
    }

    /// None: the server did not take the cancel
    #[cold]
    pub(super) fn answered<'d, S: crate::Catalog, J>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        work: &mut desk::Wait<'d, lane::Pg<S>, J>,
        (ended, open): (bool, usize),
        now: timer::Tick,
    ) -> Option<Slow> {
        let dope_manifold::desk::Look::Done(answer, busy) = work.look(desk) else {
            return Some(Slow::Asked { ended });
        };
        let is_told = answer.is_ok();
        busy.end();
        self.met = open;
        if !is_told {
            return None;
        }
        Some(if ended {
            Slow::Not
        } else {
            use crate::defaults::PATIENCE;
            Slow::Told(now.after(PATIENCE))
        })
    }

    /// None: there is no key, or no connection for it
    pub(super) fn ask<'d, S: crate::Catalog, J>(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        work: keep::Work<'_, desk::Wait<'d, lane::Pg<S>, J>>,
        key: Option<[u8; 8]>,
        wake: wake::Wake<'d>,
    ) -> Option<Slow> {
        use crate::{
            lane::{Ask, What},
            wire::cancel,
        };
        let (key, group) = key.zip(desk.group(1))?;
        let dope_manifold::desk::Look::Idle(idle) = work.keep().look(desk) else {
            return None;
        };
        let mut note = idle.at(group).note(desk);
        note.space().put(&cancel(key)).ok()?;
        note.ask(wake, Ask::new(What::Cancel, 0));
        self.met = usize::MAX;
        Some(Slow::Asked { ended: false })
    }
}
