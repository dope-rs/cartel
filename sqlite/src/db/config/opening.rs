use crate::{
    conn::{control, link},
    db::{config::schema, wait},
};
use std::time;

/// a thread that waits for a lock itself, for no worker runs yet
pub(crate) struct Opening {
    start: time::Instant,
    wait: wait::Wait,
}

impl Opening {
    pub(super) fn new(busy: time::Duration) -> Self {
        Self {
            start: time::Instant::now(),
            wait: wait::Wait::new(busy),
        }
    }

    pub(crate) fn again<T>(
        &mut self,
        end: Result<T, crate::Error>,
    ) -> Result<Option<T>, crate::Error> {
        match end {
            Ok(value) => Ok(Some(value)),
            Err(crate::Error::Busy) => {
                use std::thread::sleep;
                sleep(self.wait.again(self.start.elapsed())?);
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) fn control(
        &mut self,
        link: &mut link::Link,
        what: control::Control,
    ) -> Result<(), crate::Error> {
        while self.again(link.tx.control(what))?.is_none() {}
        Ok(())
    }

    fn version(&mut self, link: &link::Link) -> Result<i32, crate::Error> {
        loop {
            if let Some(version) = self.again(crate::Schema::version(&link.tx.db))? {
                return Ok(version);
            }
        }
    }

    /// steps run without the foreign keys, which SQLite hears of only outside of a transaction
    pub(super) fn begin(
        &mut self,
        link: &mut link::Link,
        schema: Option<&crate::Schema>,
        access: crate::Access,
        mut upgrade: Option<schema::Upgrade>,
    ) -> Result<Option<schema::Upgrade>, crate::Error> {
        let begin = match access {
            crate::Access::ReadOnly => control::Control::Begin,
            _ => control::Control::Immediate,
        };
        loop {
            if upgrade.is_some() {
                link.tx.db.keys(false)?;
            }
            self.control(link, begin)?;
            let version = self.version(link)?;
            let now = match schema {
                Some(schema) => schema.upgrade(version, access)?,
                None => None,
            };
            if now.is_some() == upgrade.is_some() {
                return Ok(now);
            }
            link.tx.control(control::Control::Rollback)?;
            link.tx.db.keys(true)?;
            upgrade = now;
        }
    }
}
