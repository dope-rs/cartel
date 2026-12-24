use crate::wire;
use dope::timer;
use dope_manifold::io;
use std::ops;

enum Ping {
    None,
    Due,
    Sent,
}

/// how it is seen that a silent Redis lives: it is asked once behind a silence
pub(super) struct Pulse {
    ping: Ping,
    /// when Redis was heard last, or asked after a silence
    pub(super) heard: timer::Tick,
}

impl Pulse {
    pub(super) const fn new(now: timer::Tick) -> Self {
        Self {
            ping: Ping::None,
            heard: now,
        }
    }

    /// until then it may be silent
    pub(super) const fn until(&self) -> timer::Due {
        use crate::defaults::SILENCE;
        self.heard.after(SILENCE)
    }

    /// the silence is over: Redis is asked, unless it was
    pub(super) const fn late(&mut self) -> ops::ControlFlow<()> {
        if !matches!(self.ping, Ping::None) {
            return ops::ControlFlow::Break(());
        }
        self.ping = Ping::Due;
        ops::ControlFlow::Continue(())
    }

    pub(super) fn send<B>(
        &mut self,
        out: &mut io::Space<'_, B>,
        now: timer::Tick,
    ) -> Result<(), io::Stall<B>> {
        use crate::command::ping;
        if !matches!(self.ping, Ping::Due) {
            return Ok(());
        }
        let mut text = out.lend().window();
        if ping().write(&mut text).is_err() {
            use dope_manifold::io::Why;
            return Err(io::Stall::new(Why::Room));
        }
        text.keep();
        *self = Self {
            ping: Ping::Sent,
            heard: now,
        };
        Ok(())
    }

    pub(super) const fn is_asked(&self) -> bool {
        matches!(self.ping, Ping::Sent)
    }

    pub(super) const fn pong(&mut self) -> Result<(), wire::Broken> {
        if !self.is_asked() {
            return Err(wire::Broken::ODD);
        }
        self.ping = Ping::None;
        Ok(())
    }
}
