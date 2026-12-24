use crate::{
    defaults,
    lane::{self, cancel, land, sent},
    wire,
};
use dope_manifold::{desk, io};
use o3::data::queue;
use std::mem;

pub(super) enum Heard {
    Stuck,
    Amid,
    Clear,
}

pub(super) struct Inbox<'d, S: crate::Catalog> {
    pub(super) sent: queue::Queue<sent::Sent<'d, S>, { 2 * defaults::FLIGHT }>,
    pub(super) stage: sent::Stage,
    pub(super) open: Option<u8>,
    /// takes no question any more, and closes when the last is over
    pub(super) stale: bool,
    pub(super) cancel: cancel::Cancel,
    land: land::Land,
}

impl<'d, S: crate::Catalog> Inbox<'d, S> {
    pub(super) const NEW: Self = Self {
        sent: queue::Queue::BLANK,
        stage: sent::Stage::Asked,
        open: None,
        stale: false,
        cancel: cancel::Cancel {
            slow: cancel::Slow::Not,
            met: 0,
        },
        land: land::Land::NEW,
    };

    pub(super) fn is_open(&self, alone: &lane::Marks) -> bool {
        matches!(self.cancel.slow, cancel::Slow::Not | cancel::Slow::Soon(_))
            && (!self.stale || self.open.is_some())
            && self.sent.back().is_none_or(|last| {
                self.open.is_none()
                    && self.sent.len() <= defaults::FLIGHT / 2
                    && matches!(last.ask.what, lane::What::Read | lane::What::Write)
                    && !alone.is_set(last.ask.index)
            })
    }

    pub(super) fn is_owed(&self) -> bool {
        self.sent.back().is_some_and(|last| {
            !last.sync
                && match (last.ask.what, &self.stage) {
                    (lane::What::Clean, _) => true,
                    (lane::What::Look, sent::Stage::Asked | sent::Stage::Bound) => false,
                    (lane::What::Look, _) => self.sent.len() == 1,
                    _ => false,
                }
        })
    }

    fn pop(&mut self) -> Option<(sent::Sent<'d, S>, sent::Stage)> {
        use std::mem::replace;
        let first = self.sent.pop_front()?;
        self.cancel.met = self.cancel.met.saturating_sub(1);
        Some((first, replace(&mut self.stage, sent::Stage::Asked)))
    }

    pub(super) fn is_left(&self, desk: &mut desk::Desk<'d, lane::Pg<S>>) -> bool {
        match self.sent.get(0) {
            Some(first) if matches!(self.stage, sent::Stage::Asked | sent::Stage::Bound) => {
                match &first.tag {
                    Some(tag) => tag.open(desk).is_left(),
                    None => !matches!(first.ask.what, lane::What::Back | lane::What::Clean),
                }
            }
            _ => false,
        }
    }

    pub(super) fn hear(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &mut desk::Lane<'d, lane::Pg<S>>,
        input: &mut io::Input<'_>,
    ) -> Result<Heard, crate::Error> {
        'land: while !input.is_empty() {
            if let Some(part) = self.land.part {
                if let Err(heard) = self.pass(desk, input, part) {
                    return Ok(heard);
                }
                continue;
            }
            let mut next = wire::head(&input.bytes()[self.land.seen..])?;
            if self.land.seen != 0
                && matches!(next, Some((tag, _)) if tag != b'D')
                && let Err(heard) = self.give(desk, input)
            {
                return Ok(heard);
            }
            while let Some((tag, len)) = next {
                match tag {
                    b'2' if len == 5 => {
                        match (self.sent.get(0), &self.stage) {
                            (Some(first), sent::Stage::Asked) if !first.ask.what.is_word() => {}
                            _ => return Err(crate::Error::Order { tag }),
                        }
                        self.stage = sent::Stage::Bound;
                        input.take(len);
                    }
                    b'D' => {
                        use crate::lane::pg::Gives;
                        let (Some(first), sent::Stage::Bound) = (self.sent.get_mut(0), &self.stage)
                        else {
                            return Err(crate::Error::Order { tag });
                        };
                        if matches!(first.ask.what, lane::What::Look | lane::What::Stream) {
                            if let Some(heard) = self.piece(desk, input.bytes(), len)? {
                                return Ok(heard);
                            }
                            continue 'land;
                        }
                        let after = self.land.rows(input.bytes(), len)?;
                        let is_cut = matches!(after, Some((b'D', _)));
                        if first.ask.gives == Gives::One
                            && self.land.rows + usize::from(is_cut) > 1
                            && let Some(tag) = first.tag.take()
                        {
                            tag.lose(desk, crate::Fault::Many);
                        }
                        let is_heard = first.tag.is_some();
                        if is_cut && is_heard && input.bytes().len() < defaults::WINDOW {
                            break 'land;
                        }
                        if (after.is_some() || !is_heard)
                            && let Err(heard) = self.give(desk, input)
                        {
                            return Ok(heard);
                        }
                        if let Some((b'D', left)) = after {
                            self.land.rows += 1;
                            let to = if is_heard {
                                land::To::Order
                            } else {
                                land::To::Nobody
                            };
                            self.land.part = Some(land::Part { to, left });
                            continue 'land;
                        }
                        next = after;
                        continue;
                    }
                    b'C' if len > 6 && len <= defaults::WINDOW => {
                        let Some(frame) = input.take(len) else {
                            break 'land;
                        };
                        let Some(text) = frame[5..].strip_suffix(&[0]) else {
                            return Err(crate::Error::Broken("unterminated command tag"));
                        };
                        self.done(desk, text)?;
                    }
                    b'E' => {
                        if let Some(heard) = self.refused(desk, hold, input.bytes(), len)? {
                            return Ok(heard);
                        }
                        continue 'land;
                    }
                    b'Z' if len == 6 => {
                        use crate::wire::is_open;
                        let Some(frame) = input.take(len) else {
                            break 'land;
                        };
                        self.settle(desk, hold, is_open(&frame[5..])?)?;
                    }
                    b'N' | b'A' | b'S' => {
                        let to = land::To::Nobody;
                        self.land.part = Some(land::Part { to, left: len });
                        continue 'land;
                    }
                    _ => return Err(crate::Error::Order { tag }),
                }
                next = wire::head(input.bytes())?;
            }
            if input.bytes().len() >= defaults::WINDOW
                && let Err(heard) = self.give(desk, input)
            {
                return Ok(heard);
            }
            break;
        }
        Ok(self.rest(input))
    }

    fn rest(&self, input: &io::Input<'_>) -> Heard {
        if input.is_empty() && self.land.part.is_none() {
            Heard::Clear
        } else {
            Heard::Amid
        }
    }

    fn give(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        input: &mut io::Input<'_>,
    ) -> Result<(), Heard> {
        let seen = mem::take(&mut self.land.seen);
        if seen == 0 {
            return Ok(());
        }
        let first = self.sent.get(0).and_then(|first| first.tag.as_ref());
        let is_taken = match first {
            Some(tag) => tag.open(desk).part(input, seen).is_ok(),
            None => input.take(seen).is_some(),
        };
        if is_taken {
            return Ok(());
        }
        self.land.seen = seen;
        Err(Heard::Stuck)
    }

    fn done(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        text: &[u8],
    ) -> Result<(), crate::Error> {
        const ORDER: crate::Error = crate::Error::Order { tag: b'C' };
        let first = self.sent.get_mut(0).ok_or(ORDER)?;
        if !matches!(self.stage, sent::Stage::Bound) {
            return self.said(desk, text);
        }
        let count = first.count(text, mem::take(&mut self.land.rows))?;
        let index = first.ask.index;
        if matches!(self.cancel.slow, cancel::Slow::Not | cancel::Slow::Soon(_))
            && desk.own.alone.is_set(index)
        {
            desk.own.alone.set(index, false);
            desk.own.slow.set(index, false);
        }
        self.cancel.moved();
        self.stage = sent::Stage::Done(count);
        match first.ask.what {
            lane::What::Read => {
                if let Some(tag) = first.tag.take() {
                    tag.done(desk, lane::Reply::Done(count));
                }
                if !first.sync {
                    self.pop();
                }
            }
            lane::What::Look => self.judge(count),
            _ => {}
        }
        Ok(())
    }

    fn settle(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &mut desk::Lane<'d, lane::Pg<S>>,
        is_open: bool,
    ) -> Result<(), crate::Error> {
        const ORDER: crate::Error = crate::Error::Order { tag: b'Z' };
        self.cancel.moved();
        let (mut last, stage) = self.pop().ok_or(ORDER)?;
        let mut failed = false;
        match stage {
            sent::Stage::Done(count) if last.sync => {
                if let Some(tag) = last.tag.take() {
                    let reply = lane::Reply::Done(count);
                    if last.ask.what == lane::What::Look {
                        tag.whole(desk, mem::take(&mut self.land.kept), reply);
                    } else {
                        tag.done(desk, reply);
                    }
                }
            }
            sent::Stage::Unread(cause) if last.sync => {
                if let Some(tag) = last.tag.take() {
                    tag.done(desk, lane::Reply::Unread(cause));
                }
            }
            sent::Stage::Failed => {
                failed = true;
                while !last.sync {
                    (last, _) = self.pop().ok_or(ORDER)?;
                    if let Some(tag) = last.tag.take() {
                        tag.again(desk, dope_manifold::desk::Miss::Lost.into());
                    }
                }
            }
            _ => return Err(ORDER),
        }
        if let cancel::Slow::Asked { ended } = &mut self.cancel.slow {
            *ended = true;
        }
        if last.ask.what == lane::What::Clean {
            if is_open || failed {
                return Err(crate::Error::Broken("refused ROLLBACK"));
            }
            hold.clean(desk);
        }
        let depth = last.ask.depth;
        self.open = is_open.then(|| match last.ask.what {
            _ if failed => self.open.unwrap_or(0),
            lane::What::Save => depth.saturating_add(1),
            lane::What::Release => depth.saturating_sub(1),
            _ => depth,
        });
        Ok(())
    }

    #[cold]
    fn said(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        text: &[u8],
    ) -> Result<(), crate::Error> {
        const ORDER: crate::Error = crate::Error::Order { tag: b'C' };
        let first = self.sent.get_mut(0).ok_or(ORDER)?;
        let is_word = first.ask.what.is_word();
        match self.stage {
            sent::Stage::Asked if is_word => {
                self.cancel.moved();
                self.stage = sent::Stage::Done(0);
                if first.ask.what == lane::What::Commit
                    && text == b"ROLLBACK"
                    && let Some(tag) = first.tag.take()
                {
                    tag.fail(desk, crate::Fault::Undone);
                }
                Ok(())
            }
            sent::Stage::Done(_) if first.ask.what == lane::What::Back => Ok(()),
            _ if first.ask.what == lane::What::Look && first.sync => Ok(()),
            _ => Err(ORDER),
        }
    }

    #[cold]
    fn judge(&mut self, count: u64) {
        if let Some(first) = self.sent.get(0)
            && let Err(cause) = S::read(first.ask.index.into(), count, &self.land.kept)
        {
            self.land.kept = Vec::new();
            self.stage = sent::Stage::Unread(Box::new(cause));
        }
    }

    #[cold]
    fn pass(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        input: &mut io::Input<'_>,
        land::Part { to, left }: land::Part,
    ) -> Result<(), Heard> {
        let count = left.min(input.bytes().len());
        let tag = self.sent.get(0).and_then(|first| first.tag.as_ref());
        match (to, tag) {
            (land::To::Order | land::To::Report(_), Some(tag)) => {
                if tag.open(desk).part(input, count).is_err() {
                    return Err(Heard::Stuck);
                }
            }
            (land::To::Rows, _) => {
                let bytes = input.take(count).unwrap_or_default();
                if let Some(first) = self.sent.get_mut(0) {
                    self.land.keep(desk, &mut first.tag, bytes);
                }
            }
            _ => {
                input.take(count);
            }
        }
        self.land.part = (left != count).then_some(land::Part {
            to,
            left: left - count,
        });
        if left == count
            && let land::To::Report(size) = to
            && let Some(first) = self.sent.get_mut(0)
            && let Some(tag) = first.tag.take()
        {
            tag.done(desk, lane::Reply::Refused(size));
        }
        Ok(())
    }

    fn piece(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        bytes: &[u8],
        mut len: usize,
    ) -> Result<Option<Heard>, crate::Error> {
        let mut to = land::To::Rows;
        if let Some(first) = self.sent.get(0)
            && first.ask.what == lane::What::Stream
        {
            to = land::To::Nobody;
            if let Some(tag) = &first.tag {
                to = land::To::Order;
                let credit = tag.open(desk).credit();
                if len > credit as usize && credit < S::MOST {
                    return Ok(Some(Heard::Stuck));
                }
                if len > bytes.len() && len <= defaults::WINDOW {
                    return Ok(Some(Heard::Amid));
                }
                let most = bytes.len().min(credit as usize);
                while let Some(rest @ [b'D', ..]) = bytes.get(len..)
                    && let Some((_, next)) = wire::head(rest)?
                    && len + next <= most
                {
                    len += next;
                }
            }
        }
        self.land.rows += 1;
        self.land.part = Some(land::Part { to, left: len });
        Ok(None)
    }

    #[cold]
    fn refused(
        &mut self,
        desk: &mut desk::Desk<'d, lane::Pg<S>>,
        hold: &desk::Lane<'d, lane::Pg<S>>,
        bytes: &[u8],
        len: usize,
    ) -> Result<Option<Heard>, crate::Error> {
        use crate::wire::{is_last, part, state};
        let (body, code): (&[u8], &[u8]) = match bytes.get(5..len) {
            Some(body) => (body, state(part(body, b'C'))?),
            None if len <= defaults::WINDOW => return Ok(Some(Heard::Amid)),
            None => (&[], &[]),
        };
        if is_last(body) {
            use crate::Report;
            let report = crate::Error::Database(Report::read(body)?);
            let fault = desk.own.journal.denied(report);
            // a pooler names no routine, and does not know how far the server got
            if !part(body, b'R').is_empty() {
                self.end(desk, fault);
            }
            return Err(fault.into());
        }
        let mut to = land::To::Nobody;
        let is_stale = code == b"0A000" && part(body, b'R') == b"RevalidateCachedQuery";
        if let Some(first) = self.sent.get_mut(0) {
            if matches!(self.stage, sent::Stage::Failed) {
                return Err(crate::Error::Order { tag: b'E' });
            }
            if first.ask.what == lane::What::Stream
                && let Some(tag) = &first.tag
                && let credit = tag.open(desk).credit()
                && len > credit as usize
                && credit < S::MOST
            {
                return Ok(Some(Heard::Stuck));
            }
            let is_met = self.cancel.met != 0 && code == b"57014";
            self.stage = sent::Stage::Failed;
            if self.open.is_none() && (is_stale || is_met) {
                if let Some(tag) = first.tag.take() {
                    tag.again(desk, dope_manifold::desk::Miss::Lost.into());
                }
            } else if first.tag.is_some() {
                to = land::To::Report(len as u32 - 5);
            }
        }
        if is_stale {
            self.stale = true;
            hold.late(desk);
        }
        self.land = land::Land {
            part: Some(land::Part { to, left: len }),
            ..land::Land::NEW
        };
        Ok(None)
    }

    /// the session is over, and what stands behind its front was never read
    #[cold]
    fn end(&mut self, desk: &mut desk::Desk<'d, lane::Pg<S>>, fault: crate::Fault) {
        let is_done = matches!(self.stage, sent::Stage::Done(_));
        match self.sent.pop_front().and_then(|front| front.tag) {
            Some(tag) if is_done => tag.lose(desk, fault),
            Some(tag) => tag.fail(desk, fault),
            None => {}
        }
        while let Some(next) = self.sent.pop_front() {
            match next.tag {
                Some(tag) if self.open.is_none() => tag.again(desk, fault),
                Some(tag) => tag.fail(desk, fault),
                None => {}
            }
        }
    }
}
