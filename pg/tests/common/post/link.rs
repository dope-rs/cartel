use dope::timer;
use std::collections;

/// how a connection ends that nobody has closed
#[derive(Clone, Copy, PartialEq)]
pub(super) enum End {
    Closed,
    Silent,
    /// it says what is no message
    Broken,
}

#[derive(Clone, Copy, Default, PartialEq)]
pub(super) enum Pace {
    #[default]
    Free,
    /// a cancel came as its statement was done, and meets the next
    Struck,
    /// still at it, until then or for ever
    Busy(Option<timer::Due>),
}

/// what the server does for one connection
#[derive(Default)]
pub(super) struct Work {
    /// by which a cancel names it, none before a login
    pub(super) key: Option<u64>,
    /// what is written in an open transaction, and behind each of its savepoints
    pub(super) open: Vec<Vec<u64>>,
    pub(super) is_failed: bool,
    /// hears nothing before the next Sync
    pub(super) is_deaf: bool,
    /// the numbers that stand in one Sync, and which of them write
    pub(super) group: Vec<(u64, bool)>,
    pub(super) types: Vec<u8>,
    pub(super) bound: (String, u64),
    pub(super) pace: Pace,
}

/// what has come in one turn, in words
#[derive(Default)]
pub(super) struct Heard {
    pub(super) words: String,
    /// a question has come, and its Sync has not
    is_open: bool,
}

#[derive(Default)]
pub(super) struct Link {
    pub(super) input: Vec<u8>,
    /// messages that wait for the statement before them
    pub(super) queue: collections::VecDeque<(u8, Vec<u8>)>,
    /// said, but kept back until a Flush or Sync
    pub(super) held: Vec<u8>,
    pub(super) output: Vec<u8>,
    /// so many bytes more, and so it ends
    pub(super) end: Option<(usize, End)>,
    pub(super) heard: Heard,
    /// the session ends with the next Sync
    pub(super) is_last: bool,
    pub(super) work: Work,
}

impl Link {
    pub(super) fn say(&mut self, tag: u8, body: &[u8]) {
        use crate::common::Peer;
        self.held.extend(Peer::frame(tag, body));
        if self.held.len() > 8192 {
            self.flush();
        }
    }

    pub(super) fn flush(&mut self) {
        self.output.append(&mut self.held);
    }

    pub(super) fn note(&mut self, word: &str) {
        self.heard.words += " ";
        self.heard.words += word;
    }

    /// takes `bytes`, and what is whole of them waits for its turn
    pub(super) fn hear(&mut self, bytes: &[u8]) {
        self.input.extend(bytes);
        while let Some((tag, body)) = self.message() {
            match tag {
                0 if body.len() == 12 => self.note("cancel"),
                0 => {
                    self.note("hello");
                    // the next has a tag
                    self.work.key = Some(0);
                }
                b'B' => {
                    let (name, id) = Self::bound(&body);
                    if let Some(name) = name.strip_prefix("Ask.") {
                        self.heard.is_open = true;
                        self.note(&format!("{name}.{id}"));
                    }
                }
                b'S' if self.heard.is_open => {
                    self.heard.is_open = false;
                    self.note("S");
                }
                b'H' => self.note("H"),
                b'Q' => {
                    let text = String::from_utf8_lossy(&body[..body.len() - 1]);
                    self.heard.is_open = false;
                    self.note(&text);
                }
                _ => {}
            }
            self.queue.push_back((tag, body));
        }
    }

    /// the statement that a Bind names, and its number
    pub(super) fn bound(body: &[u8]) -> (String, u64) {
        let words = body.splitn(3, |&b| b == 0).collect::<Vec<_>>();
        // one form for all, how many there are, and the first with its length
        let id = words[2].get(10..18).and_then(|id| id.try_into().ok());
        let name = String::from_utf8_lossy(words[1]).into();
        (name, id.map_or(0, u64::from_be_bytes))
    }

    /// the server waits for the next question
    pub(super) fn ready(&mut self) {
        let state = match (&self.work.open[..], self.work.is_failed) {
            ([], _) => b"I",
            (_, false) => b"T",
            (_, true) => b"E",
        };
        self.work.pace = Pace::Free;
        self.say(b'Z', state);
        self.flush();
    }

    /// what stands in this Sync is undone, and the rest of it is not heard
    pub(super) fn refuse(&mut self, code: &str, text: &str, routine: &str) {
        let body = format!("SERROR\0VERROR\0C{code}\0M{text}\0R{routine}\0\0");
        self.say(b'E', body.as_bytes());
        let work = &mut self.work;
        work.group.clear();
        work.is_deaf = true;
        work.is_failed = !work.open.is_empty();
        work.pace = Pace::Free;
    }

    /// the end of the session, with nothing behind it
    pub(super) fn last(&mut self, routine: &str) {
        let body = format!("SFATAL\0VFATAL\0C57P01\0Mgone\0{routine}\0");
        self.say(b'E', body.as_bytes());
        self.only(b"");
    }

    /// says these bytes and no more, and hears nothing
    pub(super) fn only(&mut self, bytes: &[u8]) {
        self.flush();
        self.output.extend(bytes);
        self.end = Some((self.output.len(), End::Closed));
        self.input.clear();
        self.queue.clear();
        self.work.group.clear();
        self.work.pace = Pace::Busy(None);
    }

    /// a whole message with its tag, 0 for the first of a connection
    fn message(&mut self) -> Option<(u8, Vec<u8>)> {
        let is_first = self.work.key.is_none();
        let at = usize::from(!is_first);
        let size = *self.input.get(at..)?.first_chunk()?;
        let end = at + u32::from_be_bytes(size) as usize;
        if self.input.len() < end {
            return None;
        }
        let whole = self.input.drain(..end).collect::<Vec<_>>();
        let tag = if is_first { 0 } else { whole[0] };
        Some((tag, whole[at + 4..].to_vec()))
    }
}
