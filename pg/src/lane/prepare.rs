use crate::{
    lane::{self, lock},
    login,
    stmt::{look, plan},
    wire,
};
use dope::queue;
use dope_manifold::{io, log};
use o3::data::bytes::write;
use std::{collections, mem};

#[derive(Clone, Copy)]
struct List {
    own: &'static [crate::Stmt],
    rest: cartel_core::Places<'static, crate::Stmt>,
}

impl List {
    fn next(&mut self) -> Option<(Option<u16>, &'static crate::Stmt)> {
        if let [stmt, own @ ..] = self.own {
            self.own = own;
            return Some((None, stmt));
        }
        let cartel_core::Place { at, item } = self.rest.next()?;
        Some((Some(at), item))
    }
}

struct Check {
    list: List,
    left: usize,
    args: u16,
}

struct Shut {
    wrong: Vec<&'static crate::Stmt>,
    left: usize,
}

enum Asked {
    Homes(Vec<look::Home>),
    Unique(look::Asked),
}

struct Asks {
    list: collections::VecDeque<Asked>,
    left: usize,
    is_deaf: bool,
    homes: Option<Vec<look::Home>>,
}

/// the Parse and Describe of a whole catalog, and what a login asks about its statements
pub(crate) struct Prepare {
    lists: &'static [&'static [crate::Stmt]],
    expect: u8,
    check: Check,
    shut: Shut,
    lock: lock::Lock,
    asks: Asks,
    known: login::Known,
}

/// all that is left but the room for a Sync
fn rest<'o>(out: &'o mut queue::Space<'_>) -> write::Window<'o> {
    let most = out.spare().saturating_sub(wire::SYNC.len());
    out.lend().most(most).window()
}

impl Prepare {
    pub(crate) fn new(plan: plan::Plan, key: Option<[u8; 8]>) -> Self {
        use crate::stmt::look::Unique;
        const OWN: &[crate::Stmt] = &[
            crate::Stmt::of::<look::Homes>(),
            crate::Stmt::of::<Unique>(),
        ];
        let from = usize::from(!plan.calls);
        let to = 1 + usize::from(plan.asks);
        let first = plan.calls.then_some(Asked::Homes(Vec::new()));
        Self {
            lists: plan.lists,
            expect: b'1',
            check: Check {
                list: List {
                    own: OWN.get(from..to).unwrap_or_default(),
                    rest: cartel_core::Places::new(plan.lists),
                },
                left: 0,
                args: 0,
            },
            shut: Shut {
                wrong: Vec::new(),
                left: 0,
            },
            lock: lock::Lock::NEW,
            asks: Asks {
                list: first.into_iter().collect(),
                left: 0,
                is_deaf: false,
                homes: None,
            },
            known: login::Known {
                sure: lane::Marks::new(plan.count, false),
                wrong: Vec::new(),
                key,
            },
        }
    }

    pub(crate) fn is_over(&self) -> bool {
        self.check.left + self.asks.left + self.shut.left == 0 && self.lock.ahead.is_empty()
    }

    /// once all is known, or what is waited for until then
    pub(crate) fn send<L: log::Log>(
        &mut self,
        out: &mut queue::Space<'_>,
        login: &mut login::State,
    ) -> Result<Result<login::Known, io::Step>, crate::Error> {
        if !self.shut.wrong.is_empty() {
            let mut out = out.lend().window();
            self.shut.left = self.shut.wrong.len();
            for stmt in self.shut.wrong.drain(..) {
                stmt.close(&mut out).map_err(crate::Error::Send)?;
            }
            out.keep();
        }
        let mut list = self.check.list;
        let mut next = list.next();
        if next.is_some() || !self.asks.list.is_empty() {
            self.lock.send(out);
        }
        let mut is_whole = true;
        while let Some((_, stmt)) = next {
            let mut text = rest(out);
            if let Err(reason) = stmt.parse(&mut text) {
                if self.check.left + self.shut.left == 0 {
                    return Err(crate::Error::Send(reason));
                }
                is_whole = false;
                break;
            }
            text.keep();
            self.check.left += 1;
            next = list.next();
        }
        if is_whole {
            self.ask::<L>(out, login);
        }
        if self.is_over() {
            return Ok(Ok(mem::take(&mut self.known)));
        }
        self.expect = if self.check.left == 0 { b'2' } else { b'1' };
        out.put(wire::SYNC)
            .map_err(|_full| crate::Error::Broken("missing Sync space"))?;
        Ok(Err(io::Step::Read))
    }

    fn ask<L: log::Log>(&mut self, out: &mut queue::Space<'_>, login: &mut login::State) {
        while let Some(asked) = self.asks.list.get(self.asks.left) {
            let mut text = rest(out);
            let bound = match asked {
                Asked::Homes(_) => look::Homes::bind(self.lists, &mut text),
                Asked::Unique(asked) => asked.bind(&mut text),
            };
            if bound.is_ok() {
                text.keep();
                self.asks.left += 1;
            } else if self.asks.left + self.check.left != 0 {
                break;
            } else {
                self.unasked::<L>("its proof is longer than `QUESTION`", login);
            }
        }
    }

    fn unasked<L: log::Log>(&mut self, why: &str, login: &mut login::State) {
        match self.asks.list.pop_front() {
            Some(Asked::Homes(_)) => {
                for item in self.lists.iter().copied().flatten() {
                    match &item.look {
                        look::Look::Ask(ask) if ask.table.is_none() => {
                            login.journal.tell::<L>(&login.address, item.name, why);
                        }
                        _ => {}
                    }
                }
            }
            Some(Asked::Unique(asked)) => {
                login
                    .journal
                    .tell::<L>(&login.address, asked.stmt.name, why);
            }
            None => {}
        }
    }

    fn lose<L: log::Log>(
        &mut self,
        at: Option<u16>,
        cause: crate::Error,
        login: &mut login::State,
    ) {
        match at {
            None => {
                self.asks.is_deaf = true;
                self.asks.list.clear();
            }
            Some(at) => {
                let cause = login.journal.refuse::<L>(&login.address, cause);
                self.known.wrong.push((at, cause));
            }
        }
    }

    pub(crate) fn refused<L: log::Log>(
        &mut self,
        report: crate::Report,
        login: &mut login::State,
    ) -> Result<(), crate::Error> {
        const TAKEN: &str = "42P05";
        const LOCKED: &str = "55P03";
        let ahead = mem::take(&mut self.lock.ahead);
        let left = mem::take(&mut self.check.left);
        let asked = mem::take(&mut self.asks.left);
        if report.is_fatal() || report.code() == TAKEN || left + asked + ahead.len() == 0 {
            return Err(crate::Error::Database(report));
        }
        if !ahead.is_empty() {
            self.lock.ask = None;
            return Ok(());
        }
        if report.code() == LOCKED {
            self.lock.spend();
        }
        if left == 0 {
            self.unasked::<L>(&report.to_string(), login);
            return Ok(());
        }
        let next = self.check.list.next();
        let (at, stmt) = next.ok_or(crate::Error::Order { tag: b'E' })?;
        self.lose::<L>(at, stmt.refused(report), login);
        Ok(())
    }

    fn accept<L: log::Log>(
        &mut self,
        (at, stmt): (Option<u16>, &'static crate::Stmt),
        data: &[u8],
        login: &mut login::State,
    ) -> Result<(), crate::Error> {
        let needs = match stmt.takes(self.check.args).and_then(|()| stmt.needs(data)) {
            Ok(needs) => needs,
            Err(cause) if cause.statement().is_some() => {
                self.shut.wrong.push(stmt);
                self.lose::<L>(at, cause, login);
                return Ok(());
            }
            Err(cause) => return Err(cause),
        };
        let Some(index) = at else { return Ok(()) };
        login.journal.accept(Some(stmt.name));
        match &stmt.look {
            look::Look::Yes(why) => login.journal.tell::<L>(&login.address, stmt.name, why),
            look::Look::Ask(_) if self.asks.is_deaf => {
                login.journal.tell::<L>(
                    &login.address,
                    stmt.name,
                    "this server does not tell its keys",
                );
            }
            look::Look::Ask(ask) if ask.table.is_some() => {
                self.asks.list.push_back(Asked::Unique(look::Asked {
                    stmt,
                    ask,
                    index,
                    needs,
                }));
            }
            _ => {}
        }
        Ok(())
    }

    fn settle<L: log::Log>(&mut self, homes: Vec<look::Home>, login: &mut login::State) {
        let mut places = cartel_core::Places::new(self.lists);
        while let Some(cartel_core::Place { at, item: stmt }) = places.next() {
            match &stmt.look {
                look::Look::Read(names) => {
                    if let Some((call, home)) = look::Home::wild(&homes, names)
                        && self.known.wrong(at).is_none()
                    {
                        let cause = crate::Error::Calls {
                            name: stmt.name,
                            call,
                            home: home.name.clone(),
                        };
                        self.lose::<L>(Some(at), cause, login);
                    }
                }
                look::Look::Ask(ask) if ask.table.is_none() => match look::Home::why(&homes, ask) {
                    None => self.known.sure.set(at, true),
                    Some(why) => login.journal.tell::<L>(&login.address, stmt.name, &why),
                },
                _ => {}
            }
        }
        self.asks.homes = Some(homes);
    }

    fn prove<L: log::Log>(
        (sure, homes): (&lane::Marks, Option<&[look::Home]>),
        look::Asked {
            stmt, ask, index, ..
        }: &look::Asked,
        value: &[u8],
        login: &mut login::State,
    ) -> Result<(), crate::Error> {
        use crate::row::Fields;
        let why = match Fields(value).next().map_err(crate::Error::Own)? {
            Some(why) => Some(String::from_utf8_lossy(why.bytes()).into()),
            None if ask.calls.is_empty() => None,
            None => match homes {
                Some(homes) => look::Home::why(homes, ask),
                None => Some("this server does not tell its functions".into()),
            },
        };
        match why {
            None => sure.set(*index, true),
            Some(why) => login.journal.tell::<L>(&login.address, stmt.name, &why),
        }
        Ok(())
    }

    pub(crate) fn hear<L: log::Log>(
        &mut self,
        tag: u8,
        data: &[u8],
        login: &mut login::State,
    ) -> Result<(), crate::Error> {
        if tag == b'3' && self.shut.left != 0 {
            self.shut.left -= 1;
            return Ok(());
        }
        if let Some(rest) = self.lock.ahead.strip_prefix(&[tag]) {
            self.lock.ahead = rest;
            return Ok(());
        }
        if !self.lock.ahead.is_empty() || self.check.left + self.asks.left == 0 {
            return Err(crate::Error::Order { tag });
        }
        self.expect = match (self.expect, tag, data, self.asks.list.front_mut()) {
            (b'1', b'1', [], _) => b't',
            (b't', b't', [a, b, rest @ ..], _)
                if rest.len() == 4 * usize::from(u16::from_be_bytes([*a, *b])) =>
            {
                self.check.args = u16::from_be_bytes([*a, *b]);
                b'T'
            }
            (b'T', b'T', _, _) | (b'T', b'n', [], _) => {
                let next = self.check.list.next();
                let next = next.ok_or(crate::Error::Order { tag })?;
                self.check.left -= 1;
                self.accept::<L>(next, if tag == b'n' { &[0, 0] } else { data }, login)?;
                if self.check.left == 0 { b'2' } else { b'1' }
            }
            (b'2', b'2', [], _) => b'D',
            (b'D', b'D', [0, 4, row @ ..], Some(Asked::Homes(homes))) => {
                homes.push(look::Home::read(row)?);
                b'D'
            }
            (b'D', b'D', [0, 1, value @ ..], Some(Asked::Unique(asked))) => {
                let known = (&self.known.sure, self.asks.homes.as_deref());
                Self::prove::<L>(known, asked, value, login)?;
                b'C'
            }
            (b'D', b'C', _, Some(Asked::Homes(_))) | (b'C', b'C', _, Some(Asked::Unique(_))) => {
                self.asks.left -= 1;
                if let Some(Asked::Homes(homes)) = self.asks.list.pop_front() {
                    self.settle::<L>(homes, login);
                }
                b'2'
            }
            _ => return Err(crate::Error::Order { tag }),
        };
        Ok(())
    }
}
