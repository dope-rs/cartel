use crate::{ask, lane, wire, words};
use o3::data::bytes::write;
use std::cmp;

#[derive(Clone, Copy)]
pub(crate) enum Scope {
    Any,
    Block,
    Held(lane::Kind),
    Multi,
    Stream,
}

#[derive(Clone, Copy)]
pub(crate) struct Act {
    pub(crate) scope: Scope,
    pub(crate) keeps: bool,
}

type Rows = &'static [(&'static str, Rule)];

enum Rule {
    Is(Act),
    Below(Act, Rows),
}

const fn act(scope: Scope, keeps: bool) -> Act {
    Act { scope, keeps }
}

const fn held(kind: lane::Kind, keeps: bool) -> Rule {
    Rule::Is(act(Scope::Held(kind), keeps))
}

const fn block(keeps: bool) -> Rule {
    Rule::Is(act(Scope::Block, keeps))
}

const ANY: Rule = Rule::Is(act(Scope::Any, true));
const READ: Rule = Rule::Is(act(Scope::Any, false));
const STAY: Rule = held(lane::Kind::Change, false);
const TAKE: Rule = held(lane::Kind::One, true);
const WAIT: Rule = held(lane::Kind::One, false);
const MULTI: Rule = Rule::Is(act(Scope::Multi, true));
const STREAM: Rule = Rule::Is(act(Scope::Stream, false));

const RULES: Rows = &[
    (
        "ACL",
        Rule::Below(
            act(Scope::Any, true),
            &[("DELUSER", ANY), ("GETUSER", READ), ("SETUSER", ANY)],
        ),
    ),
    ("ASKING", STAY),
    ("AUTH", STAY),
    ("BITCOUNT", READ),
    ("BITFIELD_RO", READ),
    ("BITPOS", READ),
    ("BLMOVE", TAKE),
    ("BLMPOP", TAKE),
    ("BLPOP", TAKE),
    ("BRPOP", TAKE),
    ("BRPOPLPUSH", TAKE),
    ("BZMPOP", TAKE),
    ("BZPOPMAX", TAKE),
    ("BZPOPMIN", TAKE),
    (
        "CLIENT",
        Rule::Below(
            act(Scope::Held(lane::Kind::Change), true),
            &[
                ("GETNAME", READ),
                ("ID", READ),
                ("KILL", ANY),
                ("LIST", READ),
                ("SETNAME", STAY),
            ],
        ),
    ),
    ("COMMAND", READ),
    (
        "CONFIG",
        Rule::Below(
            act(Scope::Any, true),
            &[("GET", READ), ("RESETSTAT", ANY), ("SET", ANY)],
        ),
    ),
    ("DBSIZE", READ),
    (
        "DEBUG",
        Rule::Below(act(Scope::Any, true), &[("OBJECT", READ)]),
    ),
    ("DISCARD", MULTI),
    ("DUMP", READ),
    ("ECHO", READ),
    ("EVALSHA_RO", READ),
    ("EVAL_RO", READ),
    ("EXEC", MULTI),
    ("EXISTS", READ),
    ("EXPIRETIME", READ),
    ("FCALL_RO", READ),
    ("GEODIST", READ),
    ("GEOHASH", READ),
    ("GEOPOS", READ),
    ("GEORADIUSBYMEMBER_RO", READ),
    ("GEORADIUS_RO", READ),
    ("GEOSEARCH", READ),
    ("GET", READ),
    ("GETBIT", READ),
    ("GETRANGE", READ),
    ("HELLO", STAY),
    ("HEXISTS", READ),
    ("HEXPIRETIME", READ),
    ("HGET", READ),
    ("HGETALL", READ),
    ("HKEYS", READ),
    ("HLEN", READ),
    ("HMGET", READ),
    ("HPEXPIRETIME", READ),
    ("HPTTL", READ),
    ("HRANDFIELD", READ),
    ("HSCAN", READ),
    ("HSTRLEN", READ),
    ("HTTL", READ),
    ("HVALS", READ),
    ("INFO", READ),
    ("KEYS", READ),
    ("LASTSAVE", READ),
    ("LCS", READ),
    ("LINDEX", READ),
    ("LLEN", READ),
    ("LOLWUT", READ),
    ("LPOS", READ),
    ("LRANGE", READ),
    ("MGET", READ),
    ("MONITOR", STREAM),
    ("MULTI", MULTI),
    ("PEXPIRETIME", READ),
    ("PFCOUNT", READ),
    ("PING", READ),
    ("PSUBSCRIBE", STREAM),
    ("PSYNC", STREAM),
    ("PTTL", READ),
    ("PUNSUBSCRIBE", STREAM),
    ("QUIT", STAY),
    ("RANDOMKEY", READ),
    ("READONLY", STAY),
    ("READWRITE", STAY),
    ("REPLCONF", STAY),
    ("RESET", STAY),
    ("ROLE", READ),
    ("SCAN", READ),
    ("SCARD", READ),
    (
        "SCRIPT",
        Rule::Below(act(Scope::Any, true), &[("LOAD", ANY)]),
    ),
    ("SDIFF", READ),
    ("SELECT", STAY),
    ("SINTER", READ),
    ("SINTERCARD", READ),
    ("SISMEMBER", READ),
    ("SMEMBERS", READ),
    ("SMISMEMBER", READ),
    ("SORT_RO", READ),
    ("SRANDMEMBER", READ),
    ("SSCAN", READ),
    ("SSUBSCRIBE", STREAM),
    ("STRLEN", READ),
    ("SUBSCRIBE", STREAM),
    ("SUBSTR", READ),
    ("SUNION", READ),
    ("SUNSUBSCRIBE", STREAM),
    ("SYNC", STREAM),
    ("TIME", READ),
    ("TOUCH", READ),
    ("TTL", READ),
    ("TYPE", READ),
    ("UNSUBSCRIBE", STREAM),
    ("UNWATCH", held(lane::Kind::End, false)),
    ("WAIT", WAIT),
    ("WAITAOF", WAIT),
    ("WATCH", held(lane::Kind::Watch, false)),
    (
        "XGROUP",
        Rule::Below(act(Scope::Any, true), &[("CREATE", ANY), ("SETID", ANY)]),
    ),
    ("XLEN", READ),
    ("XPENDING", READ),
    ("XRANGE", READ),
    ("XREAD", block(false)),
    ("XREADGROUP", block(true)),
    ("XREVRANGE", READ),
    ("ZCARD", READ),
    ("ZCOUNT", READ),
    ("ZDIFF", READ),
    ("ZINTER", READ),
    ("ZINTERCARD", READ),
    ("ZLEXCOUNT", READ),
    ("ZMSCORE", READ),
    ("ZRANDMEMBER", READ),
    ("ZRANGE", READ),
    ("ZRANGEBYLEX", READ),
    ("ZRANGEBYSCORE", READ),
    ("ZRANK", READ),
    ("ZREVRANGE", READ),
    ("ZREVRANGEBYLEX", READ),
    ("ZREVRANGEBYSCORE", READ),
    ("ZREVRANK", READ),
    ("ZSCAN", READ),
    ("ZSCORE", READ),
    ("ZUNION", READ),
];

const fn compare(name: &[u8], row: &[u8]) -> cmp::Ordering {
    let (mut name, mut row) = (name, row);
    loop {
        match (name, row) {
            ([], []) => return cmp::Ordering::Equal,
            ([], _) => return cmp::Ordering::Less,
            (_, []) => return cmp::Ordering::Greater,
            ([byte, left @ ..], [other, right @ ..]) => {
                let byte = byte.to_ascii_uppercase();
                if byte < *other {
                    return cmp::Ordering::Less;
                }
                if byte > *other {
                    return cmp::Ordering::Greater;
                }
                name = left;
                row = right;
            }
        }
    }
}

const fn is_sorted(rows: Rows) -> bool {
    let mut rows = rows;
    while let [(name, rule), rest @ ..] = rows {
        if let [(next, _), ..] = rest
            && !matches!(
                compare(name.as_bytes(), next.as_bytes()),
                cmp::Ordering::Less
            )
        {
            return false;
        }
        if let Rule::Below(_, below) = rule
            && !is_sorted(below)
        {
            return false;
        }
        rows = rest;
    }
    true
}

const _: () = assert!(is_sorted(RULES));

const fn find(rows: Rows, name: &[u8]) -> Option<&'static Rule> {
    let mut rows = rows;
    while !rows.is_empty() {
        let (left, right) = rows.split_at(rows.len() / 2);
        let [(row, rule), rest @ ..] = right else {
            return None;
        };
        rows = match compare(name, row.as_bytes()) {
            cmp::Ordering::Equal => return Some(rule),
            cmp::Ordering::Less => left,
            cmp::Ordering::Greater => rest,
        };
    }
    None
}

impl Rule {
    const fn of(name: &[u8]) -> &'static Self {
        match find(RULES, name) {
            Some(rule) => rule,
            None => &ANY,
        }
    }

    const fn act(&self, next: Option<&[u8]>) -> Act {
        if let (Self::Below(_, rows), Some(next)) = (self, next)
            && let Some(rule) = find(rows, next)
        {
            return rule.act(None);
        }
        let (Self::Is(act) | Self::Below(act, _)) = self;
        *act
    }
}

impl Act {
    pub(crate) const fn typed(name: &str, words: &[&str], is_held: bool) -> Self {
        let rule = Rule::of(name.as_bytes());
        let mut act = match words {
            [next, ..] => rule.act(Some(next.as_bytes())),
            [] => rule.act(None),
        };
        if let Scope::Block = act.scope {
            act.scope = Scope::Any;
            let mut words = words;
            while let [word, rest @ ..] = words {
                if let cmp::Ordering::Equal = compare(word.as_bytes(), b"BLOCK") {
                    act.scope = Scope::Held(lane::Kind::One);
                }
                words = rest;
            }
        }
        assert!(
            is_held == matches!(act.scope, Scope::Held(_)),
            "a command that needs a connection of its own is #[held]"
        );
        act
    }

    pub(crate) fn raw(name: &str, args: &impl words::Sequence) -> Self {
        use crate::words::Words;
        let rule = Rule::of(name.as_bytes());
        if let Rule::Is(act) = rule {
            return *act;
        }
        let mut bytes = [0; 64];
        let mut out = write::Window::new(&mut bytes);
        let mut words = Words {
            out: &mut out,
            count: 0,
        };
        let _ = args.write(&mut words);
        let count = out.count();
        rule.act(wire::Reply::new(&bytes[..count]).text().ok())
    }

    pub(crate) const fn kind(self) -> lane::Kind {
        match self.scope {
            Scope::Held(kind) => kind,
            _ => lane::Kind::One,
        }
    }

    pub(crate) const fn most(keeps: bool, bytes: u32) -> u32 {
        use crate::defaults::WRITTEN;
        if keeps && bytes < WRITTEN {
            WRITTEN
        } else {
            bytes
        }
    }

    #[cold]
    pub(crate) fn is_late(command: &[u8]) -> bool {
        let mut words = wire::Reply::new(command);
        let mut skip = 1;
        let _ = words.next();
        while let Ok(word) = words.text() {
            let is = |option: &[u8]| word.eq_ignore_ascii_case(option);
            skip = match skip {
                0 if is(b"BLOCK") => return true,
                0 if is(b"STREAMS") => return false,
                0 if is(b"GROUP") => 2,
                0 if is(b"COUNT") || is(b"CLAIM") => 1,
                0 => 0,
                _ => skip - 1,
            };
        }
        false
    }

    #[cold]
    pub(crate) fn name(call: &impl ask::Question) -> String {
        let mut bytes = [0; 64];
        let mut out = write::Window::new(&mut bytes);
        let _ = call.write(&mut out);
        let count = out.count();
        let mut words = wire::Reply::new(&bytes[..count]);
        let (Ok(_), Ok(name)) = (words.next(), words.text()) else {
            return String::new();
        };
        let mut text = String::from_utf8_lossy(name).to_ascii_uppercase();
        if let Rule::Below(_, rows) = Rule::of(name)
            && let Ok(next) = words.text()
            && find(rows, next).is_some()
        {
            text.push(' ');
            text += &String::from_utf8_lossy(next).to_ascii_uppercase();
        }
        text
    }
}
