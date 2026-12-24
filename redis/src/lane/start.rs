use crate::{config, lane, wire};
use dope_manifold::io;
use o3::data::bytes::write;

pub struct Hello {
    pub(crate) tls: Option<dope_tls::Client>,
    pub(crate) name: Option<String>,
    pub(crate) address: config::Address,
    pub(crate) after: Vec<lane::Check>,
    pub(crate) causes: cartel_core::Causes<crate::Error>,
}

#[derive(Clone)]
pub(crate) struct Check {
    pub(crate) bytes: zeroize::Zeroizing<Vec<u8>>,
    pub(crate) wanted: Box<str>,
}

impl Check {
    fn parse(&self, first: lane::First, bytes: &[u8]) -> Result<(), crate::Error> {
        let found = match bytes {
            [b'+' | b':' | b',' | b'(' | b'#', text @ .., b'\r', b'\n'] => text,
            _ => match first.reply(bytes).next()? {
                wire::Item::Text(text) => text,
                wire::Item::Error(text) => return Err(self.denied(text)),
                _ => return Err(self.denied(bytes)),
            },
        };
        if found == self.wanted.as_bytes() {
            Ok(())
        } else {
            Err(self.denied(found))
        }
    }

    fn denied(&self, text: &[u8]) -> crate::Error {
        crate::Error::Connect {
            wanted: self.wanted.clone(),
            found: match str::from_utf8(text) {
                Ok(value) => value.into(),
                Err(_binary) => text.escape_ascii().to_string().into_boxed_str(),
            },
        }
    }
}

pub(crate) struct Half {
    skim: lane::Skim,
    at: usize,
}

impl Half {
    const NEW: Self = Self {
        skim: lane::Skim::NEW,
        at: 0,
    };

    fn read<'a>(
        &mut self,
        input: &'a mut io::Input<'_>,
    ) -> Result<Option<(lane::First, &'a [u8])>, crate::Error> {
        use crate::lane::Seen;
        use std::mem::replace;
        let Self { skim, at } = replace(self, Self::NEW);
        match skim.feed(&input.bytes()[at..])? {
            Seen::More(count, skim) | Seen::Refused(count, _, skim) => {
                let at = at + count;
                *self = Self { skim, at };
                Ok(None)
            }
            Seen::End(count, first, _) => {
                let at = at + count;
                let bytes = input.take(at).ok_or(wire::Broken(at))?;
                Ok(Some((first, bytes)))
            }
        }
    }
}

pub(crate) enum Start {
    /// whether Redis tells on this connection what has changed of what was read there
    Send {
        is_told: bool,
    },
    Wait {
        is_met: bool,
        left: u8,
        half: Half,
    },
    After {
        index: usize,
        half: Half,
    },
}

/// the only question of version in this crate
fn met(first: lane::First, bytes: &[u8]) -> Result<(), crate::Error> {
    const LEAST: u32 = 7;
    let old = |found: &[u8]| crate::Error::Connect {
        wanted: "Redis 7 or later, or Valkey".into(),
        found: String::from_utf8_lossy(found).into(),
    };
    let mut reply = first.reply(bytes);
    let count = match reply.next()? {
        wire::Item::Map(count) => count,
        wire::Item::Error(text) if text.starts_with(b"NOPROTO") => return Err(old(text)),
        wire::Item::Error(text) if text.starts_with(b"ERR unknown command") => {
            return Err(old(text));
        }
        wire::Item::Error(text) => return Err(crate::Error::refused(text)),
        _ => return Err(wire::Broken::ODD.into()),
    };
    for _ in 0..count {
        if reply.text()? != b"version" {
            reply.skip()?;
            continue;
        }
        let version = reply.text()?;
        let major = version.split(|byte| *byte == b'.').next();
        let major = major.and_then(|major| str::from_utf8(major).ok()?.parse::<u32>().ok());
        return match major {
            Some(LEAST..) => Ok(()),
            _ => Err(old(version)),
        };
    }
    Err(wire::Broken::ODD.into())
}

fn check(first: lane::First, bytes: &[u8]) -> Result<(), crate::Error> {
    match first.reply(bytes).next()? {
        wire::Item::Error(text) => Err(crate::Error::refused(text)),
        wire::Item::Text(b"OK") if bytes.first() == Some(&b'+') => Ok(()),
        _ => Err(wire::Broken::ODD.into()),
    }
}

impl Start {
    fn write(
        hello: &lane::Hello,
        is_told: bool,
        out: &mut write::Window<'_>,
    ) -> Result<Self, crate::Error> {
        if let Some(login) = &hello.address.login {
            use crate::command::hello_auth;
            let user = match login.user.as_deref() {
                Some(user) => user,
                None => b"default",
            };
            hello_auth::<()>(user, login.password.as_slice()).write(out)?;
        } else {
            use crate::command;
            command::hello::<()>().write(out)?;
        }
        let mut left = 1;
        if let Some(db) = hello.address.database {
            use crate::command::select;
            select(i64::from(db)).write(out)?;
            left += 1;
        }
        if let Some(name) = &hello.name {
            use crate::command::client_setname;
            client_setname(name).write(out)?;
            left += 1;
        }
        if is_told {
            use crate::command::track;
            track().write(out)?;
            left += 1;
        }
        Ok(Self::Wait {
            is_met: false,
            left,
            half: Half::NEW,
        })
    }

    pub(crate) fn turn<'d, I: io::Io<'d, Peer = ()>>(
        &mut self,
        hello: &mut lane::Hello,
        io: &mut I,
    ) -> Result<bool, crate::Error> {
        use crate::Fault;
        self.drive(hello, io)
            .map_err(|cause| Fault::Denied(hello.causes.keep(cause)).into())
    }

    fn drive<'d, I: io::Io<'d, Peer = ()>>(
        &mut self,
        hello: &lane::Hello,
        io: &mut I,
    ) -> Result<bool, crate::Error> {
        if let Self::Send { is_told } = *self {
            let mut space = io.space();
            let mut out = space.lend().window();
            *self = Self::write(hello, is_told, &mut out)?;
            out.keep();
        }
        let (mut input, mut out) = io.split(());
        if let Self::Wait { is_met, left, half } = self {
            while *left != 0 {
                let Some((first, bytes)) = half.read(&mut input)? else {
                    return Ok(false);
                };
                if *is_met {
                    check(first, bytes)?;
                } else {
                    met(first, bytes)?;
                }
                *is_met = true;
                *left -= 1;
            }
        }
        let next = if let Self::After { index, half } = self {
            let Some((first, bytes)) = half.read(&mut input)? else {
                return Ok(false);
            };
            hello.after[*index].parse(first, bytes)?;
            *index + 1
        } else {
            0
        };
        if let Some(check) = hello.after.get(next) {
            if out.put(&check.bytes).is_err() {
                return Err(crate::Error::Room {
                    need: check.bytes.len(),
                    spare: out.left(),
                });
            }
            *self = Self::After {
                index: next,
                half: Half::NEW,
            };
            return Ok(false);
        }
        Ok(true)
    }
}
