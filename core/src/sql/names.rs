use crate::sql;
use o3::{
    data::bytes::{scan, text},
    proof::{Primal as _, decimal, outcome},
};
use std::num;

/// the columns of a model, written behind any prefix
pub struct Names<'a, const N: usize> {
    names: [(&'a str, &'a [&'a str]); N],
    bytes: usize,
    aliases: usize,
    width: num::NonZeroUsize,
    start: [num::NonZeroUsize; N],
}

impl<'a, const N: usize> Names<'a, N> {
    const fn label(index: usize) -> usize {
        2 + (index | 1).ilog10() as usize
    }

    pub const fn ordinal<const END: usize>(
        widths: &[num::NonZeroUsize; N],
        mut offset: num::NonZeroUsize,
        mut current: usize,
    ) -> Result<decimal::Number, outcome::Overload<usize, num::NonZeroUsize>> {
        const { assert!(END <= N) }
        let mut prior = widths.split_at(END).0;
        loop {
            let Some(sum) = offset.checked_add(current) else {
                return Err(outcome::Overload {
                    left: current,
                    right: offset,
                });
            };
            let Some((&width, rest)) = prior.split_first() else {
                return Ok(decimal::Number::literal(sum.get()));
            };
            offset = sum;
            current = width.get();
            prior = rest;
        }
    }

    pub const fn size<const ALIAS: bool>(
        &self,
        prefix: &str,
    ) -> Result<usize, outcome::Overload<usize, usize>> {
        let width = self.width.get();
        let Some(left) = prefix.len().checked_mul(width) else {
            return Err(outcome::Overload {
                left: prefix.len(),
                right: width,
            });
        };
        let right = if ALIAS { self.aliases } else { self.bytes };
        match left.checked_add(right) {
            Some(total) => Ok(total),
            None => Err(outcome::Overload { left, right }),
        }
    }

    pub const fn width(&self) -> num::NonZeroUsize {
        self.width
    }

    pub const fn start<const I: usize>(&self) -> num::NonZeroUsize {
        const { assert!(I < N) }
        self.start[I]
    }

    const fn before<'b>(fields: &'b [&'b str], key: &[u8]) -> Option<&'b [&'b str]> {
        let mut pending = fields;
        while let Some((&name, tail)) = pending.split_first() {
            if scan::Equal::matches(name.as_bytes(), key) {
                return Some(fields.split_at(fields.len() - pending.len()).0);
            }
            pending = tail;
        }
        None
    }

    const fn distinct<'b>(
        (prefix, mut fields): (&str, &'b [&'b str]),
        (other, peers): (&str, &'b [&'b str]),
    ) -> &'b [&'b str] {
        let shorter = prefix.len() < other.len();
        let (head, full, mut pending) = if shorter {
            (prefix, other, fields)
        } else {
            (other, prefix, peers)
        };
        let Some(extra) = scan::Equal::strip(full.as_bytes(), head.as_bytes()) else {
            return fields;
        };
        while let Some((&name, tail)) = pending.split_first() {
            if let Some(key) = scan::Equal::strip(name.as_bytes(), extra)
                && let Some(clear) = Self::before(if shorter { peers } else { fields }, key)
            {
                if shorter {
                    return fields.split_at(fields.len() - pending.len()).0;
                }
                if clear.is_empty() {
                    return clear;
                }
                fields = clear;
            }
            pending = tail;
        }
        fields
    }

    pub const fn new(
        names: [(&'a str, &'a [&'a str]); N],
        stored: &[&str],
    ) -> Result<Self, sql::Invalid> {
        let mut start = [num::NonZeroUsize::MIN; N];
        let mut next = num::NonZeroUsize::MIN;
        let (mut bytes, mut aliases) = (0usize, 0usize);
        let mut slots = start.as_mut_slice();
        while let Some((slot, rest)) = slots.split_first_mut() {
            let i = N - rest.len() - 1;
            let (prefix, fields) = names[i];
            let group = !prefix.is_empty();
            if fields.is_empty() || (!group && fields.len() != 1) {
                return Err(sql::Invalid::Width(i));
            }
            *slot = next;
            next = match next.checked_add(fields.len()) {
                Some(end) if end.get() <= i16::MAX as usize + 1 => end,
                _ => return Err(sql::Invalid::Width(i)),
            };
            slots = rest;
            let width = Self::label(i);
            let mut valid = if stored.is_empty() {
                fields
            } else {
                Self::distinct((prefix, fields), ("", stored))
            };
            if group {
                aliases += (width + 1) * fields.len();
                let mut peers = names.as_slice();
                while !valid.is_empty()
                    && let Some((&peer, rest)) = peers.split_first()
                {
                    if peer.0.is_empty() || N - peers.len() < i {
                        valid = Self::distinct((prefix, valid), peer);
                    }
                    peers = rest;
                }
            } else {
                aliases += width;
            }
            let mut column = 0;
            while let Some((&name, tail)) = valid.split_first() {
                let right = prefix.len() + name.len();
                let Some(next) = bytes.checked_add(right) else {
                    return Err(sql::Invalid::Overflow(outcome::Overload {
                        left: bytes,
                        right,
                    }));
                };
                bytes = next;
                valid = tail;
                if group {
                    aliases += Self::label(column);
                    if let Some(clear) = Self::before(tail, name.as_bytes()) {
                        valid = clear;
                    }
                }
                column += 1;
            }
            if column != fields.len() {
                return Err(sql::Invalid::Repeat { field: i, column });
            }
        }
        let Some(width) = num::NonZeroUsize::new(next.get() - 1) else {
            return Err(sql::Invalid::Width(0));
        };
        let right = width.get() * 3 - 1;
        let Some(bytes) = bytes.checked_add(right) else {
            return Err(sql::Invalid::Overflow(outcome::Overload {
                left: bytes,
                right,
            }));
        };
        Ok(Self {
            names,
            start,
            bytes,
            aliases: aliases + width.get() - 1,
            width,
        })
    }

    pub const fn join<const B: usize, const ALIAS: bool>(
        &self,
        prefix: &str,
    ) -> Result<text::Str<[u8; B]>, text::Size> {
        use o3::data::bytes::text::Joined;
        let mut out = Joined::BLANK;
        let mut groups = self.names.as_slice();
        let mut sep = "";
        while let Some((&(group, fields), rest)) = groups.split_first() {
            let digits;
            let label = if ALIAS {
                digits = decimal::Number::literal(N - groups.len());
                digits.as_str()
            } else {
                group
            };
            let nested = !group.is_empty();
            let mut pending = fields;
            while let Some((&column, tail)) = pending.split_first() {
                let result = if !ALIAS {
                    out.push(&[sep, prefix, "\"", label, column, "\""])
                } else if nested {
                    let sub = decimal::Number::literal(fields.len() - pending.len());
                    out.push(&[sep, prefix, "f", label, "_f", sub.as_str()])
                } else {
                    out.push(&[sep, prefix, "f", label])
                };
                if let Err(error) = result {
                    return Err(error);
                }
                sep = ",";
                pending = tail;
            }
            groups = rest;
        }
        out.finish()
    }
}
