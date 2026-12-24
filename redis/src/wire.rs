use o3::{
    data::bytes::scan,
    proof::{decimal, width},
};

#[derive(Clone)]
pub struct Reply<'l> {
    rest: &'l [u8],
    first: Option<Item<'l>>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Item<'l> {
    Nil,
    Text(&'l [u8]),
    Big(&'l [u8]),
    Integer(i64),
    /// its value and its letters
    Double(f64, &'l [u8]),
    Boolean(bool),
    List(usize),
    Map(usize),
    Error(&'l [u8]),
}

#[derive(Clone, Copy)]
enum Part<'l> {
    Item(Item<'l>),
    Attr(usize),
}

/// what the line in front of an item says, and how wide that line is
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Head {
    Nil(u32),
    Line(u8, u32),
    Integer(u32, i64),
    Double(u32, f64),
    Boolean(u32, bool),
    Blob(u8, u32, usize),
    List(u8, u32, usize),
    Map(u32, usize),
    Attr(u32, usize),
}

pub(crate) struct Broken(pub(crate) usize);

impl Broken {
    /// whole, but nothing that belongs here
    pub(crate) const ODD: Self = Self(0);
}

impl From<Broken> for crate::Error {
    fn from(Broken(at): Broken) -> Self {
        Self::Broken { at }
    }
}

/// the number of a head, and what stands behind its line
fn number<T: width::Bitwidth, S: decimal::Sigils>(after: &[u8]) -> Option<(T, &[u8])> {
    use o3::proof::decimal::Prelude;
    let (number, rest) = decimal::Parsing::<T, S, decimal::Liberal, Prelude>::lead(after)?;
    Some((number, rest.strip_prefix(b"\r\n")?))
}

fn integer(bytes: &[u8]) -> Option<(usize, i64)> {
    let (_, after) = bytes.split_first()?;
    let (number, rest) = number::<i64, decimal::Signs>(after)?;
    Some((bytes.len() - rest.len(), number))
}

/// a text that lies whole, and what stands behind it
pub(crate) fn blob(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let [b'$', after @ ..] = bytes else {
        return None;
    };
    let (size, rest) = number::<usize, decimal::Signless>(after)?;
    let (text, tail) = rest.split_at_checked(size)?;
    Some((text, tail.strip_prefix(b"\r\n")?))
}

/// how far the letters of a line are a number
fn digits<T: width::Bitwidth, S: decimal::Sigils>(line: &[u8]) -> usize {
    use o3::proof::decimal::{Entire, Error};
    match decimal::Parsing::<T, S, decimal::Liberal, Entire>::parse(line) {
        Ok(_) => 0,
        Err(Error::Read(fault)) => fault.offset,
        Err(Error::End(_)) => line.len(),
    }
}

pub(crate) fn double(line: &[u8]) -> Option<f64> {
    str::from_utf8(line).ok()?.parse().ok()
}

fn is_big(line: &[u8]) -> bool {
    use o3::data::bytes::scan::{Class, DIGIT};
    let digits = match line {
        [b'-' | b'+', digits @ ..] => digits,
        _ => line,
    };
    !digits.is_empty() && Class::<DIGIT, true>::cut(digits).1.is_empty()
}

/// a head that is a line of its own
fn simple(tag: u8, after: &[u8]) -> Option<Head> {
    let (line, end, tail) = scan::Hit::find(after, b"\r\n").ok()?.parts();
    if end != b'\r' || tail.first() != Some(&b'\n') {
        return None;
    }
    let width = line.len() as u32 + 3;
    Some(match (tag, line) {
        (b'+' | b'-', _) => Head::Line(tag, width),
        (b'(', _) if is_big(line) => Head::Line(tag, width),
        (b',', _) => Head::Double(width, double(line)?),
        _ => return None,
    })
}

fn above(tag: u8, width: u32, count: usize) -> Option<Head> {
    Some(match tag {
        b'=' if count < 4 => return None,
        b'$' | b'!' | b'=' => Head::Blob(tag, width, count),
        b'%' => Head::Map(width, count),
        b'|' => Head::Attr(width, count.checked_mul(2)?),
        _ => Head::List(tag, width, count),
    })
}

/// a head that lies whole and is right
#[inline]
pub(crate) fn whole(bytes: &[u8]) -> Option<Head> {
    let (&tag, after) = bytes.split_first()?;
    match tag {
        b':' => {
            let (width, number) = integer(bytes)?;
            Some(Head::Integer(width as u32, number))
        }
        b'$' | b'*' | b'!' | b'=' | b'%' | b'~' | b'>' | b'|' => {
            let (count, rest) = number::<usize, decimal::Signless>(after)?;
            above(tag, (bytes.len() - rest.len()) as u32, count)
        }
        b'_' => after.starts_with(b"\r\n").then_some(Head::Nil(3)),
        b'#' if after.starts_with(b"t\r\n") => Some(Head::Boolean(4, true)),
        b'#' if after.starts_with(b"f\r\n") => Some(Head::Boolean(4, false)),
        _ => simple(tag, after),
    }
}

pub(crate) fn head(bytes: &[u8], at: usize, searched: &mut usize) -> Result<Option<Head>, Broken> {
    if *searched == 0
        && let head @ Some(_) = whole(bytes)
    {
        return Ok(head);
    }
    part(bytes, at, searched)
}

/// a head that comes in parts, or where it is broken
#[cold]
fn part(bytes: &[u8], at: usize, searched: &mut usize) -> Result<Option<Head>, Broken> {
    let Some((&tag, after)) = bytes.split_first() else {
        return Ok(None);
    };
    if !b"+-:$*_,#!=(%~>|".contains(&tag) {
        return Err(Broken(at));
    }
    let pending = after.get(*searched..).ok_or(Broken(at))?;
    let Ok(hit) = scan::Hit::find(pending, b"\r\n") else {
        *searched = after.len();
        return Ok(None);
    };
    let (prefix, end, tail) = hit.parts();
    let line = &after[..*searched + prefix.len()];
    let cr = at + 1 + line.len();
    match (end, tail) {
        (b'\r', []) => {
            *searched = line.len();
            Ok(None)
        }
        (b'\r', [b'\n', ..]) => {
            if let head @ Some(_) = whole(bytes) {
                return Ok(head);
            }
            let right = match tag {
                b':' => digits::<i64, decimal::Signs>(line),
                b'+' | b'-' | b'_' | b'#' | b',' | b'(' => 0,
                _ => digits::<usize, decimal::Signless>(line),
            };
            Err(Broken(at + 1 + right))
        }
        (b'\r', _) => Err(Broken(cr + 1)),
        _ => Err(Broken(cr)),
    }
}

pub(crate) fn trailer(bytes: &[u8], at: usize) -> Result<(), Broken> {
    match bytes {
        [] | [b'\r'] | [b'\r', b'\n'] => Ok(()),
        [b'\r', ..] => Err(Broken(at + 1)),
        _ => Err(Broken(at)),
    }
}

impl Head {
    pub(crate) const fn width(self) -> usize {
        let (Self::Nil(width)
        | Self::Line(_, width)
        | Self::Integer(width, _)
        | Self::Double(width, _)
        | Self::Boolean(width, _)
        | Self::Blob(_, width, _)
        | Self::List(_, width, _)
        | Self::Map(width, _)
        | Self::Attr(width, _)) = self;
        width as usize
    }

    /// the letters between the sign of a line and its end
    pub(crate) fn letters(line: &[u8]) -> &[u8] {
        match line {
            [_, letters @ .., _, _] => letters,
            _ => b"",
        }
    }

    fn cut(self, bytes: &[u8], start: usize) -> Result<(Part<'_>, &[u8]), Broken> {
        let (line, rest) = bytes.split_at_checked(self.width()).ok_or(Broken(start))?;
        let item = match self {
            Self::Blob(tag, _, size) => {
                let at = start - rest.len();
                let (text, rest) = rest.split_at_checked(size).ok_or(Broken(start))?;
                let Some(tail) = rest.strip_prefix(b"\r\n") else {
                    let end = rest.get(..2).ok_or(Broken(start))?;
                    return Err(trailer(end, at + size).err().unwrap_or(Broken(start)));
                };
                let item = match (tag, text) {
                    (b'!', _) => Item::Error(text),
                    (b'=', [_, _, _, b':', value @ ..]) => Item::Text(value),
                    (b'=', _) => return Err(Broken(at + 3)),
                    _ => Item::Text(text),
                };
                return Ok((Part::Item(item), tail));
            }
            Self::Nil(_) => Item::Nil,
            Self::Line(b'-', _) => Item::Error(Self::letters(line)),
            Self::Line(b'(', _) => Item::Big(Self::letters(line)),
            Self::Line(..) => Item::Text(Self::letters(line)),
            Self::Integer(_, n) => Item::Integer(n),
            Self::Double(_, n) => Item::Double(n, Self::letters(line)),
            Self::Boolean(_, b) => Item::Boolean(b),
            Self::List(_, _, n) => Item::List(n),
            Self::Map(_, n) => Item::Map(n),
            Self::Attr(_, n) => return Ok((Part::Attr(n), rest)),
        };
        Ok((Part::Item(item), rest))
    }
}

impl Item<'_> {
    pub fn wrong<T>(self, wanted: &'static str) -> Result<T, crate::Error> {
        let found = match self {
            Self::Nil => "nil",
            Self::Text(_) => "text",
            Self::Big(_) => "big number",
            Self::Integer(_) => "integer",
            Self::Double(..) => "double",
            Self::Boolean(_) => "boolean",
            Self::List(_) => "list",
            Self::Map(_) => "map",
            Self::Error(text) => return Err(crate::Error::refused(text)),
        };
        Err(crate::Error::Form { wanted, found })
    }

    pub(crate) fn count(self, at: usize) -> Result<usize, Broken> {
        match self {
            Self::Map(n) => n.checked_mul(2).ok_or(Broken(at + 1)),
            Self::List(n) => Ok(n),
            _ => Ok(0),
        }
    }
}

impl<'l> Reply<'l> {
    pub fn new(bytes: &'l [u8]) -> Self {
        Self {
            rest: bytes,
            first: None,
        }
    }

    pub(crate) const fn whole(item: Item<'l>) -> Self {
        Self {
            rest: &[],
            first: Some(item),
        }
    }

    pub(crate) fn seen(head: Head, bytes: &'l [u8]) -> Self {
        match head.cut(bytes, bytes.len()) {
            Ok((Part::Item(item), rest)) => Self {
                rest,
                first: Some(item),
            },
            _ => Self::new(bytes),
        }
    }

    pub fn lines(&mut self) -> Result<impl Iterator<Item = (&'l [u8], Self)>, crate::Error> {
        Ok(self.text()?.split(|&b| b == b'\n').filter_map(|line| {
            let (key, _, value) = scan::Hit::find(line, b":").ok()?.parts();
            let rest = match value.strip_suffix(b"\r") {
                Some(trimmed) => trimmed,
                None => value,
            };
            Some((key, Self::whole(Item::Text(rest))))
        }))
    }

    pub fn text(&mut self) -> Result<&'l [u8], crate::Error> {
        if let Some(text) = self.blob() {
            return Ok(text);
        }
        match self.next()? {
            Item::Text(text) | Item::Big(text) | Item::Double(_, text) => Ok(text),
            other => other.wrong("text"),
        }
    }

    pub fn pairs(&mut self) -> Result<usize, crate::Error> {
        match self.next()? {
            Item::Map(n) => Ok(n),
            Item::List(n) if n != 0 && matches!(self.peek()?, Item::List(_)) => Ok(n),
            Item::List(n) if n.is_multiple_of(2) => Ok(n / 2),
            other => other.wrong("name and value pairs"),
        }
    }

    /// the name of the next of these pairs, which may be a list of its own
    pub fn name(&mut self) -> Result<&'l [u8], crate::Error> {
        if let Item::List(_) = self.peek()? {
            self.list(2)?;
        }
        self.text()
    }

    /// so many values, which may be the one row of a list of rows
    pub fn list(&mut self, width: usize) -> Result<(), crate::Error> {
        let mut item = self.next()?;
        if width > 1 && item == Item::List(1) && matches!(self.peek()?, Item::List(_)) {
            item = self.next()?;
        }
        match item {
            Item::List(n) if n == width => Ok(()),
            Item::Map(n) if n.checked_mul(2) == Some(width) => Ok(()),
            other => other.wrong("a list of the declared width"),
        }
    }

    pub fn is_done(&self) -> bool {
        self.first.is_none() && self.rest.is_empty()
    }

    pub(crate) const fn left(&self) -> usize {
        self.rest.len()
    }

    pub fn skip(&mut self) -> Result<(), crate::Error> {
        self.pass(1)?;
        Ok(())
    }

    pub fn peek(&mut self) -> Result<Item<'l>, crate::Error> {
        if let Some(item) = self.first {
            return Ok(item);
        }
        let item = self.next()?;
        self.first = Some(item);
        Ok(item)
    }

    /// takes a nil if one stands here
    pub(crate) fn nil(&mut self) -> Result<bool, crate::Error> {
        let is_nil = matches!(self.peek()?, Item::Nil);
        if is_nil {
            self.first = None;
        }
        Ok(is_nil)
    }

    pub(crate) fn blob(&mut self) -> Option<&'l [u8]> {
        match self.first {
            None => {
                let (text, rest) = blob(self.rest)?;
                self.rest = rest;
                Some(text)
            }
            Some(Item::Text(text)) => {
                self.first = None;
                Some(text)
            }
            Some(_) => None,
        }
    }

    fn part(&mut self, start: usize) -> Result<Part<'l>, Broken> {
        if let Some(item) = self.first.take() {
            return Ok(Part::Item(item));
        }
        let at = start - self.rest.len();
        let head = head(self.rest, at, &mut 0)?.ok_or(Broken(start))?;
        let (part, rest) = head.cut(self.rest, start)?;
        self.rest = rest;
        Ok(part)
    }

    pub(crate) fn pass(&mut self, mut open: usize) -> Result<Option<&'l [u8]>, Broken> {
        let start = self.rest.len();
        let mut refusal = None;
        while open != 0 {
            let at = start - self.rest.len();
            let count = match self.part(start)? {
                Part::Attr(n) => n + 1,
                Part::Item(item) => {
                    if let Item::Error(text) = item {
                        refusal.get_or_insert(text);
                    }
                    item.count(at)?
                }
            };
            open = (open - 1).checked_add(count).ok_or(Broken(at))?;
        }
        Ok(refusal)
    }

    #[expect(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Item<'l>, crate::Error> {
        if let Some(text) = self.blob() {
            return Ok(Item::Text(text));
        }
        let start = self.rest.len();
        loop {
            match self.part(start)? {
                Part::Item(item) => return Ok(item),
                Part::Attr(n) => {
                    self.pass(n)?;
                }
            }
        }
    }
}
