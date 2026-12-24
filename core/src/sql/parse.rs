const fn is_word(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'$' | 0x80..)
}

pub(super) const fn token<'a, const LITE: bool>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let mut text = *input;
    loop {
        match text {
            [] => return None,
            [b' ' | b'\t'..=b'\r', rest @ ..] | [0xef, 0xbb, 0xbf, rest @ ..] => text = rest,
            [b'-', b'-', rest @ ..] => {
                text = rest;
                while let [c, tail @ ..] = text {
                    text = tail;
                    if *c == b'\n' || !LITE && *c == b'\r' {
                        break;
                    }
                }
            }
            [b'/', b'*', rest @ ..] => {
                text = rest;
                let mut depth = 1;
                while depth != 0 {
                    text = match text {
                        [b'*', b'/', tail @ ..] => {
                            depth -= 1;
                            tail
                        }
                        [b'/', b'*', tail @ ..] if !LITE => {
                            depth += 1;
                            tail
                        }
                        [_, tail @ ..] => tail,
                        [] => return None,
                    };
                }
            }
            _ => break,
        }
    }
    let escapes = !LITE && matches!(text, [b'E' | b'e', b'\'', ..]);
    let start = text;
    if escapes {
        text = text.split_at(1).1;
    }
    let [first, tail @ ..] = text else {
        return None;
    };
    let mut rest = tail;
    if matches!(*first, b'\'' | b'"') || LITE && matches!(*first, b'`' | b'[') {
        let close = if *first == b'[' { b']' } else { *first };
        while let [c, tail @ ..] = rest {
            rest = tail;
            if *c == close {
                if close != b']'
                    && let [next, after @ ..] = rest
                    && *next == close
                {
                    rest = after;
                    continue;
                }
                break;
            }
            if escapes
                && *c == b'\\'
                && let [_, after @ ..] = rest
            {
                rest = after;
            }
        }
    } else if *first == b'$' && !LITE && !matches!(rest, [b'0'..=b'9', ..]) {
        while let [c, tail @ ..] = rest
            && is_word(*c)
            && *c != b'$'
        {
            rest = tail;
        }
        if let [b'$', tail @ ..] = rest {
            let tag = text.split_at(text.len() - tail.len()).0;
            rest = tail;
            while let [_, after @ ..] = rest {
                use o3::data::bytes::scan::Equal;
                if let Some(end) = Equal::strip(rest, tag) {
                    rest = end;
                    break;
                }
                rest = after;
            }
        }
    } else if is_word(*first) {
        while let [c, tail @ ..] = rest
            && is_word(*c)
        {
            rest = tail;
        }
    }
    *input = rest;
    Some(start.split_at(start.len() - rest.len()).0)
}

pub(super) const fn is_among(key: &[u8], words: &str) -> bool {
    let mut words = words.as_bytes();
    while let Some(word) = token::<false>(&mut words) {
        if key.eq_ignore_ascii_case(word) {
            return true;
        }
    }
    false
}

pub(super) const fn is_dml(key: &[u8]) -> bool {
    is_among(key, "INSERT DELETE MERGE UPDATE")
}

pub(super) const fn bare(name: &[u8]) -> &[u8] {
    match name {
        [b'"', name @ .., b'"'] => name,
        name => name,
    }
}

pub(super) const fn is_name(word: &[u8]) -> bool {
    matches!(word, [b'"' | b'_' | b'a'..=b'z' | b'A'..=b'Z' | 0x80.., ..])
}
