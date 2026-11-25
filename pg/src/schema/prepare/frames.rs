use crate::protocol::encode;

pub(super) struct Lengths {
    pub(super) parse: i32,
    pub(super) describe: i32,
    pub(super) wire: usize,
}

pub(super) const fn add(
    scope: encode::Scope,
    current: usize,
    added: usize,
) -> Result<usize, encode::Error> {
    match current.checked_add(added) {
        Some(total) => Ok(total),
        None => Err(encode::Error::LengthOverflow {
            scope,
            current,
            additional: added,
        }),
    }
}

pub(super) const fn statement_lengths(
    name: &str,
    sql: &str,
    oids: &[u32],
) -> Result<Lengths, encode::Error> {
    // Safe slices occupy at most isize::MAX bytes. Each terminated string and
    // the OID slice's byte size fit usize; additions retain the wire field order.
    let fields = [name.len() + 1, sql.len() + 1, 2, std::mem::size_of_val(oids)];
    let mut rest = fields.as_slice();
    let mut parse = 4;
    while let Some((&field, tail)) = rest.split_first() {
        parse = match add(encode::Scope::Frame, parse, field) {
            Ok(total) => total,
            Err(error) => return Err(error),
        };
        rest = tail;
    }
    let length = match encode::wire_length(parse) {
        Ok(length) => length,
        Err(error) => return Err(error),
    };
    // Describe is at least two bytes shorter than the admitted Parse frame.
    let describe = name.len() + 6;
    Ok(Lengths {
        parse: length,
        describe: describe as i32,
        wire: parse + describe + 2,
    })
}

pub(super) const fn write_statement(
    out: &mut &mut [u8],
    name: &str,
    sql: &str,
    mut oids: &[u32],
    lengths: Lengths,
) {
    use encode::put;

    put(out, b"P");
    put(out, &lengths.parse.to_be_bytes());
    put(out, name.as_bytes());
    put(out, &[0]);
    put(out, sql.as_bytes());
    put(out, &[0]);
    put(out, &(oids.len() as i16).to_be_bytes());
    while let Some((&oid, rest)) = oids.split_first() {
        put(out, &oid.to_be_bytes());
        oids = rest;
    }
    put(out, b"D");
    put(out, &lengths.describe.to_be_bytes());
    put(out, b"S");
    put(out, name.as_bytes());
    put(out, &[0]);
}
