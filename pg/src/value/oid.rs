use std::fmt;

/// a type of the server: its number, the number of its arrays, its name
#[derive(Clone, Copy)]
pub struct Oid {
    pub(crate) one: u32,
    pub(crate) many: u32,
    name: &'static str,
}

impl Oid {
    pub(crate) const BOOL: Self = Self::new(16, 1000, "boolean");
    pub(crate) const BYTEA: Self = Self::new(17, 1001, "bytea");
    pub(crate) const NAME: Self = Self::new(19, 1003, "name");
    pub(crate) const INT8: Self = Self::new(20, 1016, "bigint");
    pub(crate) const INT2: Self = Self::new(21, 1005, "smallint");
    pub(crate) const INT4: Self = Self::new(23, 1007, "integer");
    pub(crate) const TEXT: Self = Self::new(25, 1009, "text");
    pub(crate) const FLOAT4: Self = Self::new(700, 1021, "real");
    pub(crate) const FLOAT8: Self = Self::new(701, 1022, "double precision");
    pub(crate) const BPCHAR: Self = Self::new(1042, 1014, "character");
    pub(crate) const VARCHAR: Self = Self::new(1043, 1015, "character varying");
    pub(crate) const DATE: Self = Self::new(1082, 1182, "date");
    pub(crate) const TIME: Self = Self::new(1083, 1183, "time");
    pub(crate) const STAMP: Self = Self::new(1114, 1115, "timestamp");
    pub(crate) const ZONED: Self = Self::new(1184, 1185, "timestamp with time zone");
    pub(crate) const VOID: Self = Self::new(2278, 0, "void");
    pub(crate) const UUID: Self = Self::new(2950, 2951, "uuid");
    pub(crate) const JSONB: Self = Self::new(3802, 3807, "jsonb");
    pub(crate) const RANGE4: Self = Self::new(3904, 3905, "int4range");
    pub(crate) const RANGE8: Self = Self::new(3926, 3927, "int8range");
    const ALL: &[Self] = &[
        Self::BOOL,
        Self::BYTEA,
        Self::new(18, 1002, "\"char\""),
        Self::NAME,
        Self::INT8,
        Self::INT2,
        Self::INT4,
        Self::TEXT,
        Self::new(26, 1028, "oid"),
        Self::new(114, 199, "json"),
        Self::new(142, 143, "xml"),
        Self::new(650, 651, "cidr"),
        Self::FLOAT4,
        Self::FLOAT8,
        Self::new(790, 791, "money"),
        Self::new(829, 1040, "macaddr"),
        Self::new(869, 1041, "inet"),
        Self::BPCHAR,
        Self::VARCHAR,
        Self::DATE,
        Self::TIME,
        Self::STAMP,
        Self::ZONED,
        Self::new(1186, 1187, "interval"),
        Self::new(1266, 1270, "time with time zone"),
        Self::new(1560, 1561, "bit"),
        Self::new(1562, 1563, "bit varying"),
        Self::new(1700, 1231, "numeric"),
        Self::VOID,
        Self::UUID,
        Self::new(3614, 3643, "tsvector"),
        Self::JSONB,
        Self::RANGE4,
        Self::new(3906, 3907, "numrange"),
        Self::new(3908, 3909, "tsrange"),
        Self::new(3910, 3911, "tstzrange"),
        Self::new(3912, 3913, "daterange"),
        Self::RANGE8,
    ];

    const fn new(one: u32, many: u32, name: &'static str) -> Self {
        Self { one, many, name }
    }
}

/// a number of a type, shown by the type's name
pub(crate) struct Kind(pub(crate) u32);

impl fmt::Display for Kind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(number) = *self;
        for Oid { one, many, name } in Oid::ALL {
            if number == *one {
                return f.write_str(name);
            }
            if number == *many && number != 0 {
                return write!(f, "{name}[]");
            }
        }
        write!(f, "type {number} of this database")
    }
}
