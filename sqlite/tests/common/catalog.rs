use crate::common;
use cartel_sqlite::{Catalog, Entry, Limits, Memory, Results, Scan};

const ITEM_SCHEMA: &[&str] = &[
    "CREATE TABLE item (id INTEGER PRIMARY KEY, lookup_key INTEGER NOT NULL)",
    "CREATE UNIQUE INDEX item_by_key ON item (lookup_key)",
];

cartel_sqlite::sqlite_database! {
    #[catalog(version = 1, from_zero = ITEM_SCHEMA)]
    pub struct Vault;
    #[table("item")]
    pub struct Item { #[pk] pub id: i64, pub lookup_key: i64 }
    impl Item {
        pub fn add(id: i64, key: i64) {
            Self::insert(|row| { row.id = id; row.lookup_key = key; })
        }
        pub fn id_for(key: i64) -> i64 {
            Self::filter(|row| row.lookup_key == key).select(|row| row.id).value()
        }
    }
}

cartel_sqlite::sqlite_database! {
    #[catalog(version = 2, from_zero = ITEM_SCHEMA)]
    pub struct VaultTwo;
    const COUNT: Entry = Entry::new("SELECT count(*) FROM item INDEXED BY item_by_key", 0, 1);
}

pub struct BrokenVault<const N: usize = 1>;

impl<const N: usize> Catalog for BrokenVault<N> {
    const SCHEMA: Option<&cartel_sqlite::Schema<'_>> = Vault::SCHEMA;
    const STATEMENTS: &[Entry<'_>] = &{
        let mut entries = [VaultTwo::STATEMENTS[0]; N];
        entries[N - 1] = Entry::new("SELECT missing FROM item", 0, 1);
        entries
    };
}

pub struct Malformed;

pub struct InvalidText<const NUL: bool>;

impl<const NUL: bool> Catalog for InvalidText<NUL> {
    const STATEMENTS: &[Entry<'_>] = &[
        Entry::new("🦀", 0, 0),
        Entry::new(
            if NUL {
                "SELECT 1\0"
            } else {
                "\u{b}\u{85}\u{2004}\u{3000}"
            },
            0,
            1,
        ),
    ];
}

impl Catalog for Malformed {
    const STATEMENTS: &[Entry<'_>] = &[Entry::new(UNICODE_TAIL_COMMANDS[0], 0, 0)];
}

pub struct Unauthorized;

impl Catalog for Unauthorized {
    const STATEMENTS: &[Entry<'_>] = &[Entry::new("SAVEPOINT \"__cartel\"", 0, 0)];
}

pub const LIMITS: Limits = Limits {
    scan: Scan {
        rows: 4,
        ..common::LIMITS.scan
    },
    ..common::LIMITS
};

pub const MEMORY: Memory = Memory {
    results: Results {
        rows: 4,
        ..common::MEMORY.results
    },
    ..common::MEMORY
};

pub const STAGED_COMMANDS: &[&str] = &[
    "CREATE TABLE staged (value INTEGER NOT NULL); \t\r\n",
    "INSERT INTO staged (value) VALUES (2)",
    "INSERT INTO staged (value) VALUES (3)",
];

pub const STABLE_SQL: &[&std::ffi::CStr; 2] = &[
    c"CREATE TABLE items (id INTEGER PRIMARY KEY)",
    c"INSERT INTO items (id) VALUES (1)",
];
pub const STABLE_COMMANDS: &[&str] = &{
    let pair = (STABLE_SQL[0].to_str(), STABLE_SQL[1].to_str());
    assert!(matches!(pair, (Ok(_), Ok(_))));
    match pair {
        (Ok(table), Ok(insert)) => [table, insert],
        _ => ["", ""],
    }
};
pub const ITEMS_TABLE: &str = STABLE_COMMANDS[0];
pub const BROKEN_COMMANDS: &[&str] = &[ITEMS_TABLE, "NOT SQL"];

pub const UNICODE_TAIL_COMMANDS: &[&str] = &["SELECT '한'; SELECT 2"];

pub const DUPLICATE_COMMANDS: &[&str] =
    &[STABLE_COMMANDS[0], STABLE_COMMANDS[1], STABLE_COMMANDS[1]];

pub const EXPENSIVE_COMMANDS: &[&str] = &[
    SINGLE_WORK_COMMANDS[0],
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000000
    ) INSERT INTO aggregate_work SELECT x FROM count",
];

pub const SINGLE_WORK_COMMANDS: &[&str] = &[
    "CREATE TABLE aggregate_work (id INTEGER PRIMARY KEY)",
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000
    ) INSERT INTO aggregate_work SELECT x FROM count",
];

pub const AGGREGATE_WORK_COMMANDS: &[&str] = &[
    SINGLE_WORK_COMMANDS[0],
    SINGLE_WORK_COMMANDS[1],
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000
    ) INSERT INTO aggregate_work SELECT x + 1001 FROM count",
];

pub const SHORT_WORK_COMMANDS: &[&str] =
    &["CREATE TABLE IF NOT EXISTS short_work (id INTEGER PRIMARY KEY)"; 32_768];

pub const CONTENDED_COMMANDS: &[&str] = &["CREATE TABLE added (id INTEGER PRIMARY KEY)"];

pub const NUL_COMMANDS: &[&str] = &["SELECT\0 1"];
pub const EMPTY_SQL: &[&str] = &["", "   ", "-- comment"];
pub const PARAMETER_COMMANDS: &[&str] = &["CREATE TABLE parameter AS SELECT ?1"];
pub const ROW_COMMANDS: &[&str] = &["SELECT 1"];
pub const FORBIDDEN_COMMANDS: &[&[&str]] = &[&["BEGIN"], &["PRAGMA foreign_keys = OFF"]];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Commands;
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Staged;
    const TOTALS: Entry = Entry::new("SELECT count(*), sum(value) FROM staged; \t\r\n", 0, 2);
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Stable;
    const COUNT: Entry = Entry::new("SELECT count(*) FROM items", 0, 1);
    impl Stable {
        #[query(command)]
        pub(crate) fn insert(id: i64) {
            ("INSERT INTO items (id) VALUES (?1)", (id,))
        }
    }
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Aggregate;
    const COUNT: Entry = Entry::new("SELECT count(*) FROM aggregate_work", 0, 1);
}

type Single = f32;

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Readings;

    pub struct Reading {
        #[pk]
        pub id: i64,
        #[pk]
        #[column("bucket\"key")]
        pub bucket: i32,
        pub amount: i64,
    }

    impl Reading {
        pub fn ratios(id: i64, bucket: i32, n: i64, d: Single) -> ((Option<i64>, Option<i64>), (Option<Single>, Option<Single>), (i64, Single)) {
            Self::filter(|r| r.id == id && r.bucket == bucket).select(|r| (
                (r.amount / n, r.amount % n), (1.0_f32 / d, 1.0_f32 % d), (r.amount / -2, d / 2.0),
            )).value()
        }

        pub fn put(id: i64, bucket: i32, value: i64) {
            Self::insert(|r| { r.id = id; r.bucket = bucket; r.amount = value; })
                .on_conflict(|r| (r.id, r.bucket))
                .do_update(|r| r.amount = value)
        }

        pub fn sums(min: i64) -> Vec<(i32, Option<i64>)> {
            Self::group_by(|r#r| r.bucket)
                .having(|_row, group| r#group.count() >= min)
                .order_by(|r| r.bucket)
                .sum(|r| r.amount * 2)
        }

        pub fn count_from(offset: i64) -> i64 {
            Self::offset(offset).count()
        }

        pub fn windows() -> cartel_sqlite::Rows<(i64, (i64, i64), (Option<i64>, Option<i64>), Option<i64>)> {
            Self::left_join::<Reading>(|r, next| r.id + 1 == next.id).select(|r, next| (r.id,
                (row_number().over(|w| w.order_by(1).order_by(r.id).order_by(r.bucket)),
                 Dialect::row_number().over(|r#w| w.partition_by(r.bucket).order_by_desc(r.amount).order_by(r.id))),
                (lag(r.id, 1).over(|r#next| next.order_by(1).order_by(r.id).order_by(r.bucket)),
                 lead(r.id, 1).over(|w| w.order_by((0_i64 - r.id).desc()).order_by(r.bucket))),
                next.id,
            )).order_by(|r, _next| r.id).order_by(|r, _next| r.bucket).rows()
        }

        pub fn copy_from(min: i64, offset: i64) -> u64 {
            Self::insert_from(Self::join::<Reading>(|r, s| r.id == s.id && s.amount >= min), |dest, r, s| {
                dest.id = r.id + offset;
                dest.bucket = s.bucket;
                dest.amount = r.amount;
            })
        }

        pub fn followers() -> cartel_sqlite::Rows<(i64, i64)> {
            Self::filter(|r#r| not_exists(Reading::filter(|r#s| s.id < r.id && s.bucket == r.bucket)))
                .select(|r| (r.id, Reading::filter(|s| s.bucket == r.bucket).count()))
                .order_by(|r| r.id).rows()
        }

        pub fn chain(narrow: Single, wide: f64) -> Vec<((Self, Self, Self, Option<Self>), (u32, f32))> {
            Self::filter(|r| r.id == 1 && narrow == 0.1 && wide == 0.1 && narrow == 0.1_f32)
                .join::<Reading>(|a, b| a.id + 1 == b.id)
                .join::<Reading>(|_a, b, c| b.id + 1 == c.id)
                .left_join::<Reading>(|_a, _b, c, d| c.id + 1 == d.id)
                .select(|joined| (joined, (4_294_967_295_u32, -0.0_f32))).all()
        }

        pub fn selected(min: i64) -> cartel_sqlite::Rows<i64> {
            let r#chosen = Self::filter(|r| r.amount >= min).select(|r| (r.id, r.bucket, r.amount)).cte();
            chosen.filter(|r| r.id <= 3).select(|r| r.id)
                .union(chosen.filter(|r| r.id >= 3).select(|r| r.id))
                .union_all(Self::filter(|r| r.id == 3).select(|r| r.id))
                .order_by(|r| r.id).rows()
        }
    }
}
