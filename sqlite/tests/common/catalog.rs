use crate::common;
use cartel_sqlite::{Catalog, Entry, Limits, Memory, Results, Scan};
use dope_core::driver::schedule::LIMIT;

const ITEM_SCHEMA: &[&str] = &[
    "CREATE TABLE item (id INTEGER PRIMARY KEY, lookup_key INTEGER NOT NULL)",
    "CREATE UNIQUE INDEX item_by_key ON item (lookup_key)",
];

cartel_sqlite::sqlite_database! {
    #[catalog(version = 1, from_zero = ITEM_SCHEMA)]
    pub struct Vault;
    #[table("item")]
    pub struct Item { pub id: i64, pub lookup_key: i64 }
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
    #[catalog(version = 1, from_zero = ITEM_SCHEMA)]
    pub struct BrokenVault;
    const MISSING: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT missing FROM item", parameters: 0, columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog(version = 2, from_zero = ITEM_SCHEMA)]
    pub struct VaultTwo;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM item INDEXED BY item_by_key", parameters: 0, columns: 1,
    };
}

pub struct Interrupted;

impl Catalog for Interrupted {
    const SCHEMA: Option<&cartel_sqlite::Schema<'_>> = BrokenVault::SCHEMA;
    const STATEMENTS: &[Entry<'_>] = &{
        let mut entries = [VaultTwo::STATEMENTS[0]; LIMIT * 3 / 4];
        entries[entries.len() - 1] = BrokenVault::STATEMENTS[0];
        entries
    };
}

pub struct Malformed;

pub struct InvalidText<const NUL: bool>;

impl<const NUL: bool> Catalog for InvalidText<NUL> {
    const STATEMENTS: &[Entry<'_>] = &[
        Entry {
            sql: "🦀",
            parameters: 0,
            columns: 0,
        },
        Entry {
            sql: if NUL {
                "SELECT 1\0"
            } else {
                "\u{b}\u{85}\u{2004}\u{3000}"
            },
            parameters: 0,
            columns: 1,
        },
    ];
}

impl Catalog for Malformed {
    const STATEMENTS: &[Entry<'_>] = &[Entry {
        sql: UNICODE_TAIL_COMMANDS[0],
        parameters: 0,
        columns: 0,
    }];
}

pub struct Unauthorized;

impl Catalog for Unauthorized {
    const STATEMENTS: &[Entry<'_>] = &[Entry {
        sql: "SAVEPOINT \"__cartel\"",
        parameters: 0,
        columns: 0,
    }];
}

pub const LIMITS: Limits = Limits {
    scan: Scan {
        rows: 4,
        ..common::LIMITS.scan
    },
    ..common::LIMITS
};

pub const MEMORY: Option<Memory> = match common::MEMORY {
    Some(base) => Some(Memory {
        results: Results {
            rows: 4,
            ..base.results
        },
        ..base
    }),
    None => None,
};

pub const SEED_COMMANDS: &[&str] = &[
    "CREATE TABLE seed (id INTEGER PRIMARY KEY)",
    "INSERT INTO seed (id) VALUES (1)",
];

pub const STAGED_COMMANDS: &[&str] = &[
    "CREATE TABLE staged (value INTEGER NOT NULL); \t\r\n",
    "INSERT INTO staged (value) VALUES (2)",
    "INSERT INTO staged (value) VALUES (3)",
];

pub const BROKEN_COMMANDS: &[&str] = &["CREATE TABLE items (id INTEGER PRIMARY KEY)", "NOT SQL"];

pub const TAIL_COMMANDS: &[&str] = &["SELECT 1; SELECT 2"];
pub const UNICODE_TAIL_COMMANDS: &[&str] = &["SELECT '한'; SELECT 2"];

pub const STABLE_COMMANDS: &[&str] = &[
    "CREATE TABLE items (id INTEGER PRIMARY KEY)",
    "INSERT INTO items (id) VALUES (1)",
];

pub const DUPLICATE_COMMANDS: &[&str] =
    &[STABLE_COMMANDS[0], STABLE_COMMANDS[1], STABLE_COMMANDS[1]];

pub const EXPENSIVE_COMMANDS: &[&str] = &[
    "CREATE TABLE bounded (id INTEGER PRIMARY KEY)",
    "WITH RECURSIVE count(x) AS (
        VALUES(0) UNION ALL SELECT x + 1 FROM count WHERE x < 1000000
    ) INSERT INTO bounded SELECT x FROM count",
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

pub const OVERSIZED_COMMANDS: &[&str] = &[
    "CREATE TABLE local_install (payload BLOB NOT NULL)",
    "INSERT INTO local_install (payload) VALUES (zeroblob(16777216))",
];

pub const CONTENDED_COMMANDS: &[&str] = &["CREATE TABLE added (id INTEGER PRIMARY KEY)"];

pub const NUL_COMMANDS: &[&str] = &["SELECT\0 1"];
pub const EMPTY_COMMANDS: &[&str] = &["   "];
pub const PARAMETER_COMMANDS: &[&str] = &["CREATE TABLE parameter AS SELECT ?1"];
pub const ROW_COMMANDS: &[&str] = &["SELECT 1"];
pub const FORBIDDEN_COMMANDS: &[&[&str]] = &[&["BEGIN"], &["PRAGMA foreign_keys = OFF"]];

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Commands;
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Seed;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM seed",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Staged;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM staged; \t\r\n",
        parameters: 0,
        columns: 1,
    };
    const SUM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT sum(value) FROM staged",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Stable;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM items",
        parameters: 0,
        columns: 1,
    };
    const INSERT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "INSERT INTO items (id) VALUES (?1)",
        parameters: 1,
        columns: 0,
    };
    const SELECT_ITEM: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT id FROM items LIMIT 1",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Bounded;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM bounded",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Aggregate;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM aggregate_work",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Compact;
    const COUNT: cartel_sqlite::Entry = cartel_sqlite::Entry {
        sql: "SELECT count(*) FROM local_install",
        parameters: 0,
        columns: 1,
    };
}

cartel_sqlite::sqlite_database! {
    #[catalog]
    pub struct Readings;

    #[table("reading")]
    pub struct Reading {
        pub id: i64,
        #[column("bucket\"key")]
        pub bucket: i32,
        pub amount: i64,
    }

    impl Reading {
        pub fn put(id: i64, bucket: i32, value: i64) {
            Self::insert(|r| { r.id = id; r.bucket = bucket; r.amount = value; })
                .on_conflict(|r| r.id)
                .do_update(|r| r.amount = value)
        }

        pub fn sums(min: i64) -> Vec<(i32, Option<i64>)> {
            Self::group_by(|r| r.bucket)
                .having(|_row, group| group.count() >= min)
                .order_by(|r| r.bucket)
                .sum(|r| r.amount * 2)
        }

        pub fn ranks() -> Vec<(i64, i64)> {
            Self::select(|r| (r.id, Dialect::row_number().over(|w| w.partition_by(r.bucket).order_by(r.amount.desc()))))
                .order_by(|r| r.id).all()
        }

        pub fn copy_from(min: i64, offset: i64) {
            Self::insert_from(Self::join::<Reading>(|r, s| r.id == s.id && s.amount >= min), |dest, r, s| {
                dest.id = r.id + offset;
                dest.bucket = s.bucket;
                dest.amount = r.amount;
            })
        }

        pub fn neighbors() -> Vec<(i64, Option<i64>, Option<i64>)> {
            Self::select(|r| (r.id, lag(r.id, 1).over(|w| w.order_by(r.id)),
                lead(r.id, 1).over(|w| w.order_by(r.id)))).order_by(|r| r.id).all()
        }

        pub fn followers() -> Vec<(i64, i64)> {
            Self::filter(|r| not_exists(Reading::filter(|s| s.id < r.id && s.bucket == r.bucket)))
                .select(|r| (r.id, Reading::filter(|s| s.bucket == r.bucket).count()))
                .order_by(|r| r.id).all()
        }

        pub fn next_ids() -> Vec<(i64, Option<i64>)> {
            Self::left_join::<Reading>(|row, next| row.id + 1 == next.id)
                .select(|row, next| (row.id, next.id)).order_by(|row, _next| row.id).all()
        }

        pub fn selected(min: i64) -> Vec<i64> {
            let chosen = Self::filter(|r| r.amount >= min).select(|r| (r.id, r.bucket, r.amount)).cte();
            chosen.select(|r| r.id).union_all(Self::filter(|r| r.id == 3).select(|r| r.id))
                .order_by(|r| r.id).all()
        }
    }
}
