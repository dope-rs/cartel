//! what the macros write for SQLite, and what it makes of that: here stands the whole grammar

pub mod common;

use sqlite::Query as _;

#[derive(sqlite::Table, Clone, Debug, PartialEq)]
pub struct Task {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub note: Option<String>,
    pub n: i32,
    pub rate: f64,
    pub done: bool,
}

/// some of its columns
#[derive(Debug, PartialEq)]
pub struct Part {
    pub id: i64,
    pub text: String,
}

pub struct Search {
    pub done: Option<bool>,
    pub detail: Option<String>,
    pub after: i64,
}

#[sqlite::queries]
impl Task {
    pub fn all() -> Vec<Self> {
        Self::select()
    }

    pub fn find(id: i64) -> Option<Self> {
        Self::select().filter(|t| t.id == id)
    }

    pub fn page(n: i32, after: i64) -> Vec<(i64, String)> {
        Self::select(|t| (t.id, t.detail))
            .filter(|t| t.n == n)
            .filter(|t| t.id > after)
            .order_by(|t| (t.note, t.id.desc()))
            .limit(20)
            .offset(after)
    }

    pub fn rest(from: i64) -> Vec<Part> {
        Self::select(|t| Part {
            id: t.id,
            text: t.detail,
        })
        .order_by(|t| t.id)
        .offset(from)
    }

    pub fn search(q: &Search) -> Vec<i64> {
        Self::select(|t| t.id)
            .filter(|t| q.done.is_null() || t.done == q.done)
            .filter(|t| t.detail == &q.detail || (&q.detail).is_null())
            .filter(|t| t.id > q.after)
    }

    pub fn joined() -> Vec<(Self, Option<TaskNote>)> {
        Self::select().left_join::<TaskNote>(|t, n| t.id == n.id)
    }

    pub fn sides() -> Vec<(Option<i64>, Option<i64>, Option<i64>, i64)> {
        Self::select(|a, b, c, d| (a.id, b.id, c.id, d.id))
            .right_join::<Self>(|a, b| a.id == b.id)
            .full_join::<Self>(|a, b, c| b.id == c.id)
            .right_join::<Self>(|a, b, c, d| c.id == d.id)
    }

    pub fn groups() -> Vec<(Option<String>, i64, Option<i64>)> {
        Self::select(|t| (t.note, count(), sum(t.n)))
            .group_by(|t| t.note)
            .having(|t| count() > 1)
    }

    pub fn sets() -> Vec<i64> {
        Self::select_distinct(|t| t.id)
            .except(
                Self::select(|t| t.id)
                    .intersect(Self::select(|t| t.id).union_all(Self::select(|t| t.id))),
            )
            .order_by(|t| t.id.desc().nulls_last())
            .limit(5)
    }

    pub fn known(id: i64) -> Vec<(i64, bool)> {
        let one = with(Self::select().filter(|t| t.id == id));
        one.select(|t| (t.id, exists(Self::select(|x| x.id).filter(|x| x.id > t.id))))
            .union(Self::select(|t| (t.id, t.done)))
            .order_by(|t| t.id)
    }

    pub fn is_known(id: i64) -> bool {
        exists(Self::select(|t| 1).filter(|t| t.id == id))
    }
}

/// the same table to write, and its schema
#[derive(sqlite::Table)]
#[table("tasks")]
pub struct Edit {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub note: Option<String>,
    pub n: i32,
    pub rate: f64,
    pub done: bool,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE tasks(id INTEGER PRIMARY KEY,description TEXT NOT NULL,note TEXT,n INTEGER NOT NULL DEFAULT 7,
     rate REAL NOT NULL,done INTEGER NOT NULL DEFAULT 1,UNIQUE(description,n))",
    "CREATE TABLE task_notes(id INTEGER PRIMARY KEY,text TEXT,state TEXT NOT NULL DEFAULT 'open')",
    r#"CREATE TABLE """log"""(type INTEGER NOT NULL,home_street TEXT NOT NULL,home_city TEXT)"#,
    r#"INSERT INTO """log""" VALUES(3,'a',NULL)"#,
])])]
impl Edit {
    pub fn insert(task: &Edit) {
        Self::insert(task)
    }

    pub fn put(id: i64, note: Option<&str>) -> u64 {
        Self::insert(|t| {
            t.id = id;
            t.detail = "it's";
            t.note = note;
            t.n = -1;
            t.rate = 1.5;
            t.done = false;
        })
        .on_conflict(|t| (t.detail, t.n))
        .do_update(|t, new| {
            t.detail = new.detail;
            t.n = t.n + 1;
        })
        .filter(|t, new| t.detail != new.detail)
    }

    pub fn copy(from: i64) -> u64 {
        Self::insert(
            |t| (t.id, t.detail, t.rate),
            Self::select(|t| (t.id + 10, t.detail, t.rate * 2.0)).filter(|t| t.id >= from),
        )
        .on_conflict()
        .do_nothing()
    }

    pub fn twice() -> u64 {
        TaskNote::insert(|n| n.id, Self::select(|t| t.id))
            .on_conflict(|n| n.id)
            .do_update(|n, new| n.id = new.id)
    }

    pub fn edit(id: i64, detail: &str) -> Option<(i64, String)> {
        Self::update(|t| (t.detail = detail, t.done = !t.done))
            .filter(|t| t.id == Self::select(|x| max(x.id)).filter(|x| x.id < id))
            .returning(|t| (t.id, t.detail))
    }

    pub fn take() -> u64 {
        Self::update(|t, n| t.note = n.text)
            .from::<TaskNote>()
            .filter(|t, n| t.id == n.id)
    }

    pub fn drop(id: i64) -> Vec<Self> {
        Self::delete().filter(|t| t.id == id).returning()
    }
}

/// the same to look at: values, folds and windows
#[derive(sqlite::Table)]
#[table("tasks")]
pub struct Look {
    pub id: i64,
    #[column("description")]
    pub detail: String,
    pub note: Option<String>,
    pub n: i32,
    pub rate: f64,
    pub done: bool,
}

#[sqlite::queries]
impl Look {
    pub fn math(n: i32) -> Vec<(i32, Option<i32>, Option<i32>, i64, (bool, bool, bool))> {
        Self::select(|t| {
            (
                (t.n + 1) * 2 - n,
                t.n / 2,
                t.n % 2,
                cast::<i64>(t.n),
                t.n <= 1,
                t.n >= 1 && t.n < 3 || t.done,
                (t.n != 2) == t.done,
            )
        })
    }

    pub fn tests(s: Option<String>) -> Vec<(bool, bool, bool, bool, (bool, bool, Option<bool>))> {
        Self::select(|t| {
            (
                t.note.is_null(),
                t.note.is_not_null(),
                t.note.is_distinct_from(s),
                t.note.is_not_distinct_from(s),
                (!(t.n == 1)).is_true(),
                t.done.is_false(),
                t.n == Self::select(|x| max(x.n)),
            )
        })
        .filter(|t| t.id.in_(Self::select(|x| x.id)))
    }

    pub fn folds() -> Vec<(i64, i64, i64, Option<i32>, (Option<i32>, Option<f64>))> {
        Self::select(|t| {
            (
                count(),
                count(distinct(t.note)),
                count(t.n).filter(t.n > 1),
                min(t.n),
                max(t.n),
                avg(t.rate),
            )
        })
    }

    pub fn windows() -> Vec<(i64, i64, i64, Option<i32>, (Option<i32>, i64))> {
        Self::select(|t| {
            (
                row_number().over(partition_by((t.done, t.n)).order_by(t.id)),
                rank().over(order_by(t.note.desc())),
                dense_rank().over(order_by(t.note.asc().nulls_first())),
                lag(t.n).over(order_by(t.id)),
                lead(t.n, 2).over(order_by((t.note, t.id))),
                count().filter(t.done).over(),
            )
        })
    }

    pub fn texts() -> Vec<(String, String, i32, i32, i32)> {
        Self::select(|t| {
            (
                coalesce(t.note, "x"),
                concat(t.detail, "\\"),
                abs(t.n),
                least(t.n, 4),
                greatest(4, t.n),
            )
        })
    }

    pub fn raw(id: i64, n: i32) -> Option<i64> {
        "SELECT id FROM tasks WHERE id = $1 AND n = $2"
    }

    pub fn words() -> Vec<(bool, i64)> {
        Self::select(|t| (t.detail.glob("x*"), unixepoch()))
    }
}

/// two words, and a column beside those of the struct
#[derive(sqlite::Table, Debug, PartialEq)]
#[column(state: String)]
pub struct TaskNote {
    pub id: i64,
    pub text: Option<String>,
}

#[sqlite::queries]
impl TaskNote {
    pub fn open() -> Vec<TaskNote> {
        Self::select().filter(|n| n.state == "open")
    }
}

#[derive(sqlite::Columns, Debug, PartialEq)]
pub struct Home {
    pub street: String,
    #[column("city")]
    pub town: Option<String>,
}

/// a name with quotes in a schema, and columns behind a prefix
#[derive(sqlite::Table)]
#[table("main.\"log\"")]
#[derive(Debug, PartialEq)]
pub struct Line {
    pub r#type: i64,
    #[column(prefix = "home_")]
    pub home: Home,
}

#[sqlite::queries]
impl Line {
    pub fn all() -> Vec<Self> {
        Self::select()
    }
}

#[sqlite::catalog(Task, Edit, Look, TaskNote, Line)]
pub struct All;

#[test]
fn texts() {
    use crate::common::check;
    check(
        &[
            (task::All::NAME, task::All::SQL),
            (task::Find::NAME, task::Find::SQL),
            (task::Page::NAME, task::Page::SQL),
            (task::Rest::NAME, task::Rest::SQL),
            (task::Search::NAME, task::Search::SQL),
            (task::Joined::NAME, task::Joined::SQL),
            (task::Sides::NAME, task::Sides::SQL),
            (task::Groups::NAME, task::Groups::SQL),
            (task::Sets::NAME, task::Sets::SQL),
            (task::Known::NAME, task::Known::SQL),
            (task::IsKnown::NAME, task::IsKnown::SQL),
            (edit::Insert::NAME, edit::Insert::SQL),
            (edit::Put::NAME, edit::Put::SQL),
            (edit::Copy::NAME, edit::Copy::SQL),
            (edit::Twice::NAME, edit::Twice::SQL),
            (edit::Edit::NAME, edit::Edit::SQL),
            (edit::Take::NAME, edit::Take::SQL),
            (edit::Drop::NAME, edit::Drop::SQL),
            (look::Math::NAME, look::Math::SQL),
            (look::Tests::NAME, look::Tests::SQL),
            (look::Folds::NAME, look::Folds::SQL),
            (look::Windows::NAME, look::Windows::SQL),
            (look::Texts::NAME, look::Texts::SQL),
            (look::Raw::NAME, look::Raw::SQL),
            (look::Words::NAME, look::Words::SQL),
            (task_note::Open::NAME, task_note::Open::SQL),
            (line::All::NAME, line::All::SQL),
        ],
        include_str!("lite.sql"),
    );
}

/// it takes each text, and what goes in at one place comes out at that place
#[test]
fn rows() -> Result<(), sqlite::Error> {
    use dope_test::Dir;
    use sqlite::Config;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "gen");
    let stage = Config::from(dir.join("x.db")).stage::<All>()?;
    Edit::insert(&Edit {
        id: 1,
        detail: "one".into(),
        note: Some("a".into()),
        n: 3,
        rate: 0.5,
        done: false,
    })
    .run(&stage)?;
    assert_eq!(Edit::put(2, None).run(&stage)?, 1);
    assert_eq!(Edit::copy(2).run(&stage)?, 1);
    let copied = Task::find(12).run(&stage)?;
    let copied = copied.map(|t| (t.detail, t.n, t.rate));
    assert_eq!(copied, Some(("it's".into(), 7, 3.0)));
    assert_eq!(Edit::twice().run(&stage)?, 3);
    assert_eq!(Task::page(3, 0).run(&stage)?, [(1, "one".into())]);
    let last = Part {
        id: 12,
        text: "it's".into(),
    };
    assert_eq!(Task::rest(2).run(&stage)?, [last]);
    let q = Search {
        done: Some(false),
        detail: None,
        after: 1,
    };
    assert_eq!(Task::search(&q).run(&stage)?, [2]);
    let first = Task {
        id: 1,
        detail: "one".into(),
        note: Some("a".into()),
        n: 3,
        rate: 0.5,
        done: false,
    };
    let note = TaskNote { id: 1, text: None };
    assert_eq!(Task::joined().run(&stage)?[0], (first, Some(note)));
    let edited = Edit::edit(12, "two").run(&stage)?;
    assert_eq!(edited, Some((2, "two".into())));
    let math = Look::math(1).run(&stage)?;
    assert_eq!(math[0], (7, Some(1), Some(1), 3, (false, false, false)));
    let home = Home {
        street: "a".into(),
        town: None,
    };
    assert_eq!(Line::all().run(&stage)?, [Line { r#type: 3, home }]);
    Ok(())
}

/// an argument has the number of its first use, and what is used twice is bound once
#[test]
fn binds() {
    let q = Search {
        done: Some(true),
        detail: None,
        after: 3,
    };
    assert_eq!(Task::search(&q).0, (Some(true), (&None, (3, ()))));
    assert_eq!(Task::page(7, 9).0, (7, (9, ())));
    assert_eq!(Edit::edit(1, "a").0, ("a", (1, ())));
    assert_eq!(Look::raw(1, 2).0, (1, (2, ())));
}
