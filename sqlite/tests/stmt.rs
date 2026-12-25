//! what is no query of ours by its text alone, and what does not fit the file that it is started with

pub mod common;

/// the letter of the reason
fn reason(text: &str) -> &str {
    let (gives, text) = match text.strip_prefix("() ") {
        Some(text) => (false, text),
        None => (true, text),
    };
    let text = text.replace("\\0", "\0");
    let Some(why) = sqlite::Stmt::refusal(&text, gives) else {
        return "-";
    };
    let all = [
        ("tx", "tx.commit()"),
        ("config", "`sqlite::Config` states"),
        ("file", "a second `sqlite::Database`"),
        ("vacuum", "sqlite3 file VACUUM"),
        ("with", "WITH rows AS"),
        ("torn", "leaves nothing"),
        ("rows", "a SELECT gives rows"),
        ("word", "one word"),
        ("nul", "no NUL"),
    ];
    let found = all.iter().find(|(_, words)| why.text().contains(words));
    found.map_or("?", |(name, _)| name)
}

#[test]
fn texts() {
    let wrong = include_str!("stmt.txt").lines().filter_map(|line| {
        let (want, text) = line.split_once(" | ").expect("a bar");
        let got = reason(text);
        (got != want).then(|| format!("{got} | {text}\n    not {want}"))
    });
    let wrong = wrong.collect::<Vec<_>>();
    assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

#[derive(sqlite::Columns)]
pub struct Home {
    street: String,
    town: Option<String>,
}

#[derive(sqlite::Table)]
#[table("people")]
pub struct Person {
    id: i64,
    name: String,
    nick: Option<String>,
    #[column(prefix = "home_")]
    home: Home,
    #[column("born")]
    birth: i64,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE people(id INTEGER PRIMARY KEY,Name TEXT,nick TEXT,home_street TEXT,home_town TEXT,born INTEGER NOT NULL)"
])])]
impl Person {
    fn all() -> Vec<Person> {
        Self::select().order_by(|p| p.id)
    }

    fn find(id: i64) -> Option<Person> {
        Self::select().filter(|p| p.id == id)
    }

    fn names() -> Vec<String> {
        "SELECT name FROM people WHERE name IS NOT NULL"
    }

    fn pairs() -> Vec<(i64, String)> {
        "SELECT id FROM people -- the name too"
    }

    fn quoted() -> Vec<i64> {
        r#"SELECT id FROM people WHERE "nmae" <> 'x'"#
    }
}

/// a view tells nothing of its columns, so nothing is held against the model
#[derive(sqlite::Table)]
#[table("grown")]
pub struct Grown {
    id: i64,
    name: String,
}

#[sqlite::queries(user_version = 1, migrations = &[(0, &[
    "CREATE TABLE people(id INTEGER PRIMARY KEY,name TEXT,age INTEGER)",
    "CREATE VIEW grown AS SELECT id,name FROM people WHERE name IS NOT NULL AND age>17"
])])]
impl Grown {
    fn all() -> Vec<Grown> {
        Self::select().order_by(|g| g.id)
    }
}

struct Check;

impl sqlite::Catalog for Check {
    const SCHEMA: Option<&'static sqlite::Schema> = Some(&sqlite::Schema::new(
        1,
        &[(
            0,
            &[r#"CREATE TABLE tasks(id INTEGER PRIMARY KEY CHECK("di" <> 0))"#],
        )],
    ));
    const LISTS: &'static [&'static [sqlite::Stmt]] = &[];
}

/// it has the name of the model in `common`, its table and its text
#[derive(sqlite::Table)]
#[table("posts")]
pub struct Post {
    id: i64,
    text: String,
}

#[sqlite::queries]
impl Post {
    fn all() -> Vec<Post> {
        Self::select()
    }
}

#[sqlite::catalog(common::near::Post, Post)]
struct Posts;

fn judged<S: sqlite::Catalog>() -> String {
    use crate::common::file;
    use sqlite::Staged;
    let (_dir, config) = file("judged");
    match config.stage::<S>().and_then(Staged::commit) {
        Ok(()) => String::new(),
        Err(end) => end.to_string(),
    }
}

#[test]
fn models() {
    let _ = |p: Person| (p.name, p.nick, p.home.street, p.home.town, p.birth);
    assert_eq!(
        judged::<Person>(),
        r#"the program does not fit its database in 4 places
Person: people.name may be NULL: say NOT NULL in the schema or Option in the model
Person: people.home_street may be NULL: say NOT NULL in the schema or Option in the model
Person.pairs: columns: the answer reads 2, the text gives 1
    SELECT id FROM people -- the name too
Person.quoted: no such column: "nmae" - should this be a string literal in single-quotes?
    SELECT id FROM people WHERE "nmae" <> 'x'"#
    );
    assert_eq!(judged::<Grown>(), "");
    assert_eq!(
        judged::<Check>(),
        r#"the program does not fit its database in 1 place
migrations: no such column: "di" - should this be a string literal in single-quotes?
    CREATE TABLE tasks(id INTEGER PRIMARY KEY CHECK("di" <> 0))"#
    );
    assert_eq!(
        judged::<Posts>(),
        "the program does not fit its database in 1 place
Post: posts.text may be NULL: say NOT NULL in the schema or Option in the model"
    );
}
