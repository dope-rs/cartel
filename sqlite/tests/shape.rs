use sqlite::sql;

pub mod common;

struct Group;
impl sqlite::Query for Group {
    type Model = Self;
    type Params<'a> = (Option<i64>, ());
    type Answer = sql::Own<
        sql::One<(
            Option<(Option<i32>, i64)>,
            Option<(Option<i64>, String)>,
            u8,
        )>,
    >;
    const INDEX: usize = 0;
    const NAME: &str = "Group.group";
    const SQL: &str = "SELECT NULL,?1,NULL,'mixed',47";
}

struct Pair;
impl sqlite::Query for Pair {
    type Model = Group;
    type Params<'a> = ();
    type Answer = sql::Own<sql::One<Option<(i64, String)>>>;
    const INDEX: usize = 1;
    const NAME: &str = "Group.pair";
    const SQL: &str = "SELECT NULL,'part'";
}

impl sqlite::Holds<Group> for Group {
    const FIRST: usize = 0;
}
impl sqlite::Catalog for Group {
    const LISTS: &'static [&'static [sqlite::Stmt]] =
        &[&[sqlite::Stmt::of::<Group>(), sqlite::Stmt::of::<Pair>()]];
}

#[test]
fn groups() -> Result<(), sqlite::Error> {
    use crate::common::file;
    use sqlite::{Exec, value::Cause};
    let (_dir, config) = file("groups");
    let db = config.stage::<Group>()?;
    for n in [None, Some(23)] {
        assert!(
            matches!(Exec::<Group>((n, ())).run(&db)?, (a,Some((None,s)),47) if a == n.map(|i|(None,i)) && s == "mixed")
        );
    }
    assert!(matches!(
        Exec::<Pair>(()).run(&db),
        Err(sqlite::Error::Value(Cause::Null))
    ));
    Ok(())
}

#[test]
fn columns() {
    use sqlite::Rows;
    assert!(Rows::<(i64, (Option<i32>, String))>::is_same::<(
        i8,
        Option<i64>,
        String
    )>());
    assert!(!Rows::<i64>::is_same::<Option<i64>>());
    assert!(!Rows::<String>::is_same::<Vec<u8>>());
    assert!(!Rows::<i64>::is_same::<(i32, i32)>());
    type Pair = (i32, String);
    assert!(Rows::<Option<Pair>>::is_same::<Option<(i64, (String,))>>());
    assert!(!Rows::<Option<Pair>>::is_same::<(
        Option<i32>,
        Option<String>
    )>());
}
