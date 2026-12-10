use cartel_pg::{schema, schema::result};

pub struct LtreeQuery;

pub struct Group;

cartel_pg::pg_database! {
    #[catalog(Group,)]
    pub struct Set;
}

impl schema::TypedQuery for LtreeQuery {
    type Params<'p> = ();
    type Row = cartel_pg::Ltree;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const RESULT_FORMAT_CODES: &[u16] = &[0];
}

pub const LTREE: schema::Prepare<Set> = <Set as schema::QuerySet>::PREPARE;

impl schema::QueryGroup for Group {
    type Items = (LtreeQuery, ());
}

pub struct Duplicates;

impl schema::QueryGroup for Duplicates {
    type Items = (LtreeQuery, (LtreeQuery, ()));
}

cartel_pg::pg_database! {
    #[catalog]
    pub struct Casts;

    #[table("$1")]
    pub struct Paths {
        #[pk]
        #[column("$10")]
        pub r#path: cartel_pg::Ltree,
        #[pk]
        pub id: i64,
    }

    impl Paths {
        pub fn labels(path: &cartel_pg::Ltree, a: i64, b: i64, c: i64, d: i64,
            e: i64, f: i64, g: i64, h: i64, i: i64) -> Vec<String> {
            Paths::filter(|row| row.path.is_descendant_of(path)
                && row.r#id == a + b + c + d + e + f + g + h + i)
                .select(|_row| "$1::text $10").all()
        }
    }
}
