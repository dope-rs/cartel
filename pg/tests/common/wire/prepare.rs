use cartel_pg::{schema, schema::result};

pub struct LtreeQuery;

pub struct Group;

cartel_pg::pg_database! {
    #[catalog((Group, ()))]
    pub struct Set;
}

impl schema::TypedQuery for LtreeQuery {
    type Wire<'d> = &'d [u8];
    type Params<'p> = ();
    type Row = cartel_pg::Ltree;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<'static, Self> =
        schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 1;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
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
        #[column("$10")]
        pub path: cartel_pg::Ltree,
        pub id: i64,
    }

    impl Paths {
        pub fn labels(path: &cartel_pg::Ltree, a: i64, b: i64, c: i64, d: i64,
            e: i64, f: i64, g: i64, h: i64, i: i64) -> Vec<String> {
            Paths::filter(|row| row.path.is_descendant_of(path)
                && row.id == a + b + c + d + e + f + g + h + i)
                .select(|_row| "$1::text $10").all()
        }
    }
}
