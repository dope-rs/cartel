use cartel_pg::{protocol::value::encode::Arguments, schema, schema::result};

pub struct LtreeQuery;

pub struct Group;

#[cartel_pg::database]
mod catalogue {
    pub type Groups = (super::Group, ());
}
pub use catalogue::Schema as Set;

impl schema::TypedQuery for LtreeQuery {
    type Wire = &'static [u8];
    type Params<'p> = ();
    type Row = cartel_pg::Ltree;
    type Result = result::Rows;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 1;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    const RESULT_FORMAT_CODES: &[u16] = &[0];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

pub const LTREE: schema::Prepare<Set> = <Set as schema::QuerySet>::PREPARE;

impl schema::QueryGroup for Group {
    type Items = (LtreeQuery, ());
}

pub struct Duplicates;

impl schema::QueryGroup for Duplicates {
    type Items = (LtreeQuery, (LtreeQuery, ()));
}
