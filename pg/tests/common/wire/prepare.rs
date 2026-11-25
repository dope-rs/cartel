use cartel_pg::{protocol::value::encode::Arguments, schema, schema::result};

pub struct NegParams;

pub struct ParamCount;

pub struct BadFormats;

pub struct BadName;

pub struct EmptyName;

pub struct ReservedName;

pub struct TooManyCols;

pub struct LtreeQuery;

pub struct Group;

cartel_pg::pg_instance!(pub Set: Group);

impl schema::TypedQuery for NegParams {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const N_PARAMS: i16 = -1;
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for ParamCount {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const N_PARAMS: i16 = 1;
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for BadFormats {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[2];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for BadName {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "bad\0name";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for EmptyName {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for ReservedName {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Command;
    type Group = Group;
    const STATEMENT_NAME: &str = "__cartel_type_ltree";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 0;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for TooManyCols {
    type Params<'p> = ();
    type Row = ();
    type Result = result::Rows;
    type Group = Group;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = u16::MAX;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
    fn bind(_: &Self::Params<'_>) -> impl Arguments {
        ()
    }
}

impl schema::TypedQuery for LtreeQuery {
    type Params<'p> = ();
    type Row = cartel_pg::Ltree;
    type Result = result::Rows;
    type Group = Group;
    const STATEMENT_NAME: &str = "test";
    const SQL: &str = "SELECT 1";
    const PARAM_OIDS: &[u32] = &[];
    const BIND: schema::Bind<Self> = schema::Bind::fixed::<{ schema::Bind::<Self>::size() }>();
    const N_RESULT_COLS: u16 = 1;
    const PARAM_FORMAT_CODES: &[u16] = &[1];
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
