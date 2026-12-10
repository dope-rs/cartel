use cartel_pg::schema::QuerySet;

pub mod observer;

pub mod reports;
pub mod row;
pub mod user;

cartel_pg::pg_database! {
    #[catalog(user::Lookup, user::Write, user::Aggregate, user::Copy)]
    pub struct Db;
}

pub trait Tables: QuerySet {
    const SETUP: &'static [&'static str] = user::SETUP;
}

impl Tables for Db {}
impl Tables for user::Basic {}

impl Tables for row::AllTypes {
    const SETUP: &'static [&'static str] = row::SETUP;
}

pub mod runtime;
