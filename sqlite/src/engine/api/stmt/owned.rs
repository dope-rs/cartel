use crate::api::stmt::Prepared;
use crate::{
    api::{Bind, work::Work},
    config::Config,
    row, sys,
};

fn prepare<'db, P: Bind>(
    db: &'db sys::Connection,
    work: &Work,
    config: &Config,
    sql: &str,
    params: P,
    columns: usize,
) -> Result<Prepared<'db>, crate::Error> {
    if P::COUNT > config.params() {
        return Err(crate::Error::ParameterItems {
            required: P::COUNT,
            available: config.params(),
        });
    }
    let prepared = sys::Sql::new(sql)
        .map_err(sys::Failure::from)
        .and_then(|sql| Prepared::new::<0>(db, work, sql, P::COUNT, columns));
    let work = work.charge();
    let mut stmt = prepared.map_err(|failure| failure.charged(work).finish())?;
    if let Err(error) = work
        .output(())
        .and_then(|()| stmt.bind(params, config, P::COUNT).map_err(Into::into))
    {
        return Err(sys::reject(work, stmt.statement, error).finish());
    }
    Ok(stmt)
}

pub(in crate::engine) fn execute<P: Bind>(
    db: &sys::Connection,
    work: &Work,
    config: &Config,
    sql: &str,
    params: P,
) -> Result<(), crate::Error> {
    let stmt = prepare(db, work, config, sql, params, 0)?;
    sys::complete::<false>(work, stmt.statement).map_err(sys::Failure::finish)
}

pub(in crate::engine) fn first<R: row::Owned>(
    db: &sys::Connection,
    work: &Work,
    config: &Config,
    sql: &str,
) -> Result<Option<R>, crate::Error> {
    use row::raw::Reader;

    let mut stmt = prepare(db, work, config, sql, (), R::N_COLS)?;
    let result = match stmt.statement.step() {
        Ok(sys::Step::Done) => Ok(None),
        Ok(sys::Step::Row) => Reader::new(
            &mut stmt,
            config.row_bytes().cast_unsigned(),
            size_of::<R::Borrowed<'_>>(),
        )
        .and_then(|mut reader| R::borrow(&mut reader))
        .and_then(R::try_own)
        .map(Some)
        .map_err(Into::into),
        Err(code) => Err(sys::Fault::new(sys::Action::Step, code).into()),
    };
    match result {
        Ok(value) => {
            sys::finish(work, stmt.statement).map_err(sys::Failure::finish)?;
            Ok(value)
        }
        Err(error) => Err(sys::reject(work, stmt.statement, error).finish()),
    }
}
