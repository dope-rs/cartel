pub(crate) enum Step {
    Row,
    Done,
}

pub(crate) fn step_result(code: i32) -> Result<Step, super::Code> {
    match code {
        libsqlite3_sys::SQLITE_ROW => Ok(Step::Row),
        libsqlite3_sys::SQLITE_DONE => Ok(Step::Done),
        code => Err(super::Code::new(code)),
    }
}
