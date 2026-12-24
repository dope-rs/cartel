use std::{fmt, io, process};

pub(super) fn fault(command: &process::Command, why: impl fmt::Display) -> io::Error {
    io::Error::other(format!("{}: {why}", command.get_program().display()))
}

/// what a program says, or its name and why it failed
pub(super) fn of(command: &mut process::Command) -> io::Result<String> {
    let end = command.output().map_err(|why| fault(command, why))?;
    if end.status.success() {
        return Ok(String::from_utf8_lossy(&end.stdout).trim_end().into());
    }
    Err(fault(command, String::from_utf8_lossy(&end.stderr)))
}
