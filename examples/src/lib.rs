use dope_core::{
    dope_sys::io::reactor::event::Report,
    ring::{Engine, Spec},
};
use std::{
    fmt,
    io::{self, Write as _},
    process::ExitCode,
};

pub struct Cli<'a>(pub &'a str, pub Result<(), ExitCode>);

impl Cli<'_> {
    pub fn required<T>(value: Option<T>) -> T {
        value.unwrap_or_else(|| unreachable!("argument"))
    }

    pub fn exit(error: clap::Error) -> ExitCode {
        error.print().map_or(ExitCode::from(2), |()| {
            ExitCode::from(u8::from(error.use_stderr()))
        })
    }

    pub fn write(message: fmt::Arguments<'_>) -> Result<(), ExitCode> {
        writeln!(io::stderr().lock(), "{message}").or(Err(ExitCode::from(2)))
    }

    pub fn fail(message: fmt::Arguments<'_>) -> ExitCode {
        Self::write(message).err().unwrap_or(ExitCode::FAILURE)
    }
}

impl Report for Cli<'_> {
    type Event = <Engine as Spec>::Reported;

    fn report(&mut self, event: Self::Event) {
        self.1 = self.1.and(Self::write(format_args!(
            "{} completion: {event:?}",
            self.0
        )));
    }
}
