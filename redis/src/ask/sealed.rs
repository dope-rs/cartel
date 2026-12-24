use crate::command;

pub trait Sealed {}

impl<W, T> Sealed for &[command::Command<W, T>] {}
