pub(super) mod retainer;

use crate::row::{Decode, Record};

pub trait Sealed {}

impl<R: Record> Sealed for R {}
impl Sealed for String {}
impl Sealed for Vec<u8> {}
impl<R: Decode> Sealed for Option<R> {}
