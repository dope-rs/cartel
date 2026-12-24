use crate::value;

#[derive(Clone, Copy)]
pub struct Fields<'l>(pub(crate) &'l [u8]);

impl<'l> Fields<'l> {
    #[inline(always)]
    pub(super) fn fixed(self, size: usize) -> Option<(value::Field<'l>, Self)> {
        let (head, rest) = self.0.split_at_checked(4 + size)?;
        let (told, bytes) = head.split_at(4);
        if told != (size as u32).to_be_bytes() {
            return None;
        }
        Some((bytes.into(), Self(rest)))
    }

    #[inline(always)]
    pub(super) fn sized(self, after: usize) -> Option<(value::Field<'l>, Self)> {
        let (size, whole) = self.0.split_first_chunk()?;
        let (field, rest) = value::Field::split(whole, u32::from_be_bytes(*size) as usize)?;
        if rest.len() < after {
            return None;
        }
        Some((field, Self(rest)))
    }

    pub(crate) fn next(&mut self) -> Result<Option<value::Field<'l>>, value::Cause> {
        if let Some((field, rest)) = self.sized(0) {
            *self = rest;
            return Ok(Some(field));
        }
        match self.0.split_first_chunk() {
            Some(([255, 255, 255, 255], rest)) => {
                self.0 = rest;
                Ok(None)
            }
            _ => Err(value::Cause::Short),
        }
    }

    #[cold]
    pub(super) fn fault(mut self) -> (usize, value::Cause) {
        let cause = match self.next() {
            Ok(Some(field)) => value::Cause::Size(field.bytes().len()),
            Ok(None) => value::Cause::Null,
            Err(cause) => cause,
        };
        (self.0.len(), cause)
    }

    pub(crate) fn count(mut self, left: usize) -> usize {
        let mut count = 0;
        while self.0.len() > left && self.next().is_ok() {
            count += 1;
        }
        count
    }

    pub(crate) const fn end(self) -> Result<(), value::Cause> {
        match self.0 {
            [] => Ok(()),
            _ => Err(value::Cause::Left),
        }
    }
}
