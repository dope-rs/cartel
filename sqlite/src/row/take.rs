use crate::{conn::sealed::line, row, value};

pub trait Take<'l> {
    fn next(&mut self) -> Result<crate::Field<'l>, value::Cause>;
    fn optional<P: row::Part>(&mut self) -> Result<Option<P::View<'l>>, value::Cause>;
}

impl<'l> Take<'l> for line::Line<'l> {
    fn next(&mut self) -> Result<crate::Field<'l>, value::Cause> {
        Ok(self.pop())
    }

    fn optional<P: row::Part>(&mut self) -> Result<Option<P::View<'l>>, value::Cause> {
        let mut ahead = Ahead {
            line: self,
            nulls: 0,
            head: None,
        };
        ahead.optional::<P>()
    }
}

struct Ahead<'a, 'l> {
    line: &'a mut line::Line<'l>,
    nulls: usize,
    head: Option<crate::Field<'l>>,
}

impl<'l> Take<'l> for Ahead<'_, 'l> {
    fn next(&mut self) -> Result<crate::Field<'l>, value::Cause> {
        if self.nulls != 0 {
            self.nulls -= 1;
            return Err(value::Cause::Null);
        }
        match self.head.take() {
            Some(field) => Ok(field),
            None => Ok(self.line.pop()),
        }
    }

    fn optional<P: row::Part>(&mut self) -> Result<Option<P::View<'l>>, value::Cause> {
        let width = const { P::COLUMNS.count() };
        while self.nulls < width {
            if self.head.is_some() {
                return P::read(self).map(Some);
            }
            let field = self.line.pop();
            if field.is_null() {
                self.nulls += 1;
            } else {
                self.head = Some(field);
            }
        }
        self.nulls -= width;
        Ok(None)
    }
}
