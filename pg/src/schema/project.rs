use crate::schema::Row;

pub(crate) type Description<P> = <<P as Project>::Fields as Row>::Description;

/// Constructs a row view from its statically described wire fields.
pub trait Project: Sized {
    type Fields: Row;
    type View<'row>;

    fn project<'row>(fields: <Self::Fields as Row>::View<'row>) -> Self::View<'row>;
    fn from_fields(fields: Self::Fields) -> Self;
}

impl<T: Row> Project for T {
    type Fields = Self;
    type View<'row> = <T as Row>::View<'row>;

    #[inline(always)]
    fn project<'row>(fields: <T as Row>::View<'row>) -> <T as Row>::View<'row> {
        fields
    }

    #[inline(always)]
    fn from_fields(fields: Self) -> Self {
        fields
    }
}

impl<A: Project, B: Project, C: Project> Project for (A, B, C) {
    type Fields = (A, (B, C));
    type View<'row> = (A::View<'row>, B::View<'row>, C::View<'row>);

    fn project<'row>((a, (b, c)): <Self::Fields as Row>::View<'row>) -> Self::View<'row> {
        (a, b, c)
    }

    fn from_fields((a, (b, c)): Self::Fields) -> Self {
        (a, b, c)
    }
}

impl<A: Project, B: Project, C: Project, D: Project> Project for (A, B, C, D) {
    type Fields = ((A, B), (C, D));
    type View<'row> = (A::View<'row>, B::View<'row>, C::View<'row>, D::View<'row>);

    fn project<'row>(((a, b), (c, d)): <Self::Fields as Row>::View<'row>) -> Self::View<'row> {
        (a, b, c, d)
    }

    fn from_fields(((a, b), (c, d)): Self::Fields) -> Self {
        (a, b, c, d)
    }
}
