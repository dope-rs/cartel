use cartel_pg::api::results::source::{Batch, Payload};
use cartel_pg::{api::results, reply, schema};

pub enum Error<'d, const ID: u8 = 0> {
    Query(reply::Error<'d, ID>),
    Decode(cartel_pg::Error),
}

pub trait Convert<'d, const ID: u8 = 0> {
    type Owned;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>>;
}

impl<'d, const ID: u8> Convert<'d, ID> for Result<(), reply::Error<'d, ID>> {
    type Owned = ();
    fn try_own(self) -> Result<(), Error<'d, ID>> {
        self.map_err(Error::Query)
    }
}

impl<'d, P: Payload, T: schema::Project, const ID: u8> Convert<'d, ID>
    for Result<results::Row<P, T>, reply::Error<'d, ID>>
{
    type Owned = T;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        let row = self.map_err(Error::Query)?;
        row.into_owned().map_err(Error::Decode)
    }
}

impl<'d, B: Batch, T: schema::Project, const ID: u8> Convert<'d, ID>
    for Result<results::Collection<B, T>, reply::Error<'d, ID>>
{
    type Owned = Vec<T>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        let row = self.map_err(Error::Query)?;
        row.into_owned().map_err(Error::Decode)
    }
}

impl<'d, P: Payload, T: schema::Project, const ID: u8> Convert<'d, ID>
    for Result<Option<results::Row<P, T>>, reply::Error<'d, ID>>
{
    type Owned = Option<T>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        let row = self.map_err(Error::Query)?;
        row.map(results::Row::<_, T>::into_owned)
            .transpose()
            .map_err(Error::Decode)
    }
}

impl<'d, P: Payload, T: schema::Project, const ID: u8> Convert<'d, ID>
    for Result<Option<results::Row<P, T, true>>, reply::Error<'d, ID>>
{
    type Owned = Option<Option<T>>;
    fn try_own(self) -> Result<Self::Owned, Error<'d, ID>> {
        let row = self.map_err(Error::Query)?;
        row.map(results::Row::<_, T, true>::into_owned)
            .transpose()
            .map_err(Error::Decode)
    }
}
