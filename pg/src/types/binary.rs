use crate::value;
use cartel_core::sql;
use o3::data::bytes::write;

pub struct Binary<const OID: u32, B>(pub B);

impl<const OID: u32, B> sql::Input for Binary<OID, B> {
    type Base = Self;
    type Null = sql::Required;
}

impl<const OID: u32, B: AsRef<[u8]>> value::Param for Binary<OID, B> {
    const TYPE: u32 = OID;
    fn write(&self, out: &mut write::Window<'_>) -> Result<(), value::Refused> {
        use crate::wire::sized;
        sized(out, self.0.as_ref())
    }
}
