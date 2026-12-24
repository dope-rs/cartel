use crate::value;
use cartel_core::sql;

/// a type of one size, and its bytes
pub trait Fixed: Copy + sql::Input {
    const KIND: value::Oid;
    type Bytes: for<'l> TryFrom<&'l [u8]> + AsRef<[u8]>;
    fn load(bytes: Self::Bytes) -> Result<Self, value::Cause>;
    fn save(self) -> Self::Bytes;
}

impl Fixed for bool {
    const KIND: value::Oid = value::Oid::BOOL;
    type Bytes = [u8; 1];
    fn load(bytes: [u8; 1]) -> Result<Self, value::Cause> {
        match bytes {
            [0] => Ok(false),
            [1] => Ok(true),
            [n] => Err(value::Cause::Bool(n)),
        }
    }
    fn save(self) -> [u8; 1] {
        [u8::from(self)]
    }
}

impl Fixed for i16 {
    const KIND: value::Oid = value::Oid::INT2;
    type Bytes = [u8; 2];
    fn load(bytes: [u8; 2]) -> Result<Self, value::Cause> {
        Ok(Self::from_be_bytes(bytes))
    }
    fn save(self) -> [u8; 2] {
        self.to_be_bytes()
    }
}

impl Fixed for i32 {
    const KIND: value::Oid = value::Oid::INT4;
    type Bytes = [u8; 4];
    fn load(bytes: [u8; 4]) -> Result<Self, value::Cause> {
        Ok(Self::from_be_bytes(bytes))
    }
    fn save(self) -> [u8; 4] {
        self.to_be_bytes()
    }
}

impl Fixed for i64 {
    const KIND: value::Oid = value::Oid::INT8;
    type Bytes = [u8; 8];
    fn load(bytes: [u8; 8]) -> Result<Self, value::Cause> {
        Ok(Self::from_be_bytes(bytes))
    }
    fn save(self) -> [u8; 8] {
        self.to_be_bytes()
    }
}

impl Fixed for f32 {
    const KIND: value::Oid = value::Oid::FLOAT4;
    type Bytes = [u8; 4];
    fn load(bytes: [u8; 4]) -> Result<Self, value::Cause> {
        Ok(Self::from_be_bytes(bytes))
    }
    fn save(self) -> [u8; 4] {
        self.to_be_bytes()
    }
}

impl Fixed for f64 {
    const KIND: value::Oid = value::Oid::FLOAT8;
    type Bytes = [u8; 8];
    fn load(bytes: [u8; 8]) -> Result<Self, value::Cause> {
        Ok(Self::from_be_bytes(bytes))
    }
    fn save(self) -> [u8; 8] {
        self.to_be_bytes()
    }
}
