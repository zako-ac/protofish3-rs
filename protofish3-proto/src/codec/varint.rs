use nom::IResult;
use nom::bytes::complete::take;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VarInt(pub u64);

impl VarInt {
    pub const MAX: u64 = (1u64 << 62) - 1;

    pub fn new(v: u64) -> Option<Self> {
        if v <= Self::MAX { Some(VarInt(v)) } else { None }
    }

    pub fn encoded_len(self) -> usize {
        match self.0 {
            0..=0x3F => 1,
            0x40..=0x3FFF => 2,
            0x4000..=0x3FFF_FFFF => 4,
            _ => 8,
        }
    }

    pub fn encode(self, out: &mut Vec<u8>) {
        let v = self.0;
        match self.encoded_len() {
            1 => out.push(v as u8),
            2 => {
                let b = (v as u16) | 0x4000;
                out.extend_from_slice(&b.to_be_bytes());
            }
            4 => {
                let b = (v as u32) | 0x8000_0000;
                out.extend_from_slice(&b.to_be_bytes());
            }
            8 => {
                let b = v | 0xC000_0000_0000_0000;
                out.extend_from_slice(&b.to_be_bytes());
            }
            _ => unreachable!(),
        }
    }

    pub fn parse(input: &[u8]) -> IResult<&[u8], VarInt> {
        let (input, first) = take(1usize)(input)?;
        let prefix = first[0] >> 6;
        let len: usize = 1 << prefix;
        let mut buf = [0u8; 8];
        buf[8 - len] = first[0] & 0x3F;
        let (input, rest) = take(len - 1)(input)?;
        buf[8 - len + 1..].copy_from_slice(rest);
        let value = u64::from_be_bytes(buf);
        Ok((input, VarInt(value)))
    }
}

impl From<u32> for VarInt {
    fn from(v: u32) -> Self {
        VarInt(v as u64)
    }
}

impl From<u8> for VarInt {
    fn from(v: u8) -> Self {
        VarInt(v as u64)
    }
}

impl TryFrom<u64> for VarInt {
    type Error = ();
    fn try_from(v: u64) -> Result<Self, Self::Error> {
        Self::new(v).ok_or(())
    }
}

impl TryFrom<usize> for VarInt {
    type Error = ();
    fn try_from(v: usize) -> Result<Self, Self::Error> {
        Self::new(v as u64).ok_or(())
    }
}
