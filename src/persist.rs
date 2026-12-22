//! Small, length-delimited fields shared by catalog and key-file formats.
//! The outer file supplies the checksum and bounds the decoder.
#[derive(Default)]
pub(crate) struct Encoder(pub Vec<u8>);

impl Encoder {
    pub fn word(&mut self, x: u64) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    pub fn int(&mut self, x: u32) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    pub fn id(&mut self, x: u128) {
        self.0.extend_from_slice(&x.to_le_bytes());
    }
    pub fn count(&mut self, n: usize) {
        self.word(n as u64);
    }
    pub fn bytes(&mut self, bytes: &[u8]) {
        self.count(bytes.len());
        self.0.extend_from_slice(bytes);
    }
}

pub(crate) struct Decoder<'a>(pub &'a [u8]);

impl<'a> Decoder<'a> {
    pub fn word(&mut self) -> Option<u64> {
        Some(u64::from_le_bytes(self.0.split_off(..8)?.try_into().ok()?))
    }
    pub fn int(&mut self) -> Option<u32> {
        Some(u32::from_le_bytes(self.0.split_off(..4)?.try_into().ok()?))
    }
    pub fn id(&mut self) -> Option<u128> {
        Some(u128::from_le_bytes(
            self.0.split_off(..16)?.try_into().ok()?,
        ))
    }
    pub fn number(&mut self) -> Option<usize> {
        usize::try_from(self.word()?).ok()
    }
    /// A list has at least one byte for every entry.
    pub fn count(&mut self) -> Option<usize> {
        self.number().filter(|&n| n <= self.0.len())
    }
    pub fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = self.count()?;
        self.0.split_off(..len)
    }
    pub fn key(&mut self) -> Option<Vec<u8>> {
        self.bytes()
            .filter(|k| k.len() <= crate::block::MAX_KEY_LEN)
            .map(<[u8]>::to_vec)
    }
}
