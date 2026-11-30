//! Owned BSATN decoding from a decompressor, adapted from the Rust SDK.
use super::{ServerMessage, UpstreamError};
use spacetimedb_sats::{
    buffer::DecodeError,
    de::{self, Deserialize, Deserializer as _},
    i256, u256,
};
use std::io::{self, BufRead, BufReader, Read};
use std::time::{Duration, Instant};

struct TimedReader<'a, R> {
    reader: R,
    elapsed: &'a mut Duration,
}

impl<R: Read> Read for TimedReader<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let start = Instant::now();
        let result = self.reader.read(out);
        *self.elapsed += start.elapsed();
        result
    }
}

pub(super) fn decode<R: Read>(
    open: impl FnOnce() -> io::Result<R>,
    codec: &str,
    wire_len: usize,
    decompress: Option<&mut Duration>,
) -> Result<ServerMessage, UpstreamError> {
    let open = || open().map_err(|e| UpstreamError::Decode(format!("{codec}: {e}")));
    let Some(elapsed) = decompress else {
        return decode_reader(open()?, codec, wire_len);
    };
    let start = Instant::now();
    let reader = open()?;
    *elapsed += start.elapsed();
    // Below the buffer: time bulk codec reads, not individual BSATN fields.
    decode_reader(TimedReader { reader, elapsed }, codec, wire_len)
}

fn decode_reader(reader: impl Read, codec: &str, wire_len: usize) -> Result<ServerMessage, UpstreamError> {
    let codec_error = |e: io::Error| UpstreamError::Decode(format!("{codec}: {e}"));
    let mut reader = BufReader::with_capacity(16 * 1024, reader);
    if reader.fill_buf().map_err(codec_error)?.is_empty() {
        return Err(UpstreamError::FrameTooShort(wire_len));
    }
    let mut decoder = Decoder {
        reader: &mut reader,
        io_error: None,
    };
    let result = ServerMessage::deserialize(&mut decoder);
    if let Some(error) = decoder.io_error {
        return Err(codec_error(error));
    }
    // The slice decoder permits trailing BSATN bytes. Drain those and validate
    // the compressed member (including the gzip checksum) before exposing rows.
    io::copy(&mut reader, &mut io::sink()).map_err(codec_error)?;
    result.map_err(|e| UpstreamError::Decode(e.to_string()))
}

struct Decoder<'a, R> {
    reader: &'a mut BufReader<R>,
    io_error: Option<io::Error>,
}

impl<R: Read> Decoder<'_, R> {
    fn exact(&mut self, out: &mut [u8]) -> Result<(), DecodeError> {
        let mut given = 0;
        while given < out.len() {
            match self.reader.read(&mut out[given..]) {
                Ok(0) => break,
                Ok(n) => given += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => {
                    self.io_error = Some(e);
                    break;
                }
            }
        }
        if given == out.len() {
            Ok(())
        } else {
            Err(DecodeError::BufferLength {
                for_type: "stream",
                expected: out.len(),
                given,
            })
        }
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], DecodeError> {
        let mut bytes = [0; N];
        self.exact(&mut bytes)?;
        Ok(bytes)
    }

    fn bytes(&mut self) -> Result<Vec<u8>, DecodeError> {
        let len = u32::from_le_bytes(self.array()?) as usize;
        let mut bytes = Vec::new();
        // A complete field already in the decompressed buffer needs one copy,
        // not a zero-fill followed by a read into the same memory.
        if let Some(field) = self.reader.buffer().get(..len) {
            bytes
                .try_reserve_exact(len)
                .map_err(|_| DecodeError::AllocationFailed(len))?;
            bytes.extend_from_slice(field);
            self.reader.consume(len);
            return Ok(bytes);
        }
        // Do not trust a length prefix enough to reserve gigabytes before seeing
        // data. Grow the final owned field incrementally, with fallible reserves.
        // This is not a new message-size limit.
        while bytes.len() < len {
            let start = bytes.len();
            let count = (len - start).min(64 * 1024);
            // Bound the final growth: when doubling the existing capacity would
            // overshoot the declared remaining length, reserve exactly up to
            // `len` instead of geometric growth past it.
            if bytes.capacity() > len / 2 {
                bytes
                    .try_reserve_exact(len - start)
                    .map_err(|_| DecodeError::AllocationFailed(len))?;
            } else {
                bytes
                    .try_reserve(count)
                    .map_err(|_| DecodeError::AllocationFailed(len))?;
            }
            bytes.resize(start + count, 0);
            self.exact(&mut bytes[start..])?;
        }
        Ok(bytes)
    }
}

macro_rules! integers {
    ($($method:ident => $ty:ident),* $(,)?) => {$ (
        fn $method(self) -> Result<$ty, DecodeError> {
            Ok($ty::from_le_bytes(self.array()?))
        }
    )*};
}

impl<'de, R: Read> de::Deserializer<'de> for &mut Decoder<'_, R> {
    type Error = DecodeError;

    fn deserialize_product<V: de::ProductVisitor<'de>>(self, visitor: V) -> Result<V::Output, DecodeError> {
        visitor.visit_seq_product(self)
    }
    fn deserialize_sum<V: de::SumVisitor<'de>>(self, visitor: V) -> Result<V::Output, DecodeError> {
        visitor.visit_sum(self)
    }
    fn deserialize_bool(self) -> Result<bool, DecodeError> {
        match self.deserialize_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            b => Err(DecodeError::InvalidBool(b)),
        }
    }
    integers! {
        deserialize_u8 => u8, deserialize_u16 => u16, deserialize_u32 => u32,
        deserialize_u64 => u64, deserialize_u128 => u128, deserialize_u256 => u256,
        deserialize_i8 => i8, deserialize_i16 => i16, deserialize_i32 => i32,
        deserialize_i64 => i64, deserialize_i128 => i128, deserialize_i256 => i256,
    }
    fn deserialize_u64_vec(self) -> Result<Vec<u64>, DecodeError> {
        let len = self.deserialize_u32()? as usize;
        let mut values = Vec::new();
        while values.len() < len {
            let words = self.reader.buffer().as_chunks::<8>().0;
            let n = (len - values.len()).min(words.len());
            if n == 0 {
                // Refill or finish a word straddling buffers, using the same
                // short-read, Interrupted and codec error handling as a scalar.
                let value = self.deserialize_u64()?;
                values.try_reserve(1).map_err(|_| DecodeError::AllocationFailed(len))?;
                values.push(value);
            } else {
                // Reserve only for words present, never for an untrusted count.
                values.try_reserve(n).map_err(|_| DecodeError::AllocationFailed(len))?;
                values.extend(words[..n].iter().copied().map(u64::from_le_bytes));
                self.reader.consume(n * size_of::<u64>());
            }
        }
        Ok(values)
    }
    fn deserialize_f32(self) -> Result<f32, DecodeError> {
        self.deserialize_u32().map(f32::from_bits)
    }
    fn deserialize_f64(self) -> Result<f64, DecodeError> {
        self.deserialize_u64().map(f64::from_bits)
    }
    fn deserialize_str<V: de::SliceVisitor<'de, str>>(self, visitor: V) -> Result<V::Output, DecodeError> {
        let string = String::from_utf8(self.bytes()?).map_err(|_| DecodeError::InvalidUtf8)?;
        visitor.visit_owned(string)
    }
    fn deserialize_bytes<V: de::SliceVisitor<'de, [u8]>>(self, visitor: V) -> Result<V::Output, DecodeError> {
        visitor.visit_owned(self.bytes()?)
    }
    fn deserialize_array_seed<V: de::ArrayVisitor<'de, T::Output>, T: de::DeserializeSeed<'de> + Clone>(
        self,
        visitor: V,
        seed: T,
    ) -> Result<V::Output, DecodeError> {
        let remaining = self.deserialize_u32()? as usize;
        visitor.visit(Array {
            decoder: self,
            seed,
            remaining,
        })
    }
}

impl<'de, R: Read> de::SeqProductAccess<'de> for &mut Decoder<'_, R> {
    type Error = DecodeError;
    fn next_element_seed<T: de::DeserializeSeed<'de>>(&mut self, seed: T) -> Result<Option<T::Output>, DecodeError> {
        seed.deserialize(&mut **self).map(Some)
    }
}
impl<'a, 'b, 'de, R: Read> de::SumAccess<'de> for &'a mut Decoder<'b, R> {
    type Error = DecodeError;
    type Variant = Self;
    fn variant<V: de::VariantVisitor<'de>>(self, visitor: V) -> Result<(V::Output, Self), DecodeError> {
        let tag = self.deserialize_u8()?;
        visitor.visit_tag(tag).map(|variant| (variant, self))
    }
}
impl<'de, R: Read> de::VariantAccess<'de> for &mut Decoder<'_, R> {
    type Error = DecodeError;
    fn deserialize_seed<T: de::DeserializeSeed<'de>>(self, seed: T) -> Result<T::Output, DecodeError> {
        seed.deserialize(self)
    }
}
struct Array<'a, 'b, R, T> {
    decoder: &'a mut Decoder<'b, R>,
    seed: T,
    remaining: usize,
}
impl<'de, R: Read, T: de::DeserializeSeed<'de> + Clone> de::ArrayAccess<'de> for Array<'_, '_, R, T> {
    type Element = T::Output;
    type Error = DecodeError;
    fn next_element(&mut self) -> Result<Option<T::Output>, DecodeError> {
        if self.remaining == 0 {
            return Ok(None);
        }
        self.remaining -= 1;
        self.seed.clone().deserialize(&mut *self.decoder).map(Some)
    }
    fn size_hint(&self) -> Option<usize> {
        // SATS array visitors cap speculative reservations at 4096 elements,
        // just as for the slice decoder. Later collection growth retains the
        // existing SATS allocation behavior (not universally fallible).
        Some(self.remaining.min(4096))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_decode_across_short_refills_and_reject_incomplete_words() {
        // An odd-sized buffer splits offset words, even when the length fits.
        let values = [0u64, 8, 21, 0x1234_5678_90ab_cdef];
        let wire = spacetimedb_sats::bsatn::to_vec(values.as_slice()).unwrap();
        let decode = |bytes: &[u8]| {
            let mut reader = BufReader::with_capacity(13, bytes);
            let mut decoder = Decoder {
                reader: &mut reader,
                io_error: None,
            };
            Vec::<u64>::deserialize(&mut decoder)
        };
        assert_eq!(decode(&wire).unwrap(), values);
        for end in 0..wire.len() {
            assert!(decode(&wire[..end]).is_err());
        }
        assert!(decode(&u32::MAX.to_le_bytes()).is_err());
        assert!(decode(&0u32.to_le_bytes()).unwrap().is_empty());
    }
}
