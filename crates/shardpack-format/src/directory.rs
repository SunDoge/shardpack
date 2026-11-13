use crate::{Error, Result};

pub const RECORD_ENTRY_SIZE: usize = 28;
const COMPACT_HEADER_SIZE: usize = 4;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DirectoryEncoding {
    #[default]
    Fixed,
    Compact,
    Auto,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecordEntry {
    pub sample_id: [u8; 16],
    pub payload_size: u64,
    pub flags: u32,
}

impl RecordEntry {
    #[must_use]
    pub fn encode(&self) -> [u8; RECORD_ENTRY_SIZE] {
        let mut out = [0; RECORD_ENTRY_SIZE];
        out[..16].copy_from_slice(&self.sample_id);
        out[16..24].copy_from_slice(&self.payload_size.to_le_bytes());
        out[24..].copy_from_slice(&self.flags.to_le_bytes());
        out
    }
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() != RECORD_ENTRY_SIZE {
            return Err(Error::InvalidDirectory {
                reason: "bad entry size",
            });
        }
        Ok(Self {
            sample_id: bytes[..16].try_into().expect("fixed slice"),
            payload_size: u64::from_le_bytes(bytes[16..24].try_into().expect("fixed slice")),
            flags: u32::from_le_bytes(bytes[24..].try_into().expect("fixed slice")),
        })
    }
}

pub(crate) fn encode_directory(
    entries: &[RecordEntry],
    encoding: DirectoryEncoding,
    output: &mut Vec<u8>,
) -> Result<bool> {
    if entries.is_empty() {
        return Err(Error::InvalidDirectory {
            reason: "cannot encode an empty block directory",
        });
    }
    match encoding {
        DirectoryEncoding::Fixed => {
            encode_fixed(entries, output);
            Ok(false)
        }
        DirectoryEncoding::Compact => {
            encode_compact(entries, output)?;
            Ok(true)
        }
        DirectoryEncoding::Auto => {
            encode_compact(entries, output)?;
            let fixed_size =
                entries
                    .len()
                    .checked_mul(RECORD_ENTRY_SIZE)
                    .ok_or(Error::InvalidDirectory {
                        reason: "directory size overflow",
                    })?;
            if output.len() < fixed_size {
                Ok(true)
            } else {
                encode_fixed(entries, output);
                Ok(false)
            }
        }
    }
}

fn encode_fixed(entries: &[RecordEntry], output: &mut Vec<u8>) {
    output.clear();
    output.reserve(entries.len().saturating_mul(RECORD_ENTRY_SIZE));
    for entry in entries {
        output.extend_from_slice(&entry.encode());
    }
}

fn encode_compact(entries: &[RecordEntry], output: &mut Vec<u8>) -> Result<()> {
    let consecutive = entries.iter().enumerate().all(|(index, entry)| {
        u128::from_le_bytes(entries[0].sample_id)
            .checked_add(index as u128)
            .is_some_and(|expected| expected.to_le_bytes() == entry.sample_id)
    });
    let constant_size = entries
        .iter()
        .all(|entry| entry.payload_size == entries[0].payload_size);
    let all_zero_flags = entries.iter().all(|entry| entry.flags == 0);
    let constant_flags =
        !all_zero_flags && entries.iter().all(|entry| entry.flags == entries[0].flags);

    output.clear();
    output.extend_from_slice(&[
        1,
        u8::from(consecutive),
        u8::from(!constant_size),
        if all_zero_flags {
            0
        } else if constant_flags {
            1
        } else {
            2
        },
    ]);
    if consecutive {
        output.extend_from_slice(&entries[0].sample_id);
    } else {
        for entry in entries {
            output.extend_from_slice(&entry.sample_id);
        }
    }
    if constant_size {
        output.extend_from_slice(&entries[0].payload_size.to_le_bytes());
    } else {
        for entry in entries {
            encode_uleb128(entry.payload_size, output);
        }
    }
    if constant_flags {
        output.extend_from_slice(&entries[0].flags.to_le_bytes());
    } else if !all_zero_flags {
        for entry in entries {
            encode_uleb128(u64::from(entry.flags), output);
        }
    }
    Ok(())
}

pub(crate) fn decode_directory(
    bytes: &[u8],
    record_count: u32,
    compact: bool,
) -> Result<Vec<RecordEntry>> {
    let count = record_count as usize;
    if !compact {
        let expected = count
            .checked_mul(RECORD_ENTRY_SIZE)
            .ok_or(Error::InvalidDirectory {
                reason: "directory size overflow",
            })?;
        if bytes.len() != expected {
            return Err(Error::InvalidDirectory {
                reason: "directory size does not match record count",
            });
        }
        return bytes
            .as_chunks::<RECORD_ENTRY_SIZE>()
            .0
            .iter()
            .map(|entry| RecordEntry::decode(entry))
            .collect();
    }
    if bytes.len() < COMPACT_HEADER_SIZE || bytes[0] != 1 {
        return Err(Error::InvalidDirectory {
            reason: "unsupported compact directory encoding",
        });
    }
    let (id_mode, size_mode, flags_mode) = (bytes[1], bytes[2], bytes[3]);
    if id_mode > 1 || size_mode > 1 || flags_mode > 2 {
        return Err(Error::InvalidDirectory {
            reason: "unsupported compact directory mode",
        });
    }
    let mut offset = COMPACT_HEADER_SIZE;
    let mut entries = Vec::with_capacity(count);
    match id_mode {
        0 => {
            for _ in 0..count {
                entries.push(RecordEntry {
                    sample_id: take_array::<16>(bytes, &mut offset)?,
                    payload_size: 0,
                    flags: 0,
                });
            }
        }
        1 => {
            let base = u128::from_le_bytes(take_array::<16>(bytes, &mut offset)?);
            for index in 0..count {
                let sample_id = base
                    .checked_add(index as u128)
                    .ok_or(Error::InvalidDirectory {
                        reason: "consecutive SampleId overflow",
                    })?;
                entries.push(RecordEntry {
                    sample_id: sample_id.to_le_bytes(),
                    payload_size: 0,
                    flags: 0,
                });
            }
        }
        _ => unreachable!(),
    }
    if size_mode == 0 {
        let size = u64::from_le_bytes(take_array::<8>(bytes, &mut offset)?);
        for entry in &mut entries {
            entry.payload_size = size;
        }
    } else {
        for entry in &mut entries {
            entry.payload_size = decode_uleb128(bytes, &mut offset, u64::MAX)?;
        }
    }
    match flags_mode {
        0 => {}
        1 => {
            let flags = u32::from_le_bytes(take_array::<4>(bytes, &mut offset)?);
            for entry in &mut entries {
                entry.flags = flags;
            }
        }
        2 => {
            for entry in &mut entries {
                entry.flags =
                    u32::try_from(decode_uleb128(bytes, &mut offset, u64::from(u32::MAX))?)
                        .expect("decoder bounded the value to u32");
            }
        }
        _ => unreachable!(),
    }
    if offset != bytes.len() {
        return Err(Error::InvalidDirectory {
            reason: "trailing compact directory bytes",
        });
    }
    Ok(entries)
}

fn take_array<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N]> {
    let end = offset.checked_add(N).ok_or(Error::InvalidDirectory {
        reason: "compact directory offset overflow",
    })?;
    let value = bytes.get(*offset..end).ok_or(Error::InvalidDirectory {
        reason: "truncated compact directory",
    })?;
    *offset = end;
    Ok(value
        .try_into()
        .expect("slice has the requested fixed length"))
}

fn encode_uleb128(mut value: u64, output: &mut Vec<u8>) {
    loop {
        let byte = (value & 0x7f) as u8;
        value >>= 7;
        output.push(if value == 0 { byte } else { byte | 0x80 });
        if value == 0 {
            return;
        }
    }
}

fn decode_uleb128(bytes: &[u8], offset: &mut usize, maximum: u64) -> Result<u64> {
    let start = *offset;
    let mut value = 0_u64;
    for index in 0..10 {
        let byte = *bytes.get(*offset).ok_or(Error::InvalidDirectory {
            reason: "truncated compact directory varint",
        })?;
        *offset += 1;
        let part = u64::from(byte & 0x7f);
        if index == 9 && part > 1 {
            return Err(Error::InvalidDirectory {
                reason: "compact directory varint overflow",
            });
        }
        value |= part << (index * 7);
        if byte & 0x80 == 0 {
            if *offset - start > 1 && part == 0 {
                return Err(Error::InvalidDirectory {
                    reason: "non-minimal compact directory varint",
                });
            }
            if value > maximum {
                return Err(Error::InvalidDirectory {
                    reason: "compact directory varint exceeds field width",
                });
            }
            return Ok(value);
        }
    }
    Err(Error::InvalidDirectory {
        reason: "compact directory varint overflow",
    })
}

#[cfg(test)]
mod tests {
    use super::{DirectoryEncoding, RecordEntry, decode_directory, encode_directory};

    #[test]
    fn compact_round_trips_all_modes() {
        let cases = [
            vec![RecordEntry {
                sample_id: 7_u128.to_le_bytes(),
                payload_size: 3,
                flags: 0,
            }],
            vec![
                RecordEntry {
                    sample_id: 9_u128.to_le_bytes(),
                    payload_size: 3,
                    flags: 5,
                },
                RecordEntry {
                    sample_id: 10_u128.to_le_bytes(),
                    payload_size: 130,
                    flags: 5,
                },
            ],
            vec![
                RecordEntry {
                    sample_id: [1; 16],
                    payload_size: 1,
                    flags: 1,
                },
                RecordEntry {
                    sample_id: [3; 16],
                    payload_size: 2,
                    flags: u32::MAX,
                },
            ],
        ];
        for entries in cases {
            let mut encoded = Vec::new();
            assert!(encode_directory(&entries, DirectoryEncoding::Compact, &mut encoded).unwrap());
            assert_eq!(
                decode_directory(&encoded, entries.len() as u32, true).unwrap(),
                entries
            );
        }
    }

    #[test]
    fn rejects_non_minimal_and_trailing_compact_bytes() {
        let mut non_minimal = vec![1, 1, 1, 0];
        non_minimal.extend_from_slice(&0_u128.to_le_bytes());
        non_minimal.extend_from_slice(&[0x80, 0]);
        assert!(decode_directory(&non_minimal, 1, true).is_err());

        let entries = [RecordEntry {
            sample_id: [4; 16],
            payload_size: 1,
            flags: 0,
        }];
        let mut encoded = Vec::new();
        encode_directory(&entries, DirectoryEncoding::Compact, &mut encoded).unwrap();
        encoded.push(0);
        assert!(decode_directory(&encoded, 1, true).is_err());
    }
}
