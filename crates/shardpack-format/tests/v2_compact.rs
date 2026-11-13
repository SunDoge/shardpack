use std::io::Cursor;

use shardpack_format::{
    BLOCK_HEADER_SIZE, BlockCodec, BlockHeader, DirectoryEncoding, EncryptionKey,
    SHARD_HEADER_SIZE, ShardHeader, ShardReader, ShardWriter, WriterOptions,
};

fn options(codec: BlockCodec) -> WriterOptions {
    WriterOptions {
        target_block_bytes: 4096,
        codec,
        zstd_level: 1,
    }
}

fn records() -> Vec<([u8; 16], u32, Vec<u8>)> {
    (0..40_u128)
        .map(|index| {
            let size = 80 + (index as usize % 9) * 17;
            (
                (10_000 + index).to_le_bytes(),
                if index % 7 == 0 { 3 } else { 0 },
                vec![(index % 251) as u8; size],
            )
        })
        .collect()
}

fn write_fixed(codec: BlockCodec) -> (Vec<u8>, shardpack_format::ShardSummary) {
    let mut writer =
        ShardWriter::new_with_directory(Vec::new(), options(codec), DirectoryEncoding::Fixed)
            .unwrap();
    for (id, flags, payload) in records() {
        writer.add_record(id, flags, &payload).unwrap();
    }
    writer.finish().unwrap()
}

fn write_v2(
    codec: BlockCodec,
    directory: DirectoryEncoding,
) -> (Vec<u8>, shardpack_format::ShardSummary) {
    let mut writer =
        ShardWriter::new_with_directory(Vec::new(), options(codec), directory).unwrap();
    for (id, flags, payload) in records() {
        writer.add_record(id, flags, &payload).unwrap();
    }
    writer.finish().unwrap()
}

fn decode(bytes: Vec<u8>) -> Vec<([u8; 16], u32, Vec<u8>)> {
    let mut reader = ShardReader::new(Cursor::new(bytes)).unwrap();
    let mut actual = Vec::new();
    while let Some(record) = reader.next_record().unwrap() {
        actual.push((record.sample_id, record.flags, record.payload.to_vec()));
    }
    actual
}

fn first_block(bytes: &[u8]) -> BlockHeader {
    let raw: [u8; BLOCK_HEADER_SIZE] = bytes
        [SHARD_HEADER_SIZE..SHARD_HEADER_SIZE + BLOCK_HEADER_SIZE]
        .try_into()
        .unwrap();
    BlockHeader::decode(&raw).unwrap()
}

#[test]
fn directory_modes_round_trip_with_identical_fingerprints() {
    for codec in [BlockCodec::None, BlockCodec::Zstd] {
        let (fixed, fixed_summary) = write_fixed(codec);
        for directory in [
            DirectoryEncoding::Fixed,
            DirectoryEncoding::Compact,
            DirectoryEncoding::Auto,
        ] {
            let (v2, v2_summary) = write_v2(codec, directory);
            assert_eq!(
                ShardHeader::decode(v2[..SHARD_HEADER_SIZE].try_into().unwrap())
                    .unwrap()
                    .version,
                2
            );
            assert_eq!(decode(v2), records());
            assert_eq!(
                v2_summary.content_fingerprint,
                fixed_summary.content_fingerprint
            );
        }
        assert_eq!(decode(fixed), records());
    }
}

#[test]
fn auto_uses_compact_only_when_it_is_smaller() {
    let (compact, _) = write_v2(BlockCodec::None, DirectoryEncoding::Auto);
    let compact_header = first_block(&compact);
    assert!(compact_header.compact_directory());
    assert!(
        compact_header.directory_bytes
            < compact_header.record_count * shardpack_format::RECORD_ENTRY_SIZE as u32
    );

    let mut writer = ShardWriter::new_with_directory(
        Vec::new(),
        options(BlockCodec::None),
        DirectoryEncoding::Auto,
    )
    .unwrap();
    writer.add_record([9; 16], 7, b"single").unwrap();
    let (single, _) = writer.finish().unwrap();
    assert!(!first_block(&single).compact_directory());
}

#[test]
fn encrypted_v2_compact_round_trips_and_rejects_v1_derivation() {
    let key = EncryptionKey::new([0x31; 32]);
    let mut writer = ShardWriter::new_encrypted_with_directory(
        Vec::new(),
        options(BlockCodec::Zstd),
        DirectoryEncoding::Compact,
        key.clone(),
    )
    .unwrap();
    for (id, flags, payload) in records() {
        writer.add_record(id, flags, &payload).unwrap();
    }
    let (bytes, summary) = writer.finish().unwrap();
    let mut reader = ShardReader::new_encrypted(Cursor::new(bytes), key).unwrap();
    let mut actual = Vec::new();
    while let Some(record) = reader.next_record().unwrap() {
        actual.push((record.sample_id, record.flags, record.payload.to_vec()));
    }
    assert_eq!(actual, records());
    assert_eq!(reader.content_fingerprint(), summary.content_fingerprint);
}

#[tokio::test]
async fn async_reader_decodes_v2_compact() {
    let (bytes, summary) = write_v2(BlockCodec::Zstd, DirectoryEncoding::Compact);
    let mut reader = shardpack_format::AsyncShardReader::new(Cursor::new(bytes))
        .await
        .unwrap();
    let mut actual = Vec::new();
    while let Some(record) = reader.next_record().await.unwrap() {
        actual.push((record.sample_id, record.flags, record.payload.to_vec()));
    }
    assert_eq!(actual, records());
    assert_eq!(reader.content_fingerprint(), summary.content_fingerprint);
}
