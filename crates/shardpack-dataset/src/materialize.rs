use std::{io::Write, path::Path};

use bytes::Bytes;
use futures_util::TryStreamExt;
use prost::Message;
use shardpack_format::{
    BlockCodec, ContentFingerprint, DirectoryEncoding, EncryptionKey, ShardSummary, ShardWriter,
    WriterOptions,
};
use shardpack_manifest::{layout_id, proto};
use shardpack_storage::{
    Error as StorageError, ImmutableObjectHeaders, ImmutableWriteOptions, Store,
    TempfilePublication,
};

use crate::shuffle::ShuffledSource;
use crate::{EncodedRecord, Error, Result, SourceReader};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OfflineShuffleOptions {
    pub seed: u64,
    pub max_records: usize,
    pub max_bytes: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MissingDataPolicy {
    #[default]
    Fail,
    /// The source adapter intentionally omitted this many records. Adapters
    /// must report the count explicitly; arbitrary source errors still fail.
    Skip { skipped_records: u64 },
}

#[derive(Clone, Debug)]
pub struct MaterializeEncryption {
    pub key_id: String,
    pub key: EncryptionKey,
}

#[derive(Clone, Debug)]
pub struct MaterializeOptions {
    pub store_id: String,
    pub target_shard_bytes: u64,
    pub max_shard_bytes: Option<u64>,
    pub target_block_bytes: usize,
    pub block_codec: BlockCodec,
    pub zstd_level: i32,
    /// Directory policy for binary format v2.
    pub directory_encoding: DirectoryEncoding,
    pub object_prefix: String,
    pub layout_prefix: String,
    pub builder_version: String,
    pub portability: proto::Portability,
    pub durability: proto::Durability,
    pub offline_shuffle: Option<OfflineShuffleOptions>,
    pub missing_data_policy: MissingDataPolicy,
    pub encryption: Option<MaterializeEncryption>,
    /// Use B2-compatible content-addressed writes and cache eligible ciphertext.
    pub cloudflare_b2_publication: bool,
}

impl Default for MaterializeOptions {
    fn default() -> Self {
        Self {
            store_id: "default".into(),
            target_shard_bytes: 1024 * 1024 * 1024,
            max_shard_bytes: None,
            target_block_bytes: 16 * 1024 * 1024,
            block_codec: BlockCodec::None,
            zstd_level: 1,
            directory_encoding: DirectoryEncoding::Auto,
            object_prefix: "shards".into(),
            layout_prefix: "layouts".into(),
            builder_version: env!("CARGO_PKG_VERSION").into(),
            portability: proto::Portability::SelfContained,
            durability: proto::Durability::Durable,
            offline_shuffle: None,
            missing_data_policy: MissingDataPolicy::Fail,
            encryption: None,
            cloudflare_b2_publication: false,
        }
    }
}

impl MaterializeOptions {
    /// Size shards for complete-object caching through Cloudflare and B2.
    #[must_use]
    pub fn cloudflare_b2() -> Self {
        Self {
            target_shard_bytes: 384 * 1024 * 1024,
            max_shard_bytes: Some(480 * 1024 * 1024),
            cloudflare_b2_publication: true,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
pub struct Materialization {
    pub layout: proto::LayoutManifest,
    pub layout_object_key: String,
}

pub async fn materialize_layout<S: SourceReader>(
    source: &mut S,
    snapshot_id: [u8; 32],
    store: &Store,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    materialize_layout_inner(
        source,
        snapshot_id,
        store,
        staging_directory,
        options,
        None,
        None,
    )
    .await
}

/// Coordinates a full materialization with GC and control-plane mutations.
pub async fn materialize_layout_coordinated<S: SourceReader>(
    source: &mut S,
    snapshot_id: [u8; 32],
    store: &Store,
    catalog: &shardpack_catalog::Catalog,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    let lease = catalog
        .acquire_barrier(shardpack_catalog::new_owner_id(), "materialization")
        .await
        .map_err(|source| Error::Catalog { source })?;
    let operation =
        materialize_layout(source, snapshot_id, store, staging_directory, options).await;
    finish_coordinated(catalog, &lease, operation).await
}

pub(crate) async fn finish_coordinated<T>(
    catalog: &shardpack_catalog::Catalog,
    lease: &shardpack_catalog::BarrierLease,
    operation: Result<T>,
) -> Result<T> {
    let release = catalog
        .release_barrier(lease)
        .await
        .map_err(|source| Error::Catalog { source });
    match operation {
        Err(error) => {
            let _ = release;
            Err(error)
        }
        Ok(value) => {
            release?;
            Ok(value)
        }
    }
}

async fn materialize_layout_inner<S: SourceReader>(
    source: &mut S,
    snapshot_id: [u8; 32],
    store: &Store,
    staging_directory: &Path,
    options: &MaterializeOptions,
    expected_records: Option<u64>,
    split_name: Option<&str>,
) -> Result<Materialization> {
    validate_options(options)?;
    let mut source = ShuffledSource::new(source, options.offline_shuffle)?;
    let mut pending = source.next_record()?;
    let mut shards = Vec::new();
    let mut total_fingerprint = ContentFingerprint::default();
    let mut total_bytes = 0_u64;

    while pending.is_some() {
        let mut staging = tempfile::NamedTempFile::new_in(staging_directory)
            .map_err(|source| Error::Staging { source })?;
        let summary = {
            let writer_options = WriterOptions {
                target_block_bytes: options.target_block_bytes,
                codec: options.block_codec,
                zstd_level: options.zstd_level,
            };
            let mut writer = match &options.encryption {
                Some(encryption) => ShardWriter::new_encrypted_with_directory(
                    staging.as_file_mut(),
                    writer_options,
                    options.directory_encoding,
                    encryption.key.clone(),
                ),
                None => ShardWriter::new_with_directory(
                    staging.as_file_mut(),
                    writer_options,
                    options.directory_encoding,
                ),
            }
            .map_err(|source| Error::Format { source })?;
            let mut estimated_bytes = 0_u64;
            let mut record_count = 0_u64;
            loop {
                let Some(record) = pending.take() else { break };
                let record_bytes = estimated_record_bytes(record.payload.len())?;
                let next_estimated_bytes =
                    estimated_bytes
                        .checked_add(record_bytes)
                        .ok_or(Error::InvalidOption {
                            field: "target_shard_bytes",
                            reason: "estimated shard byte size overflow",
                        })?;
                if record_count > 0 && next_estimated_bytes > options.target_shard_bytes {
                    pending = Some(record);
                    break;
                }
                write_record(&mut writer, &record)?;
                estimated_bytes = next_estimated_bytes;
                record_count = record_count.checked_add(1).ok_or(Error::InvalidOption {
                    field: "target_shard_bytes",
                    reason: "shard record count overflow",
                })?;
                pending = source.next_record()?;
            }
            let (_, summary) = writer.finish().map_err(|source| Error::Format { source })?;
            if options
                .max_shard_bytes
                .is_some_and(|maximum| summary.byte_size > maximum)
                && summary.record_count > 1
            {
                return Err(Error::InvalidOption {
                    field: "max_shard_bytes",
                    reason: "completed non-jumbo shard exceeds the hard limit; lower the soft target to leave framing headroom",
                });
            }
            summary
        };

        let key = shard_object_key(&options.object_prefix, &summary.shard_id);
        publish_shard(store, &key, staging, &summary, options).await?;
        total_fingerprint.merge(&summary.content_fingerprint);
        total_bytes = total_bytes
            .checked_add(summary.byte_size)
            .ok_or(Error::InvalidOption {
                field: "target_shard_bytes",
                reason: "aggregate layout byte size overflow",
            })?;
        shards.push(shard_meta(&options.store_id, &key, &summary));
    }

    let (state, materialization_stats) = completion_fields(
        options.missing_data_policy,
        expected_records,
        total_fingerprint.record_count,
    )?;
    let mut layout = proto::LayoutManifest {
        snapshot_id: snapshot_id.to_vec(),
        builder_version: options.builder_version.clone(),
        recipe: Some(proto::LayoutRecipe {
            target_shard_bytes: options.target_shard_bytes,
            target_block_bytes: options.target_block_bytes as u64,
            block_codec: match options.block_codec {
                BlockCodec::None => "none",
                BlockCodec::Zstd => "zstd",
            }
            .into(),
            shuffle_seed: options.offline_shuffle.map(|shuffle| shuffle.seed),
            max_shard_bytes: options.max_shard_bytes,
            container_format_version: Some(2),
            directory_encoding: Some({
                let encoding = options.directory_encoding;
                match encoding {
                    DirectoryEncoding::Fixed => "fixed",
                    DirectoryEncoding::Compact => "compact",
                    DirectoryEncoding::Auto => "auto",
                }
                .to_owned()
            }),
        }),
        portability: options.portability as i32,
        durability: options.durability as i32,
        total_records: total_fingerprint.record_count,
        total_bytes,
        content_fingerprint: Some(proto_fingerprint(total_fingerprint)),
        shards,
        state,
        materialization_stats,
        split_name: split_name.map(str::to_owned),
        created_at: Some(now_timestamp()),
        encryption: options
            .encryption
            .as_ref()
            .map(|encryption| proto::EncryptionDescriptor {
                algorithm: proto::EncryptionAlgorithm::Aes256Gcm as i32,
                key_id: encryption.key_id.clone(),
            }),
        ..Default::default()
    };
    layout.layout_id = layout_id(&layout).0.to_vec();
    shardpack_manifest::validate_layout(&layout).map_err(|source| Error::Manifest { source })?;
    let layout_id: [u8; 32] = layout
        .layout_id
        .as_slice()
        .try_into()
        .expect("validated layout ID");
    let layout_object_key = manifest_object_key(&options.layout_prefix, &layout_id);
    layout = publish_materialized_layout(store, &layout_object_key, layout, options).await?;
    Ok(Materialization {
        layout,
        layout_object_key,
    })
}

pub(crate) fn completion_fields(
    policy: MissingDataPolicy,
    expected_records: Option<u64>,
    written_records: u64,
) -> Result<(i32, Option<proto::MaterializationStats>)> {
    match policy {
        MissingDataPolicy::Fail => {
            if expected_records.is_some_and(|expected| expected != written_records) {
                return Err(Error::SnapshotLayoutMismatch {
                    reason: "materialized record count differs from snapshot",
                });
            }
            Ok((proto::LayoutState::Complete as i32, None))
        }
        MissingDataPolicy::Skip { skipped_records } => {
            let actual_expected =
                written_records
                    .checked_add(skipped_records)
                    .ok_or(Error::InvalidOption {
                        field: "missing_data_policy",
                        reason: "record count overflow",
                    })?;
            if expected_records.is_some_and(|expected| expected != actual_expected) {
                return Err(Error::SnapshotLayoutMismatch {
                    reason: "written plus skipped records differs from snapshot",
                });
            }
            Ok((
                if skipped_records == 0 {
                    proto::LayoutState::Complete as i32
                } else {
                    proto::LayoutState::Incomplete as i32
                },
                Some(proto::MaterializationStats {
                    expected_records: expected_records.unwrap_or(actual_expected),
                    written_records,
                    skipped_records,
                }),
            ))
        }
    }
}

pub async fn materialize_snapshot_layout<S: SourceReader>(
    source: &mut S,
    snapshot: &proto::SnapshotManifest,
    store: &Store,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    shardpack_manifest::validate_snapshot(snapshot).map_err(|source| Error::Manifest { source })?;
    let snapshot_id: [u8; 32] = snapshot
        .snapshot_id
        .as_slice()
        .try_into()
        .expect("validated snapshot ID");
    let mut effective = options.clone();
    effective.portability = proto::Portability::try_from(snapshot.portability).map_err(|_| {
        Error::SnapshotLayoutMismatch {
            reason: "snapshot portability is invalid",
        }
    })?;
    materialize_layout_inner(
        source,
        snapshot_id,
        store,
        staging_directory,
        &effective,
        Some(snapshot.logical_record_count),
        None,
    )
    .await
}

pub async fn materialize_snapshot_split_layout<S: SourceReader>(
    source: &mut S,
    snapshot: &proto::SnapshotManifest,
    split_name: &str,
    store: &Store,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    shardpack_manifest::validate_snapshot(snapshot).map_err(|source| Error::Manifest { source })?;
    let split = snapshot
        .splits
        .iter()
        .find(|split| split.name == split_name)
        .ok_or(Error::SnapshotLayoutMismatch {
            reason: "requested split does not exist in snapshot",
        })?;
    let snapshot_id = snapshot
        .snapshot_id
        .as_slice()
        .try_into()
        .expect("validated snapshot ID");
    let mut effective = options.clone();
    effective.portability = proto::Portability::try_from(snapshot.portability).map_err(|_| {
        Error::SnapshotLayoutMismatch {
            reason: "snapshot portability is invalid",
        }
    })?;
    materialize_layout_inner(
        source,
        snapshot_id,
        store,
        staging_directory,
        &effective,
        Some(split.record_count),
        Some(split_name),
    )
    .await
}

pub async fn materialize_snapshot_split_layout_coordinated<S: SourceReader>(
    source: &mut S,
    snapshot: &proto::SnapshotManifest,
    split_name: &str,
    store: &Store,
    catalog: &shardpack_catalog::Catalog,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    let lease = catalog
        .acquire_barrier(shardpack_catalog::new_owner_id(), "split-materialization")
        .await
        .map_err(|source| Error::Catalog { source })?;
    let operation = materialize_snapshot_split_layout(
        source,
        snapshot,
        split_name,
        store,
        staging_directory,
        options,
    )
    .await;
    finish_coordinated(catalog, &lease, operation).await
}

pub async fn materialize_snapshot_layout_coordinated<S: SourceReader>(
    source: &mut S,
    snapshot: &proto::SnapshotManifest,
    store: &Store,
    catalog: &shardpack_catalog::Catalog,
    staging_directory: &Path,
    options: &MaterializeOptions,
) -> Result<Materialization> {
    let lease = catalog
        .acquire_barrier(
            shardpack_catalog::new_owner_id(),
            "snapshot-materialization",
        )
        .await
        .map_err(|source| Error::Catalog { source })?;
    let operation =
        materialize_snapshot_layout(source, snapshot, store, staging_directory, options).await;
    finish_coordinated(catalog, &lease, operation).await
}

pub(crate) fn write_record<W: Write>(
    writer: &mut ShardWriter<W>,
    record: &EncodedRecord,
) -> Result<()> {
    writer
        .add_record(record.sample_id, record.flags, &record.payload)
        .map_err(|source| Error::Format { source })
}

pub(crate) async fn publish_shard(
    store: &Store,
    key: &str,
    staging: tempfile::NamedTempFile,
    summary: &ShardSummary,
    options: &MaterializeOptions,
) -> Result<()> {
    let cacheable = options.cloudflare_b2_publication
        && options.encryption.is_some()
        && options
            .max_shard_bytes
            .is_some_and(|max| summary.byte_size <= max);
    let headers = cacheable.then_some(ImmutableObjectHeaders {
        cache_control: "public, max-age=31536000, immutable",
        content_type: "application/x-shardpack",
    });
    match store
        .publish_tempfile_immutable_with_options(
            key,
            staging,
            ImmutableWriteOptions {
                headers,
                versioned_content_addressed: options.cloudflare_b2_publication,
            },
        )
        .await
    {
        Ok(TempfilePublication::AtomicFilesystem) => Ok(()),
        Ok(TempfilePublication::Streamed) | Err(StorageError::AlreadyExists { .. }) => {
            verify_uploaded_shard(store, key, summary).await
        }
        Err(source) => Err(Error::Storage { source }),
    }
}

pub(crate) async fn verify_uploaded_shard(
    store: &Store,
    key: &str,
    summary: &ShardSummary,
) -> Result<()> {
    let mut stream = store
        .stream(key)
        .await
        .map_err(|source| Error::Storage { source })?;
    let mut hasher = blake3::Hasher::new();
    let mut bytes = 0_u64;
    while let Some(chunk) = stream
        .try_next()
        .await
        .map_err(|source| Error::Storage { source })?
    {
        hasher.update(&chunk);
        bytes = bytes
            .checked_add(chunk.len() as u64)
            .ok_or(Error::ObjectIdentityMismatch {
                key: key.to_owned(),
            })?;
    }
    if bytes != summary.byte_size || hasher.finalize().as_bytes() != &summary.shard_id {
        return Err(Error::ObjectIdentityMismatch {
            key: key.to_owned(),
        });
    }
    Ok(())
}

pub(crate) fn shard_meta(store_id: &str, key: &str, summary: &ShardSummary) -> proto::ShardMeta {
    proto::ShardMeta {
        shard_id: summary.shard_id.to_vec(),
        location: Some(proto::ObjectLocation {
            store_id: store_id.to_owned(),
            object_key: key.to_owned(),
        }),
        byte_size: summary.byte_size,
        record_count: summary.record_count,
        block_count: summary.block_count,
        content_fingerprint: Some(proto_fingerprint(summary.content_fingerprint)),
    }
}

pub(crate) fn proto_fingerprint(value: ContentFingerprint) -> proto::ContentFingerprint {
    proto::ContentFingerprint {
        record_count: value.record_count,
        accumulator_a: value.accumulator_a.to_vec(),
        accumulator_b: value.accumulator_b.to_vec(),
    }
}

pub(crate) fn estimated_record_bytes(payload_bytes: usize) -> Result<u64> {
    u64::try_from(payload_bytes)
        .ok()
        .and_then(|bytes| bytes.checked_add(shardpack_format::RECORD_ENTRY_SIZE as u64))
        .ok_or(Error::InvalidOption {
            field: "target_shard_bytes",
            reason: "record storage estimate overflow",
        })
}

pub(crate) fn validate_options(options: &MaterializeOptions) -> Result<()> {
    if options.store_id.is_empty() {
        return Err(Error::InvalidOption {
            field: "store_id",
            reason: "must not be empty",
        });
    }
    if options
        .encryption
        .as_ref()
        .is_some_and(|encryption| encryption.key_id.is_empty())
    {
        return Err(Error::InvalidOption {
            field: "encryption.key_id",
            reason: "must not be empty",
        });
    }
    if options.target_shard_bytes == 0 {
        return Err(Error::InvalidOption {
            field: "target_shard_bytes",
            reason: "must be greater than zero",
        });
    }
    if options
        .max_shard_bytes
        .is_some_and(|maximum| maximum < options.target_shard_bytes)
    {
        return Err(Error::InvalidOption {
            field: "max_shard_bytes",
            reason: "must be greater than or equal to target_shard_bytes",
        });
    }
    if options.target_block_bytes == 0 {
        return Err(Error::InvalidOption {
            field: "target_block_bytes",
            reason: "must be greater than zero",
        });
    }
    if options
        .offline_shuffle
        .is_some_and(|shuffle| shuffle.max_records == 0 || shuffle.max_bytes == 0)
    {
        return Err(Error::InvalidOption {
            field: "offline_shuffle",
            reason: "record and byte limits must be greater than zero",
        });
    }
    if options.object_prefix.is_empty()
        || options.object_prefix.starts_with('/')
        || options.object_prefix.ends_with('/')
    {
        return Err(Error::InvalidOption {
            field: "object_prefix",
            reason: "must be a normalized relative prefix",
        });
    }
    if options.layout_prefix.is_empty()
        || options.layout_prefix.starts_with('/')
        || options.layout_prefix.ends_with('/')
    {
        return Err(Error::InvalidOption {
            field: "layout_prefix",
            reason: "must be a normalized relative prefix",
        });
    }
    Ok(())
}

#[must_use]
pub fn shard_object_key(prefix: &str, shard_id: &[u8; 32]) -> String {
    let hash = hex::encode(shard_id);
    format!("{prefix}/{}/{}/{}.spk", &hash[..2], &hash[2..4], hash)
}

pub(crate) fn manifest_object_key(prefix: &str, layout_id: &[u8; 32]) -> String {
    let hash = hex::encode(layout_id);
    format!("{prefix}/{}/{}/{}.layout.pb", &hash[..2], &hash[2..4], hash)
}

pub(crate) async fn publish_layout(
    store: &Store,
    key: &str,
    layout: proto::LayoutManifest,
) -> Result<proto::LayoutManifest> {
    publish_layout_with_options(store, key, layout, ImmutableWriteOptions::default()).await
}

pub(crate) async fn publish_materialized_layout(
    store: &Store,
    key: &str,
    mut layout: proto::LayoutManifest,
    options: &MaterializeOptions,
) -> Result<proto::LayoutManifest> {
    if options.cloudflare_b2_publication && store.operator().info().scheme() == "s3" {
        // LayoutId does not include created_at. Normalize it so concurrent
        // writers of the same layout publish identical bytes.
        layout.created_at = None;
    }
    publish_layout_with_options(
        store,
        key,
        layout,
        ImmutableWriteOptions {
            versioned_content_addressed: options.cloudflare_b2_publication,
            ..Default::default()
        },
    )
    .await
}

async fn publish_layout_with_options(
    store: &Store,
    key: &str,
    layout: proto::LayoutManifest,
    options: ImmutableWriteOptions<'_>,
) -> Result<proto::LayoutManifest> {
    let bytes = Bytes::from(layout.encode_to_vec());
    match store
        .write_bytes_immutable_with_options(key, bytes, options)
        .await
    {
        Ok(()) => Ok(layout),
        Err(StorageError::AlreadyExists { .. }) => {
            let bytes = store
                .read_all_limited(key, crate::DEFAULT_MAX_MANIFEST_BYTES)
                .await
                .map_err(|source| Error::Storage { source })?;
            let existing =
                proto::LayoutManifest::decode(bytes).map_err(|source| Error::Manifest {
                    source: shardpack_manifest::Error::Decode { source },
                })?;
            shardpack_manifest::validate_layout(&existing)
                .map_err(|source| Error::Manifest { source })?;
            if existing.layout_id == layout.layout_id {
                Ok(existing)
            } else {
                Err(Error::ObjectIdentityMismatch {
                    key: key.to_owned(),
                })
            }
        }
        Err(source) => Err(Error::Storage { source }),
    }
}

pub(crate) fn now_timestamp() -> prost_types::Timestamp {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    prost_types::Timestamp {
        seconds: i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(elapsed.subsec_nanos()).expect("nanoseconds fit i32"),
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MaterializeEncryption, MaterializeOptions, MissingDataPolicy, materialize_layout,
        materialize_snapshot_split_layout,
    };
    use crate::{EncodedRecord, Result, SourceReader};
    use bytes::Bytes;
    use prost::Message;
    use shardpack_format::DirectoryEncoding;
    use shardpack_manifest::proto;

    struct Records(std::vec::IntoIter<EncodedRecord>);
    impl SourceReader for Records {
        fn next_record(&mut self) -> Result<Option<EncodedRecord>> {
            Ok(self.0.next())
        }
    }

    #[test]
    fn cloudflare_b2_profile_leaves_headroom_for_framing() {
        let options = MaterializeOptions::cloudflare_b2();
        assert_eq!(options.target_shard_bytes, 402_653_184);
        assert_eq!(options.max_shard_bytes, Some(503_316_480));
        assert_eq!(options.target_block_bytes, 16_777_216);
        assert!(options.cloudflare_b2_publication);
        assert_eq!(
            MaterializeOptions::default().target_shard_bytes,
            1_073_741_824
        );
        assert_eq!(MaterializeOptions::default().max_shard_bytes, None);
    }

    #[tokio::test]
    async fn writes_multiple_content_addressed_shards_and_layout() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let records = (0..5_u8)
            .map(|n| EncodedRecord {
                sample_id: [n; 16],
                flags: 0,
                payload: Bytes::from(vec![n; 10]),
            })
            .collect::<Vec<_>>();
        let mut source = Records(records.into_iter());
        let options = MaterializeOptions {
            target_shard_bytes: 76,
            target_block_bytes: 16,
            ..Default::default()
        };
        let result = materialize_layout(&mut source, [9; 32], &store, staging.path(), &options)
            .await
            .unwrap();
        assert_eq!(result.layout.total_records, 5);
        assert_eq!(result.layout.shards.len(), 3);
        store
            .operator()
            .stat(&result.layout_object_key)
            .await
            .unwrap();
        for shard in &result.layout.shards {
            store
                .operator()
                .stat(&shardpack_manifest::object_location(shard).object_key)
                .await
                .unwrap();
        }

        let records = (0..5_u8)
            .map(|n| EncodedRecord {
                sample_id: [n; 16],
                flags: 0,
                payload: Bytes::from(vec![n; 10]),
            })
            .collect::<Vec<_>>();
        let mut retry_source = Records(records.into_iter());
        let retry =
            materialize_layout(&mut retry_source, [9; 32], &store, staging.path(), &options)
                .await
                .unwrap();
        assert_eq!(result.layout.encode_to_vec(), retry.layout.encode_to_vec());
    }

    #[tokio::test]
    async fn hard_shard_limit_rejects_non_jumbo_overflow_but_allows_one_jumbo_record() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let options = MaterializeOptions {
            target_shard_bytes: 76,
            max_shard_bytes: Some(200),
            target_block_bytes: 16,
            ..Default::default()
        };
        let mut ordinary = Records(
            (0..2_u8)
                .map(|value| EncodedRecord {
                    sample_id: [value; 16],
                    flags: 0,
                    payload: Bytes::from(vec![value; 10]),
                })
                .collect::<Vec<_>>()
                .into_iter(),
        );
        let error = materialize_layout(&mut ordinary, [0x31; 32], &store, staging.path(), &options)
            .await
            .unwrap_err();
        assert!(error.to_string().contains("non-jumbo shard exceeds"));

        let mut jumbo = Records(
            vec![EncodedRecord {
                sample_id: [9; 16],
                flags: 0,
                payload: Bytes::from(vec![9; 256]),
            }]
            .into_iter(),
        );
        let result = materialize_layout(&mut jumbo, [0x32; 32], &store, staging.path(), &options)
            .await
            .unwrap();
        assert_eq!(result.layout.shards.len(), 1);
        assert!(result.layout.shards[0].byte_size > 200);
        assert_eq!(result.layout.recipe.unwrap().max_shard_bytes, Some(200));
    }

    #[tokio::test]
    async fn materializes_encrypted_shards_and_records_only_the_key_id() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let key = shardpack_format::EncryptionKey::new([0x81; 32]);
        let mut source = Records(
            vec![EncodedRecord {
                sample_id: [8; 16],
                flags: 0,
                payload: Bytes::from_static(b"private"),
            }]
            .into_iter(),
        );
        let result = materialize_layout(
            &mut source,
            [8; 32],
            &store,
            staging.path(),
            &MaterializeOptions {
                encryption: Some(MaterializeEncryption {
                    key_id: "kms://dataset/key-8".into(),
                    key: key.clone(),
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            result.layout.encryption.as_ref().unwrap().key_id,
            "kms://dataset/key-8"
        );
        let object = store
            .open_reader(&shardpack_manifest::object_location(&result.layout.shards[0]).object_key)
            .await
            .unwrap();
        let mut reader = shardpack_format::AsyncShardReader::new_encrypted(object, key)
            .await
            .unwrap();
        assert_eq!(
            reader.next_record().await.unwrap().unwrap().payload,
            "private"
        );
    }

    #[tokio::test]
    async fn materializes_compact_with_the_same_content_fingerprint_as_fixed() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let records = || {
            (0..32_u128)
                .map(|value| EncodedRecord {
                    sample_id: (10_000 + value).to_le_bytes(),
                    flags: u32::from(value % 7 == 0),
                    payload: Bytes::from(vec![value as u8; 20 + value as usize]),
                })
                .collect::<Vec<_>>()
        };

        let mut fixed_source = Records(records().into_iter());
        let fixed = materialize_layout(
            &mut fixed_source,
            [0x91; 32],
            &store,
            staging.path(),
            &MaterializeOptions {
                directory_encoding: DirectoryEncoding::Fixed,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut v2_source = Records(records().into_iter());
        let v2 = materialize_layout(
            &mut v2_source,
            [0x91; 32],
            &store,
            staging.path(),
            &MaterializeOptions {
                directory_encoding: DirectoryEncoding::Compact,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        assert_eq!(
            v2.layout.content_fingerprint,
            fixed.layout.content_fingerprint
        );
        assert_ne!(
            v2.layout.shards[0].shard_id,
            fixed.layout.shards[0].shard_id
        );
        let recipe = v2.layout.recipe.as_ref().unwrap();
        assert_eq!(recipe.container_format_version, Some(2));
        assert_eq!(recipe.directory_encoding.as_deref(), Some("compact"));

        let object_key = &shardpack_manifest::object_location(&v2.layout.shards[0]).object_key;
        let object = store.open_reader(object_key).await.unwrap();
        let mut reader = shardpack_format::AsyncShardReader::new(object)
            .await
            .unwrap();
        let mut count = 0;
        while reader.next_record().await.unwrap().is_some() {
            count += 1;
        }
        assert_eq!(count, 32);
    }

    #[tokio::test]
    async fn publishes_a_layout_for_one_snapshot_split() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let mut snapshot = proto::SnapshotManifest {
            dataset_id: "split-dataset".into(),
            source: Some(proto::SnapshotSource {
                source: Some(proto::snapshot_source::Source::Imported(
                    proto::ImportedSource { description: None },
                )),
            }),
            record_schema: Some(proto::RecordSchemaDescriptor {
                codec_name: "test".into(),
                codec_version: 1,
                schema_id: vec![1; 32],
                embedded_schema: None,
            }),
            splits: vec![
                proto::SplitDescriptor {
                    name: "train".into(),
                    record_count: 2,
                    assignment: "hash(sample_id, 7)".into(),
                    hash_upper_bound: Some(8),
                },
                proto::SplitDescriptor {
                    name: "val".into(),
                    record_count: 1,
                    assignment: "hash(sample_id, 7)".into(),
                    hash_upper_bound: Some(10),
                },
            ],
            split_assignment: Some(proto::SplitAssignment {
                seed: 7,
                modulus: 10,
                group_field: None,
            }),
            portability: proto::Portability::SelfContained as i32,
            durability: proto::Durability::Durable as i32,
            logical_record_count: 3,
            ..Default::default()
        };
        snapshot.snapshot_id = shardpack_manifest::snapshot_id(&snapshot).0.to_vec();
        let records = (0..2_u8)
            .map(|value| EncodedRecord {
                sample_id: [value; 16],
                flags: 0,
                payload: Bytes::from(vec![value; 4]),
            })
            .collect::<Vec<_>>();
        let mut source = Records(records.into_iter());
        let result = materialize_snapshot_split_layout(
            &mut source,
            &snapshot,
            "train",
            &store,
            staging.path(),
            &MaterializeOptions::default(),
        )
        .await
        .unwrap();
        assert_eq!(result.layout.split_name.as_deref(), Some("train"));
        assert_eq!(result.layout.total_records, 2);
    }

    #[tokio::test]
    async fn skip_policy_publishes_explicitly_incomplete_counts() {
        let root = tempfile::tempdir().unwrap();
        let staging = tempfile::tempdir().unwrap();
        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let mut source = Records(
            vec![EncodedRecord {
                sample_id: [1; 16],
                flags: 0,
                payload: Bytes::from_static(b"available"),
            }]
            .into_iter(),
        );
        let result = materialize_layout(
            &mut source,
            [4; 32],
            &store,
            staging.path(),
            &MaterializeOptions {
                missing_data_policy: MissingDataPolicy::Skip { skipped_records: 2 },
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(
            proto::LayoutState::try_from(result.layout.state),
            Ok(proto::LayoutState::Incomplete)
        );
        assert_eq!(
            result.layout.materialization_stats,
            Some(proto::MaterializationStats {
                expected_records: 3,
                written_records: 1,
                skipped_records: 2,
            })
        );
        assert!(shardpack_manifest::validate_layout(&result.layout).is_ok());
    }
}
