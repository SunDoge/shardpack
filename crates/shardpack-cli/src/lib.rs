use std::{
    ffi::OsString,
    path::{Path, PathBuf},
};

use shardpack_catalog::Catalog;
use shardpack_dataset::{
    ImportOptions, MaterializeEncryption, MaterializeOptions,
    import_shardpack_coordinated_with_registry, load_layout, load_snapshot,
    rebalance_layout_transaction_with_registry,
};
use shardpack_format::{BLOCK_HEADER_SIZE, BlockCodec, RECORD_ENTRY_SIZE, SHARD_HEADER_SIZE};
use shardpack_manifest::{LayoutId, SnapshotId, proto};
use shardpack_runtime::{DatasetReader, IncompleteLayoutPolicy};
use shardpack_storage::{S3Options, Store, StoreRegistry};
use snafu::Snafu;
use usage_rs::{Args, Cli, Subcommands, ValueEnum};

mod schema_bundle;

#[derive(Debug, Snafu)]
enum Error {
    #[snafu(display("configuration failed: {source}"))]
    Config { source: shardpack_config::Error },
    #[snafu(display("storage initialization failed: {source}"))]
    Storage { source: shardpack_storage::Error },
    #[snafu(display("ShardPack operation failed: {source}"))]
    Dataset { source: shardpack_dataset::Error },
    #[snafu(display("runtime verification failed: {source}"))]
    Runtime { source: shardpack_runtime::Error },
    #[snafu(display("catalog operation failed: {source}"))]
    Catalog { source: shardpack_catalog::Error },
    #[snafu(display("garbage collection failed: {source}"))]
    Gc { source: shardpack_gc::Error },
    #[snafu(display("manifest ID is invalid: {source}"))]
    Manifest { source: shardpack_manifest::Error },
    #[snafu(display("cannot read {path}: {source}", path = path.display()))]
    ReadFile {
        path: PathBuf,
        source: std::io::Error,
    },
    #[snafu(display("invalid hexadecimal schema ID: {source}"))]
    Hex { source: hex::FromHexError },
    #[snafu(display("compression analysis failed: {source}"))]
    Compression { source: zrip::CompressError },
    #[snafu(display("invalid analysis option: {reason}"))]
    InvalidAnalysisOption { reason: &'static str },
    #[snafu(display("refusing destructive GC without --yes"))]
    ConfirmationRequired,
    #[snafu(display("invalid rebalance option: {reason}"))]
    InvalidRebalanceOption { reason: &'static str },
    #[snafu(display("schema bundle error: {reason}"))]
    SchemaBundle { reason: String },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Operate immutable ShardPack datasets.
#[derive(Debug, Cli)]
#[usage(bin = "shardpack", version = env!("CARGO_PKG_VERSION"))]
struct Cli {
    /// TOML configuration file. Defaults to SHARDPACK_CONFIG or the XDG path.
    #[usage(long, global, env = "SHARDPACK_CONFIG")]
    config: Option<PathBuf>,

    /// Named store from the configuration file.
    #[usage(long, global)]
    store: Option<String>,

    /// Local OpenDAL filesystem root. Used when --s3-bucket is absent.
    #[usage(long, global, conflicts = "--s3-bucket")]
    root: Option<PathBuf>,

    /// S3 or S3-compatible bucket.
    #[usage(long, global, env = "SHARDPACK_S3_BUCKET")]
    s3_bucket: Option<String>,
    #[usage(long, global, env = "SHARDPACK_S3_ROOT")]
    s3_root: Option<String>,
    #[usage(long, global, env = "SHARDPACK_S3_ENDPOINT")]
    s3_endpoint: Option<String>,
    #[usage(long, global, env = "AWS_REGION")]
    s3_region: Option<String>,
    #[usage(long, global, env = "AWS_ACCESS_KEY_ID")]
    s3_access_key_id: Option<String>,
    #[usage(long, global, env = "AWS_SECRET_ACCESS_KEY")]
    s3_secret_access_key: Option<String>,
    #[usage(long, global, env = "AWS_SESSION_TOKEN")]
    s3_session_token: Option<String>,
    /// Multipart upload part size in bytes (minimum 5 MiB).
    #[usage(
        long,
        global,
        env = "SHARDPACK_S3_WRITE_CHUNK_BYTES",
        default = "16777216"
    )]
    s3_write_chunk_bytes: usize,
    /// Maximum concurrent multipart uploads for one object.
    #[usage(long, global, env = "SHARDPACK_S3_WRITE_CONCURRENCY", default = "8")]
    s3_write_concurrency: usize,

    /// Prefix for mutable catalog records.
    #[usage(long, global)]
    catalog_prefix: Option<String>,

    #[usage(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommands)]
enum Command {
    /// Pack a local schema directory for --embedded-schema-file.
    SchemaPack {
        directory: PathBuf,
        #[usage(long)]
        entrypoint: String,
        #[usage(long)]
        output: PathBuf,
    },
    /// Export a snapshot's embedded multi-file schema to a new local directory.
    SchemaExport {
        snapshot_key: String,
        #[usage(long)]
        output: PathBuf,
    },
    /// Print the validated summary of one manifest.
    Inspect {
        #[usage(value_enum)]
        kind: ManifestKind,
        key: String,
    },
    /// Stream and verify every shard, block, record and aggregate in a layout.
    Verify { layout_key: String },
    /// Sample encoded records and estimate whether block-level Zstd is worthwhile.
    AnalyzeCompression {
        layout_key: String,
        #[usage(long, default = "10000")]
        sample_records: u64,
        #[usage(long, default = "1073741824")]
        sample_bytes: u64,
        /// Override the layout recipe's target block size.
        #[usage(long)]
        target_block_bytes: Option<usize>,
        #[usage(long, default = "1")]
        zstd_level: i32,
        #[usage(long, default = "10.0")]
        minimum_savings_percent: f64,
    },
    /// Import existing shard objects into a durable standalone snapshot.
    Import {
        #[usage(long)]
        dataset_id: String,
        #[usage(long)]
        codec_name: String,
        #[usage(long)]
        codec_version: u32,
        /// 32-byte schema ID encoded as 64 hexadecimal characters.
        #[usage(long)]
        schema_id: String,
        #[usage(long)]
        embedded_schema_file: Option<PathBuf>,
        #[usage(long)]
        description: Option<String>,
        #[usage(long, default = "snapshots")]
        snapshot_prefix: String,
        #[usage(long, default = "layouts")]
        layout_prefix: String,
        #[usage(long, default = "1073741824")]
        target_shard_bytes: u64,
        /// Hard ceiling for non-jumbo shard objects.
        #[usage(long)]
        max_shard_bytes: Option<u64>,
        #[usage(long, default = "16777216")]
        target_block_bytes: u64,
        #[usage(long, value_enum, default = "none")]
        block_codec: Codec,
        /// Object keys in the selected store, or STORE_ID::OBJECT_KEY.
        #[usage(arg, required)]
        shards: Vec<String>,
    },
    /// Copy-on-write repack a layout, validate equivalence and switch preferred.
    Rebalance {
        layout_key: String,
        #[usage(long)]
        staging_directory: PathBuf,
        #[usage(long, default = "shards")]
        object_prefix: String,
        #[usage(long, default = "layouts")]
        layout_prefix: String,
        /// Use the Cloudflare/B2 shard sizing and cache profile.
        #[usage(long)]
        cloudflare_b2: bool,
        #[usage(long)]
        target_shard_bytes: Option<u64>,
        /// Hard ceiling for non-jumbo shard objects.
        #[usage(long)]
        max_shard_bytes: Option<u64>,
        #[usage(long, default = "16777216")]
        target_block_bytes: usize,
        #[usage(long, value_enum, default = "none")]
        block_codec: Codec,
        #[usage(long, default = "3")]
        zstd_level: i32,
        #[usage(long, value_enum, default = "auto")]
        directory_encoding: DirectoryOption,
        /// ID of the AES-256-GCM key used to read and write shards.
        #[usage(long)]
        encryption_key_id: Option<String>,
        /// File containing the raw 32-byte encryption key.
        #[usage(long)]
        encryption_key_path: Option<PathBuf>,
    },
    /// Persistently protect a layout from GC.
    Pin {
        pin_id: String,
        layout_key: String,
        #[usage(long, value_enum, default = "manual")]
        reason: PinKind,
        /// Optional Unix expiry time in seconds.
        #[usage(long)]
        expires_at: Option<i64>,
    },
    /// Remove a persistent layout pin.
    Unpin { pin_id: String },
    /// Inventory objects and print the GC deletion plan without deleting anything.
    GcPlan {
        #[usage(flatten)]
        options: GcOptions,
    },
    /// Inventory and delete objects under the shared catalog barrier.
    GcApply {
        #[usage(flatten)]
        options: GcOptions,
        #[usage(long)]
        yes: bool,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum ManifestKind {
    Snapshot,
    Layout,
}

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
enum Codec {
    #[default]
    None,
    Zstd,
}

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
enum DirectoryOption {
    #[default]
    Fixed,
    Compact,
    Auto,
}

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
enum PinKind {
    RunningJob,
    #[default]
    Manual,
    Retention,
}

#[derive(Clone, Debug, Args)]
struct GcOptions {
    #[usage(long, default = "snapshots")]
    snapshot_prefix: String,
    #[usage(long, default = "layouts")]
    layout_prefix: String,
    #[usage(long, default = "shards")]
    shard_prefix: String,
    #[usage(long, default = "604800")]
    grace_period_seconds: u64,
}

/// Run the command-line interface with an explicit argument vector.
///
/// The first value is the program name. Diagnostics are printed using usage-rs's
/// normal stdout/stderr behavior and the process-compatible exit code is
/// returned to the caller.
pub fn main_from<I, T>(args: I) -> i32
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    let args: Vec<OsString> = args.into_iter().map(Into::into).collect();
    let argv: Vec<_> = args.iter().skip(1).map(OsString::as_os_str).collect();
    let cli = match usage_rs::embedded::outcome(Cli::spec(), Cli::command(), &argv, Cli::parse_from)
    {
        usage_rs::embedded::Outcome::Parsed(cli) => cli,
        usage_rs::embedded::Outcome::Exit(exit) => {
            if exit.stderr {
                eprint!("{}", exit.text);
            } else {
                print!("{}", exit.text);
            }
            return exit.code;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            eprintln!("error: cannot start async runtime: {error}");
            return 1;
        }
    };
    match runtime.block_on(run(cli)) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("error: {error}");
            1
        }
    }
}

async fn run(cli: Cli) -> Result<()> {
    if let Command::SchemaPack {
        directory,
        entrypoint,
        output,
    } = &cli.command
    {
        return schema_bundle::pack(directory, entrypoint, output);
    }
    let storage = open_storage(&cli)?;
    let store = storage.selected_store.clone();
    let catalog = Catalog::new(
        storage.catalog_store.clone(),
        storage.catalog_prefix.clone(),
    )
    .map_err(|source| Error::Catalog { source })?;
    match cli.command {
        Command::SchemaPack { .. } => unreachable!("handled before opening storage"),
        Command::SchemaExport {
            snapshot_key,
            output,
        } => {
            let snapshot = load_snapshot(&store, &snapshot_key)
                .await
                .map_err(|source| Error::Dataset { source })?;
            schema_bundle::export(
                snapshot.record_schema.as_ref().expect("validated snapshot"),
                &output,
            )
        }
        Command::Inspect { kind, key } => inspect(&store, kind, &key).await,
        Command::Verify { layout_key } => verify(&storage.registry, &store, &layout_key).await,
        Command::AnalyzeCompression {
            layout_key,
            sample_records,
            sample_bytes,
            target_block_bytes,
            zstd_level,
            minimum_savings_percent,
        } => {
            analyze_compression(
                &storage.registry,
                &store,
                &layout_key,
                CompressionAnalysisOptions {
                    sample_records,
                    sample_bytes,
                    target_block_bytes,
                    zstd_level,
                    minimum_savings_percent,
                },
            )
            .await
        }
        Command::Import {
            dataset_id,
            codec_name,
            codec_version,
            schema_id,
            embedded_schema_file,
            description,
            snapshot_prefix,
            layout_prefix,
            target_shard_bytes,
            max_shard_bytes,
            target_block_bytes,
            block_codec,
            shards,
        } => {
            let schema_id = hex::decode(schema_id).map_err(|source| Error::Hex { source })?;
            let embedded_schema = read_optional(embedded_schema_file.as_deref()).await?;
            let imported = import_shardpack_coordinated_with_registry(
                &store,
                &storage.registry,
                &catalog,
                &ImportOptions {
                    dataset_id,
                    description,
                    record_schema: proto::RecordSchemaDescriptor {
                        codec_name,
                        codec_version,
                        schema_id,
                        embedded_schema,
                    },
                    shard_locations: shards
                        .into_iter()
                        .map(|value| shard_location_arg(&value, &storage.selected_store_id))
                        .collect(),
                    snapshot_prefix,
                    layout_prefix,
                    layout_recipe: proto::LayoutRecipe {
                        target_shard_bytes,
                        target_block_bytes,
                        block_codec: codec_name_for(block_codec).into(),
                        shuffle_seed: None,
                        max_shard_bytes,
                        container_format_version: Some(2),
                        directory_encoding: Some("auto".into()),
                    },
                    builder_version: env!("CARGO_PKG_VERSION").into(),
                },
            )
            .await
            .map_err(|source| Error::Dataset { source })?;
            println!("snapshot={}", hex::encode(&imported.snapshot.snapshot_id));
            println!("snapshot_object={}", imported.snapshot_object_key);
            println!("layout={}", hex::encode(&imported.layout.layout_id));
            println!("layout_object={}", imported.layout_object_key);
            Ok(())
        }
        Command::Rebalance {
            layout_key,
            staging_directory,
            object_prefix,
            layout_prefix,
            cloudflare_b2,
            target_shard_bytes,
            max_shard_bytes,
            target_block_bytes,
            block_codec,
            zstd_level,
            directory_encoding,
            encryption_key_id,
            encryption_key_path,
        } => {
            let profile = if cloudflare_b2 {
                if target_shard_bytes.is_some() || max_shard_bytes.is_some() {
                    return Err(Error::InvalidRebalanceOption {
                        reason: "--cloudflare-b2 cannot be combined with explicit shard size limits",
                    });
                }
                MaterializeOptions::cloudflare_b2()
            } else {
                MaterializeOptions::default()
            };
            let encryption =
                rebalance_encryption(encryption_key_id, encryption_key_path.as_deref()).await?;
            let source = load_layout(&store, &layout_key)
                .await
                .map_err(|source| Error::Dataset { source })?;
            let options = MaterializeOptions {
                store_id: storage.selected_store_id.clone(),
                target_shard_bytes: target_shard_bytes.unwrap_or(profile.target_shard_bytes),
                max_shard_bytes: max_shard_bytes.or(profile.max_shard_bytes),
                target_block_bytes,
                block_codec: block_codec.into(),
                zstd_level,
                directory_encoding: match directory_encoding {
                    DirectoryOption::Fixed => shardpack_format::DirectoryEncoding::Fixed,
                    DirectoryOption::Compact => shardpack_format::DirectoryEncoding::Compact,
                    DirectoryOption::Auto => shardpack_format::DirectoryEncoding::Auto,
                },
                object_prefix,
                layout_prefix,
                encryption,
                ..profile
            };
            let result = rebalance_layout_transaction_with_registry(
                &storage.registry,
                &store,
                &catalog,
                &source,
                &staging_directory,
                &options,
            )
            .await
            .map_err(|source| Error::Dataset { source })?;
            println!(
                "layout={}\nlayout_object={}",
                hex::encode(&result.materialization.layout.layout_id),
                result.materialization.layout_object_key
            );
            Ok(())
        }
        Command::Pin {
            pin_id,
            layout_key,
            reason,
            expires_at,
        } => {
            let layout = load_layout(&store, &layout_key)
                .await
                .map_err(|source| Error::Dataset { source })?;
            catalog
                .pin(proto::LayoutPin {
                    pin_id,
                    snapshot_id: layout.snapshot_id,
                    layout_id: layout.layout_id,
                    reason: reason.into(),
                    created_at: Some(now_timestamp()),
                    expires_at: expires_at.map(timestamp),
                })
                .await
                .map_err(|source| Error::Catalog { source })?;
            println!("pinned");
            Ok(())
        }
        Command::Unpin { pin_id } => {
            catalog
                .unpin(&pin_id)
                .await
                .map_err(|source| Error::Catalog { source })?;
            println!("unpinned");
            Ok(())
        }
        Command::GcPlan { options } => {
            let plan = gc_plan(&store, &catalog, &options).await?;
            print_gc_plan(&plan);
            Ok(())
        }
        Command::GcApply { options, yes } => {
            if !yes {
                return Err(Error::ConfirmationRequired);
            }
            let plan = shardpack_gc::sweep(
                &store,
                &catalog,
                &inventory_options(&options),
                &shardpack_catalog::new_owner_id(),
            )
            .await
            .map_err(|source| Error::Gc { source })?;
            print_gc_plan(&plan);
            Ok(())
        }
    }
}

struct StorageContext {
    selected_store_id: String,
    selected_store: Store,
    catalog_store: Store,
    catalog_prefix: String,
    registry: StoreRegistry,
}

fn open_storage(cli: &Cli) -> Result<StorageContext> {
    let config_path = cli.config.clone().or_else(|| {
        (cli.root.is_none() && cli.s3_bucket.is_none())
            .then(shardpack_config::ShardPackConfig::discover_path)
            .flatten()
    });
    if let Some(config_path) = config_path {
        let config = shardpack_config::ShardPackConfig::load(&config_path)
            .map_err(|source| Error::Config { source })?;
        let selected_store_id = config
            .selected_store_id(cli.store.as_deref())
            .map_err(|source| Error::Config { source })?
            .to_owned();
        let catalog_store_id = config
            .catalog_store_id()
            .map_err(|source| Error::Config { source })?
            .to_owned();
        let registry = config
            .build_registry()
            .map_err(|source| Error::Config { source })?;
        let selected_store = registry
            .get(&selected_store_id)
            .map_err(|source| Error::Storage { source })?
            .clone();
        let catalog_store = registry
            .get(&catalog_store_id)
            .map_err(|source| Error::Storage { source })?
            .clone();
        return Ok(StorageContext {
            selected_store_id,
            selected_store,
            catalog_store,
            catalog_prefix: cli.catalog_prefix.clone().unwrap_or(config.catalog.prefix),
            registry,
        });
    }

    let selected_store = match &cli.s3_bucket {
        Some(bucket) => Store::s3(&S3Options {
            bucket: bucket.clone(),
            root: cli.s3_root.clone(),
            endpoint: cli.s3_endpoint.clone(),
            region: cli.s3_region.clone(),
            profile: None,
            access_key_id: cli.s3_access_key_id.clone(),
            secret_access_key: cli.s3_secret_access_key.clone(),
            session_token: cli.s3_session_token.clone(),
            write_chunk_bytes: cli.s3_write_chunk_bytes,
            write_concurrency: cli.s3_write_concurrency,
        }),
        None => Store::filesystem(cli.root.as_deref().unwrap_or_else(|| Path::new("."))),
    }
    .map_err(|source| Error::Storage { source })?;
    let selected_store_id = cli.store.clone().unwrap_or_else(|| "default".into());
    let mut registry = StoreRegistry::new();
    registry
        .insert(&selected_store_id, selected_store.clone())
        .map_err(|source| Error::Storage { source })?;
    Ok(StorageContext {
        selected_store_id,
        selected_store: selected_store.clone(),
        catalog_store: selected_store,
        catalog_prefix: cli
            .catalog_prefix
            .clone()
            .unwrap_or_else(|| "catalog".into()),
        registry,
    })
}

fn shard_location_arg(value: &str, default_store_id: &str) -> proto::ObjectLocation {
    let (store_id, object_key) = value.split_once("::").unwrap_or((default_store_id, value));
    proto::ObjectLocation {
        store_id: store_id.to_owned(),
        object_key: object_key.to_owned(),
    }
}

async fn inspect(store: &Store, kind: ManifestKind, key: &str) -> Result<()> {
    match kind {
        ManifestKind::Snapshot => {
            let value = load_snapshot(store, key)
                .await
                .map_err(|source| Error::Dataset { source })?;
            let id = SnapshotId::from_slice(&value.snapshot_id)
                .map_err(|source| Error::Manifest { source })?;
            println!(
                "kind=snapshot\nid={id}\ndataset={}\nrecords={}\nportability={:?}\ndurability={:?}\nsplits={}\nskipped_records={}",
                value.dataset_id,
                value.logical_record_count,
                proto::Portability::try_from(value.portability).ok(),
                proto::Durability::try_from(value.durability).ok(),
                value.splits.len(),
                value
                    .materialization_stats
                    .as_ref()
                    .map_or(0, |stats| stats.skipped_records)
            );
        }
        ManifestKind::Layout => {
            let value = load_layout(store, key)
                .await
                .map_err(|source| Error::Dataset { source })?;
            let id = LayoutId::from_slice(&value.layout_id)
                .map_err(|source| Error::Manifest { source })?;
            println!(
                "kind=layout\nid={id}\nsnapshot={}\nstate={:?}\nrecords={}\nskipped_records={}\nbytes={}\nshards={}\nsplit={}",
                hex::encode(&value.snapshot_id),
                proto::LayoutState::try_from(value.state).ok(),
                value.total_records,
                value
                    .materialization_stats
                    .as_ref()
                    .map_or(0, |stats| stats.skipped_records),
                value.total_bytes,
                value.shards.len(),
                value.split_name.as_deref().unwrap_or("-")
            );
        }
    }
    Ok(())
}

async fn verify(registry: &StoreRegistry, store: &Store, layout_key: &str) -> Result<()> {
    let layout = load_layout(store, layout_key)
        .await
        .map_err(|source| Error::Dataset { source })?;
    let expected = layout.total_records;
    let shard_count = layout.shards.len();
    let total_bytes = layout.total_bytes;
    let mut reader = DatasetReader::new_with_registry_and_incomplete_policy(
        registry.clone(),
        layout,
        IncompleteLayoutPolicy::Allow,
    )
    .map_err(|source| Error::Runtime { source })?;
    let mut records = 0_u64;
    while reader
        .next_record()
        .await
        .map_err(|source| Error::Runtime { source })?
        .is_some()
    {
        records += 1;
    }
    println!("verified records={records} shards={shard_count} bytes={total_bytes}");
    debug_assert_eq!(records, expected);
    Ok(())
}

#[derive(Clone, Copy, Debug)]
struct CompressionAnalysisOptions {
    sample_records: u64,
    sample_bytes: u64,
    target_block_bytes: Option<usize>,
    zstd_level: i32,
    minimum_savings_percent: f64,
}

#[derive(Debug, Default)]
struct CompressionAnalysis {
    records: u64,
    payload_bytes: u64,
    none_stored_bytes: u64,
    zstd_stored_bytes: u64,
    blocks: u64,
}

impl CompressionAnalysis {
    fn ratio(&self) -> f64 {
        self.zstd_stored_bytes as f64 / self.none_stored_bytes as f64
    }

    fn savings_percent(&self) -> f64 {
        (1.0 - self.ratio()) * 100.0
    }
}

async fn analyze_compression(
    registry: &StoreRegistry,
    store: &Store,
    layout_key: &str,
    options: CompressionAnalysisOptions,
) -> Result<()> {
    if options.sample_records == 0 {
        return Err(Error::InvalidAnalysisOption {
            reason: "sample-records must be greater than zero",
        });
    }
    if options.sample_bytes == 0 {
        return Err(Error::InvalidAnalysisOption {
            reason: "sample-bytes must be greater than zero",
        });
    }
    if !(0.0..=100.0).contains(&options.minimum_savings_percent) {
        return Err(Error::InvalidAnalysisOption {
            reason: "minimum-savings-percent must be between 0 and 100",
        });
    }

    let layout = load_layout(store, layout_key)
        .await
        .map_err(|source| Error::Dataset { source })?;
    let recipe_block_bytes = layout
        .recipe
        .as_ref()
        .and_then(|recipe| usize::try_from(recipe.target_block_bytes).ok());
    let target_block_bytes = options
        .target_block_bytes
        .or(recipe_block_bytes)
        .unwrap_or(16 * 1024 * 1024);
    if target_block_bytes == 0 {
        return Err(Error::InvalidAnalysisOption {
            reason: "target-block-bytes must be greater than zero",
        });
    }

    let mut reader = DatasetReader::new_with_registry_and_incomplete_policy(
        registry.clone(),
        layout,
        IncompleteLayoutPolicy::Allow,
    )
    .map_err(|source| Error::Runtime { source })?;
    let mut compressor = zrip::CompressContext::new(options.zstd_level)
        .map_err(|source| Error::Compression { source })?;
    compressor.set_content_checksum(false);
    let mut analysis = CompressionAnalysis::default();
    let mut block_payload = Vec::with_capacity(target_block_bytes);
    let mut block_records = 0_usize;

    while analysis.records < options.sample_records && analysis.payload_bytes < options.sample_bytes
    {
        let Some(record) = reader
            .next_record()
            .await
            .map_err(|source| Error::Runtime { source })?
        else {
            break;
        };
        let next_size = block_payload
            .len()
            .checked_add(record.payload.len())
            .and_then(|bytes| {
                block_records
                    .checked_add(1)?
                    .checked_mul(RECORD_ENTRY_SIZE)?
                    .checked_add(bytes)
            })
            .ok_or(Error::InvalidAnalysisOption {
                reason: "sample block size overflow",
            })?;
        if block_records != 0 && next_size > target_block_bytes {
            analyze_block(
                &mut analysis,
                &mut compressor,
                &block_payload,
                block_records,
            )?;
            block_payload.clear();
            block_records = 0;
        }
        block_payload.extend_from_slice(&record.payload);
        block_records += 1;
        analysis.records += 1;
        analysis.payload_bytes = analysis
            .payload_bytes
            .saturating_add(record.payload.len() as u64);

        let buffered_size = block_payload
            .len()
            .saturating_add(block_records.saturating_mul(RECORD_ENTRY_SIZE));
        if buffered_size >= target_block_bytes {
            analyze_block(
                &mut analysis,
                &mut compressor,
                &block_payload,
                block_records,
            )?;
            block_payload.clear();
            block_records = 0;
        }
    }
    if block_records != 0 {
        analyze_block(
            &mut analysis,
            &mut compressor,
            &block_payload,
            block_records,
        )?;
    }
    if analysis.records == 0 {
        return Err(Error::InvalidAnalysisOption {
            reason: "layout contains no records",
        });
    }

    let savings = analysis.savings_percent();
    let recommendation = if savings >= options.minimum_savings_percent {
        "zstd"
    } else {
        "none"
    };
    println!("sample_records={}", analysis.records);
    println!("sample_payload_bytes={}", analysis.payload_bytes);
    println!("sample_blocks={}", analysis.blocks);
    println!("target_block_bytes={target_block_bytes}");
    println!("none_estimated_bytes={}", analysis.none_stored_bytes);
    println!("zstd_estimated_bytes={}", analysis.zstd_stored_bytes);
    println!("zstd_ratio={:.6}", analysis.ratio());
    println!("savings_percent={savings:.3}");
    println!(
        "recommendation={recommendation} threshold_percent={:.3}",
        options.minimum_savings_percent
    );
    Ok(())
}

fn analyze_block(
    analysis: &mut CompressionAnalysis,
    compressor: &mut zrip::CompressContext,
    payload: &[u8],
    records: usize,
) -> Result<()> {
    let directory_bytes =
        records
            .checked_mul(RECORD_ENTRY_SIZE)
            .ok_or(Error::InvalidAnalysisOption {
                reason: "sample directory size overflow",
            })?;
    let compressed_bytes = compressor
        .compress(payload)
        .map_err(|source| Error::Compression { source })?
        .len();
    let fixed_bytes =
        BLOCK_HEADER_SIZE
            .checked_add(directory_bytes)
            .ok_or(Error::InvalidAnalysisOption {
                reason: "sample block framing size overflow",
            })?;
    analysis.none_stored_bytes = analysis.none_stored_bytes.saturating_add(
        u64::try_from(fixed_bytes.saturating_add(payload.len())).unwrap_or(u64::MAX),
    );
    analysis.zstd_stored_bytes = analysis.zstd_stored_bytes.saturating_add(
        u64::try_from(fixed_bytes.saturating_add(compressed_bytes)).unwrap_or(u64::MAX),
    );
    analysis.blocks += 1;
    if analysis.blocks == 1 {
        analysis.none_stored_bytes = analysis
            .none_stored_bytes
            .saturating_add(SHARD_HEADER_SIZE as u64);
        analysis.zstd_stored_bytes = analysis
            .zstd_stored_bytes
            .saturating_add(SHARD_HEADER_SIZE as u64);
    }
    Ok(())
}

async fn gc_plan(
    store: &Store,
    catalog: &Catalog,
    options: &GcOptions,
) -> Result<shardpack_gc::GcPlan> {
    let input = shardpack_gc::inventory(store, catalog, &inventory_options(options))
        .await
        .map_err(|source| Error::Gc { source })?;
    shardpack_gc::plan(&input).map_err(|source| Error::Gc { source })
}

fn inventory_options(options: &GcOptions) -> shardpack_gc::InventoryOptions {
    shardpack_gc::InventoryOptions {
        snapshot_prefix: options.snapshot_prefix.clone(),
        layout_prefix: options.layout_prefix.clone(),
        shard_prefix: options.shard_prefix.clone(),
        now_unix_seconds: now_seconds(),
        grace_period_seconds: options.grace_period_seconds,
    }
}

fn print_gc_plan(plan: &shardpack_gc::GcPlan) {
    println!(
        "retained_layouts={} delete_layouts={} delete_shards={}",
        plan.retained_layouts.len(),
        plan.delete_layout_manifests.len(),
        plan.delete_shards.len()
    );
    for key in &plan.delete_layout_manifests {
        println!("delete layout {key}");
    }
    for key in &plan.delete_shards {
        println!("delete shard {key}");
    }
}

async fn rebalance_encryption(
    key_id: Option<String>,
    path: Option<&Path>,
) -> Result<Option<MaterializeEncryption>> {
    use tokio::io::AsyncReadExt;

    let (key_id, path) = match (key_id, path) {
        (None, None) => return Ok(None),
        (Some(key_id), Some(path)) => (key_id, path),
        _ => {
            return Err(Error::InvalidRebalanceOption {
                reason: "--encryption-key-id and --encryption-key-path must be used together",
            });
        }
    };
    let mut bytes = zeroize::Zeroizing::new(Vec::with_capacity(33));
    async {
        tokio::fs::File::open(path)
            .await?
            .take(33)
            .read_to_end(&mut bytes)
            .await
    }
    .await
    .map_err(|source| Error::ReadFile {
        path: path.to_owned(),
        source,
    })?;
    let key: [u8; 32] = bytes
        .as_slice()
        .try_into()
        .map_err(|_| Error::InvalidRebalanceOption {
            reason: "encryption key file must contain exactly 32 bytes",
        })?;
    Ok(Some(MaterializeEncryption {
        key_id,
        key: shardpack_format::EncryptionKey::new(key),
    }))
}

async fn read_optional(path: Option<&Path>) -> Result<Option<Vec<u8>>> {
    match path {
        Some(path) => tokio::fs::read(path)
            .await
            .map(Some)
            .map_err(|source| Error::ReadFile {
                path: path.to_owned(),
                source,
            }),
        None => Ok(None),
    }
}

fn codec_name_for(codec: Codec) -> &'static str {
    match codec {
        Codec::None => "none",
        Codec::Zstd => "zstd",
    }
}

impl From<Codec> for BlockCodec {
    fn from(value: Codec) -> Self {
        match value {
            Codec::None => Self::None,
            Codec::Zstd => Self::Zstd,
        }
    }
}

impl From<PinKind> for i32 {
    fn from(value: PinKind) -> Self {
        match value {
            PinKind::RunningJob => proto::PinReason::RunningJob as i32,
            PinKind::Manual => proto::PinReason::Manual as i32,
            PinKind::Retention => proto::PinReason::Retention as i32,
        }
    }
}

fn now_seconds() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
        .try_into()
        .unwrap_or(i64::MAX)
}

fn now_timestamp() -> prost_types::Timestamp {
    timestamp(now_seconds())
}

const fn timestamp(seconds: i64) -> prost_types::Timestamp {
    prost_types::Timestamp { seconds, nanos: 0 }
}

#[cfg(test)]
mod tests {
    use shardpack_format::{ShardWriter, WriterOptions};
    use std::{ffi::OsStr, path::PathBuf};

    use super::{Cli, Codec, Command, CompressionAnalysis, analyze_block, run};

    #[test]
    fn parses_safe_gc_and_operational_commands() {
        let argv = [
            "shardpack",
            "--root",
            "/tmp/data",
            "verify",
            "layouts/x.layout.pb",
        ]
        .map(OsStr::new);
        let cli = Cli::parse_from(&argv[1..]).unwrap();
        assert!(matches!(cli.command, Command::Verify { .. }));

        let argv = ["shardpack", "gc-apply", "--yes"].map(OsStr::new);
        let cli = Cli::parse_from(&argv[1..]).unwrap();
        assert!(matches!(cli.command, Command::GcApply { yes: true, .. }));

        let argv = [
            "shardpack",
            "analyze-compression",
            "layouts/example.layout.pb",
            "--sample-records",
            "500",
        ]
        .map(OsStr::new);
        let cli = Cli::parse_from(&argv[1..]).unwrap();
        assert!(matches!(
            cli.command,
            Command::AnalyzeCompression {
                sample_records: 500,
                ..
            }
        ));
    }

    #[test]
    fn parses_cloudflare_profile_and_encryption_key_options() {
        let argv = [
            "rebalance",
            "layouts/source.layout.pb",
            "--staging-directory",
            "/tmp/staging",
            "--cloudflare-b2",
            "--encryption-key-id",
            "test-key",
            "--encryption-key-path",
            "/tmp/key.bin",
        ]
        .map(OsStr::new);
        let cli = Cli::parse_from(&argv).unwrap();
        assert!(matches!(
            cli.command,
            Command::Rebalance {
                cloudflare_b2: true,
                target_shard_bytes: None,
                max_shard_bytes: None,
                encryption_key_id: Some(_),
                encryption_key_path: Some(_),
                ..
            }
        ));
    }

    #[test]
    fn compression_analysis_includes_framing_and_detects_compressible_payloads() {
        let mut analysis = CompressionAnalysis::default();
        let mut compressor = zrip::CompressContext::new(1).unwrap();
        compressor.set_content_checksum(false);
        analyze_block(&mut analysis, &mut compressor, &vec![b'x'; 1024 * 1024], 16).unwrap();
        assert_eq!(analysis.blocks, 1);
        assert!(analysis.none_stored_bytes > 1024 * 1024);
        assert!(analysis.savings_percent() > 90.0);
    }

    #[tokio::test]
    async fn embedded_bundle_survives_import_and_snapshot_export() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("store");
        let schemas = temp.path().join("schemas");
        std::fs::create_dir_all(root.join("incoming")).unwrap();
        std::fs::create_dir_all(schemas.join("media")).unwrap();
        std::fs::write(schemas.join("root.fbs"), b"include \"media/image.fbs\";").unwrap();
        std::fs::write(schemas.join("media/image.fbs"), b"namespace Media;").unwrap();
        let bundle = temp.path().join("schema.bundle");
        run(local_cli(
            &root,
            Command::SchemaPack {
                directory: schemas,
                entrypoint: "root.fbs".into(),
                output: bundle.clone(),
            },
        ))
        .await
        .unwrap();
        let schema_id = hex::encode(shardpack_codec::schema_id_for(
            &std::fs::read(&bundle).unwrap(),
        ));
        let mut writer = ShardWriter::new(Vec::new(), WriterOptions::default()).unwrap();
        writer.add_record([1; 16], 0, b"record").unwrap();
        std::fs::write(root.join("incoming/data.spk"), writer.finish().unwrap().0).unwrap();
        run(local_cli(
            &root,
            Command::Import {
                dataset_id: "bundle-test".into(),
                codec_name: "flatbuffers".into(),
                codec_version: 1,
                schema_id,
                embedded_schema_file: Some(bundle),
                description: None,
                snapshot_prefix: "snapshots".into(),
                layout_prefix: "layouts".into(),
                target_shard_bytes: 1024,
                max_shard_bytes: None,
                target_block_bytes: 1024,
                block_codec: Codec::None,
                shards: vec!["incoming/data.spk".into()],
            },
        ))
        .await
        .unwrap();
        let store = shardpack_storage::Store::filesystem(&root).unwrap();
        let snapshots = store.list_keys("snapshots/").await.unwrap();
        assert_eq!(snapshots.len(), 1);
        let out = temp.path().join("exported");
        run(local_cli(
            &root,
            Command::SchemaExport {
                snapshot_key: snapshots[0].clone(),
                output: out.clone(),
            },
        ))
        .await
        .unwrap();
        assert_eq!(
            std::fs::read(out.join("media/image.fbs")).unwrap(),
            b"namespace Media;"
        );
    }

    #[tokio::test]
    async fn imports_verifies_and_pins_on_the_filesystem_backend() {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("incoming")).unwrap();
        let mut writer = ShardWriter::new(Vec::new(), WriterOptions::default()).unwrap();
        writer.add_record([1; 16], 0, b"first").unwrap();
        writer.add_record([2; 16], 0, b"second").unwrap();
        let (bytes, _) = writer.finish().unwrap();
        std::fs::write(root.path().join("incoming/data.spk"), bytes).unwrap();

        run(local_cli(
            root.path(),
            Command::Import {
                dataset_id: "test-dataset".into(),
                codec_name: "opaque-test".into(),
                codec_version: 1,
                schema_id: "00".repeat(32),
                embedded_schema_file: None,
                description: None,
                snapshot_prefix: "snapshots".into(),
                layout_prefix: "layouts".into(),
                target_shard_bytes: 1024,
                max_shard_bytes: None,
                target_block_bytes: 1024,
                block_codec: Codec::None,
                shards: vec!["incoming/data.spk".into()],
            },
        ))
        .await
        .unwrap();

        let store = shardpack_storage::Store::filesystem(root.path()).unwrap();
        let layouts = store.list_keys("layouts/").await.unwrap();
        assert_eq!(layouts.len(), 1);
        run(local_cli(
            root.path(),
            Command::Verify {
                layout_key: layouts[0].clone(),
            },
        ))
        .await
        .unwrap();
        run(local_cli(
            root.path(),
            Command::Pin {
                pin_id: "integration-test".into(),
                layout_key: layouts[0].clone(),
                reason: super::PinKind::Manual,
                expires_at: None,
            },
        ))
        .await
        .unwrap();
        let catalog = shardpack_catalog::Catalog::new(store, "catalog").unwrap();
        assert_eq!(catalog.pins().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn config_selects_data_and_catalog_stores_independently() {
        let directory = tempfile::tempdir().unwrap();
        let data_root = directory.path().join("data");
        let catalog_root = directory.path().join("control");
        std::fs::create_dir_all(data_root.join("incoming")).unwrap();
        std::fs::create_dir_all(&catalog_root).unwrap();
        let mut writer = ShardWriter::new(Vec::new(), WriterOptions::default()).unwrap();
        writer.add_record([3; 16], 0, b"configured").unwrap();
        let (bytes, _) = writer.finish().unwrap();
        std::fs::write(data_root.join("incoming/configured.spk"), bytes).unwrap();
        let config_path = directory.path().join("config.toml");
        std::fs::write(
            &config_path,
            format!(
                r#"
default_store = "data"
[catalog]
store = "control"
prefix = "catalog"
[stores.data]
type = "filesystem"
root = "{}"
[stores.control]
type = "filesystem"
root = "{}"
"#,
                data_root.display(),
                catalog_root.display()
            ),
        )
        .unwrap();

        run(config_cli(
            config_path.clone(),
            Command::Import {
                dataset_id: "configured-dataset".into(),
                codec_name: "opaque-test".into(),
                codec_version: 1,
                schema_id: "00".repeat(32),
                embedded_schema_file: None,
                description: None,
                snapshot_prefix: "snapshots".into(),
                layout_prefix: "layouts".into(),
                target_shard_bytes: 1024,
                max_shard_bytes: None,
                target_block_bytes: 1024,
                block_codec: Codec::None,
                shards: vec!["incoming/configured.spk".into()],
            },
        ))
        .await
        .unwrap();

        let data = shardpack_storage::Store::filesystem(&data_root).unwrap();
        let layouts = data.list_keys("layouts/").await.unwrap();
        assert_eq!(layouts.len(), 1);
        run(config_cli(
            config_path,
            Command::Verify {
                layout_key: layouts[0].clone(),
            },
        ))
        .await
        .unwrap();
        let catalog_store = shardpack_storage::Store::filesystem(&catalog_root).unwrap();
        assert!(
            catalog_store
                .list_keys("catalog/")
                .await
                .unwrap()
                .is_empty()
        );
    }

    fn local_cli(root: &std::path::Path, command: Command) -> Cli {
        Cli {
            config: None,
            store: None,
            root: Some(root.to_owned()),
            s3_bucket: None,
            s3_root: None,
            s3_endpoint: None,
            s3_region: None,
            s3_access_key_id: None,
            s3_secret_access_key: None,
            s3_session_token: None,
            s3_write_chunk_bytes: 16 * 1024 * 1024,
            s3_write_concurrency: 8,
            catalog_prefix: Some("catalog".into()),
            command,
        }
    }

    fn config_cli(config: PathBuf, command: Command) -> Cli {
        Cli {
            config: Some(config),
            store: None,
            root: None,
            s3_bucket: None,
            s3_root: None,
            s3_endpoint: None,
            s3_region: None,
            s3_access_key_id: None,
            s3_secret_access_key: None,
            s3_session_token: None,
            s3_write_chunk_bytes: 16 * 1024 * 1024,
            s3_write_concurrency: 8,
            catalog_prefix: None,
            command,
        }
    }
}
