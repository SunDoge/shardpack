use std::{
    fs::{self, File},
    hint::black_box,
    io::{BufReader, BufWriter, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

use shardpack_format::{
    BLOCK_HEADER_SIZE, BlockCodec, BlockHeader, ContentFingerprint, DirectoryEncoding,
    SHARD_HEADER_SIZE, ShardReader, ShardWriter, WriterOptions,
};

const TARGET_BLOCK_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
enum Mode {
    V1Fixed,
    V2Fixed,
    V2Compact,
    V2Auto,
}

impl Mode {
    const ALL: [Self; 4] = [Self::V1Fixed, Self::V2Fixed, Self::V2Compact, Self::V2Auto];

    fn name(self) -> &'static str {
        match self {
            Self::V1Fixed => "v1-fixed",
            Self::V2Fixed => "v2-fixed",
            Self::V2Compact => "v2-compact",
            Self::V2Auto => "v2-auto",
        }
    }

    fn writer(self, output: BufWriter<File>) -> ShardWriter<BufWriter<File>> {
        let options = WriterOptions {
            target_block_bytes: TARGET_BLOCK_BYTES,
            codec: BlockCodec::Zstd,
            zstd_level: 1,
        };
        match self {
            Self::V1Fixed => ShardWriter::new(output, options),
            Self::V2Fixed => ShardWriter::new_v2(output, options, DirectoryEncoding::Fixed),
            Self::V2Compact => ShardWriter::new_v2(output, options, DirectoryEncoding::Compact),
            Self::V2Auto => ShardWriter::new_v2(output, options, DirectoryEncoding::Auto),
        }
        .unwrap()
    }
}

struct ResultRow {
    mode: Mode,
    records: u64,
    raw_payload_bytes: u64,
    stored_bytes: u64,
    directory_bytes: u64,
    blocks: u64,
    write_elapsed: Duration,
    read_elapsed: Duration,
    first_record: Duration,
    fingerprint: ContentFingerprint,
}

fn main() {
    let args = std::env::args_os()
        .skip(1)
        .filter(|argument| argument != "--bench")
        .collect::<Vec<_>>();
    assert!(
        matches!(args.as_slice(), [_, _]),
        "usage: cargo bench -p shardpack-format --bench v2_repack -- INPUT_DIR SCRATCH_DIR"
    );
    let input = Path::new(&args[0]);
    let scratch = Path::new(&args[1]);
    let sources = source_shards(input);
    assert!(!sources.is_empty(), "no *.spk files found in {input:?}");
    fs::create_dir_all(scratch).unwrap();

    println!(
        "repacking {} shards with zstd level 1 and {} MiB target blocks",
        sources.len(),
        TARGET_BLOCK_BYTES / 1024 / 1024
    );
    let mut rows = Vec::new();
    for mode in Mode::ALL {
        rows.push(run(mode, &sources, scratch));
    }
    let expected = rows[0].fingerprint;
    assert!(
        rows.iter().all(|row| row.fingerprint == expected),
        "logical content fingerprints differ"
    );

    println!(
        "\nmode         stored MiB   dir MiB  dir B/rec  write Mrec/s  read Mrec/s  first record"
    );
    for row in &rows {
        println!(
            "{:<12} {:>10.2} {:>9.2} {:>10.3} {:>13.3} {:>12.3} {:>9.3} ms",
            row.mode.name(),
            mib(row.stored_bytes),
            mib(row.directory_bytes),
            row.directory_bytes as f64 / row.records as f64,
            million_per_second(row.records, row.write_elapsed),
            million_per_second(row.records, row.read_elapsed),
            row.first_record.as_secs_f64() * 1000.0,
        );
    }
    let baseline = rows[0].stored_bytes as f64;
    println!("\nrelative to v1 fixed:");
    for row in &rows[1..] {
        println!(
            "  {:<10} {:+.2}% ({:+.2} MiB), {} blocks, {:.2} MiB raw payload",
            row.mode.name(),
            (row.stored_bytes as f64 / baseline - 1.0) * 100.0,
            (row.stored_bytes as f64 - baseline) / 1024_f64.powi(2),
            row.blocks,
            mib(row.raw_payload_bytes),
        );
    }
    println!(
        "fingerprint: records={}, a={}, b={}",
        expected.record_count,
        hex::encode(expected.accumulator_a),
        hex::encode(expected.accumulator_b)
    );
}

fn run(mode: Mode, sources: &[PathBuf], scratch: &Path) -> ResultRow {
    let output = tempfile::Builder::new()
        .prefix(&format!("shardpack-{}-", mode.name()))
        .tempdir_in(scratch)
        .unwrap();
    let started = Instant::now();
    let mut records = 0_u64;
    let mut raw_payload_bytes = 0_u64;
    let mut stored_bytes = 0_u64;
    let mut fingerprint = ContentFingerprint::default();
    let mut outputs = Vec::with_capacity(sources.len());

    for (index, source) in sources.iter().enumerate() {
        let destination = output.path().join(format!("train-{index:05}.spk"));
        let mut reader = ShardReader::new(BufReader::new(File::open(source).unwrap()))
            .unwrap()
            .without_content_fingerprint();
        let mut writer = mode.writer(BufWriter::new(File::create(&destination).unwrap()));
        while let Some(record) = reader.next_record().unwrap() {
            raw_payload_bytes += record.payload.len() as u64;
            writer
                .add_record(record.sample_id, record.flags, &record.payload)
                .unwrap();
        }
        let (_, summary) = writer.finish().unwrap();
        records += summary.record_count;
        stored_bytes += summary.byte_size;
        fingerprint.merge(&summary.content_fingerprint);
        outputs.push(destination);
    }
    let write_elapsed = started.elapsed();

    let first_started = Instant::now();
    let mut first_reader = ShardReader::new(BufReader::new(File::open(&outputs[0]).unwrap()))
        .unwrap()
        .without_content_fingerprint();
    black_box(first_reader.next_record().unwrap().unwrap());
    let first_record = first_started.elapsed();

    let started = Instant::now();
    let mut read_records = 0_u64;
    for path in &outputs {
        let mut reader = ShardReader::new(BufReader::new(File::open(path).unwrap()))
            .unwrap()
            .without_content_fingerprint();
        while let Some(record) = reader.next_record().unwrap() {
            black_box(record.payload);
            read_records += 1;
        }
    }
    let read_elapsed = started.elapsed();
    assert_eq!(read_records, records);

    let mut directory_bytes = 0_u64;
    let mut blocks = 0_u64;
    for path in &outputs {
        let (directory, count) = physical_directory_size(path);
        directory_bytes += directory;
        blocks += count;
    }
    println!(
        "finished {}: {:.2} MiB, {:.3} M records/s write, {:.3} M records/s read",
        mode.name(),
        mib(stored_bytes),
        million_per_second(records, write_elapsed),
        million_per_second(records, read_elapsed),
    );
    ResultRow {
        mode,
        records,
        raw_payload_bytes,
        stored_bytes,
        directory_bytes,
        blocks,
        write_elapsed,
        read_elapsed,
        first_record,
        fingerprint,
    }
}

fn source_shards(directory: &Path) -> Vec<PathBuf> {
    let mut paths = fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "spk"))
        .collect::<Vec<_>>();
    paths.sort();
    paths
}

fn physical_directory_size(path: &Path) -> (u64, u64) {
    let mut file = BufReader::new(File::open(path).unwrap());
    let mut shard_header = [0_u8; SHARD_HEADER_SIZE];
    file.read_exact(&mut shard_header).unwrap();
    let mut directory_bytes = 0_u64;
    let mut blocks = 0_u64;
    loop {
        let mut raw = [0_u8; BLOCK_HEADER_SIZE];
        match file.read_exact(&mut raw) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(error) => panic!("failed to scan {path:?}: {error}"),
        }
        let header = BlockHeader::decode(&raw).unwrap();
        directory_bytes += u64::from(header.directory_bytes);
        blocks += 1;
        file.seek(SeekFrom::Current(
            i64::try_from(header.stored_body_bytes).unwrap(),
        ))
        .unwrap();
    }
    (directory_bytes, blocks)
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / 1024_f64.powi(2)
}

fn million_per_second(records: u64, elapsed: Duration) -> f64 {
    records as f64 / elapsed.as_secs_f64() / 1_000_000.0
}
