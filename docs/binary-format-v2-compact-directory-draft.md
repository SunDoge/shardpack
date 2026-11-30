# ShardPack binary format v2: compact directory

## Status

Binary format v2 is the only supported shard container. ShardPack materializations
are rebuildable from the external Lance source of truth, so readers reject v1
rather than carrying a permanent legacy parser. All writers default to v2 with
`Auto`; fixed and compact remain explicit benchmarking and policy choices.

The format implementation, manifest compatibility, plain/encrypted golden
vectors, and cross-layer round trips are covered by tests. `Auto` remains
experimental until the benchmark matrix below is complete.

The v2 scope is deliberately narrow: add a structurally encoded compact record
directory. Directory compression is out of scope. Payload codecs remain
independent and continue to be `none` or `zstd`.

## Motivation

Version 1 uses blocks effectively for payload compression, but every record still
has an uncompressed fixed-width 28-byte directory entry:

```text
sample_id[16] || payload_size_u64 || flags_u32
```

That is negligible for media records and expensive for small records. A measured
Japanese Wikipedia text layout contained 9,978,052 sequences averaging 108.31 raw
UTF-8 bytes. Its v1 directories alone require 279,385,456 bytes (266.44 MiB).
Bundling 32 sequences per application record reduced that directory to 8.33 MiB
and reduced complete shard storage by 229.00 MiB, but it also changed shuffle,
checkpoint, filtering, and identity granularity from sequences to groups.

V2 should recover most of that space without changing the logical record model.
It must preserve every 128-bit SampleId, flag, payload byte, and the existing
content fingerprint.

## Non-goals

- Do not apply Zstd or another general-purpose compressor to the directory.
- Do not combine the directory and payload codec decisions.
- Do not remove stable SampleIds or derive them from physical block position.
- Do not change logical content fingerprints, split assignment, augmentation
  identity, checkpoint semantics, or record ordering.
- Do not make compact decoding mandatory for workloads that prefer fixed-width
  directory throughput.
- Do not add random record access within a block; v1 and v2 remain sequential
  block containers.

## Compatibility model

The shard format version is `2`. Readers accept exactly version 2 and never guess
a version from block contents. Existing v1 materializations must be discarded and
rebuilt from their Lance source.

V2 retains the 64-byte shard and block header sizes. Except where specified here,
header fields, CRC32C coverage, block indexing, jumbo semantics, encryption, exact
ShardId hashing, and truncation behavior are unchanged from v1.

Block flag bit 0 remains `jumbo`. V2 assigns block flag bit 1 to
`compact_directory`:

- bit 1 clear: the directory is the v1 fixed 28-byte representation and
  `directory_bytes == record_count * 28`;
- bit 1 set: the directory uses the compact representation below and
  `directory_bytes` is its exact encoded byte length.

Unknown flag bits remain errors. Keeping the fixed representation permits an
explicit low-CPU mode and a lossless fallback for data that does not compact well.

The block header's `codec` continues to describe only the payload. In particular,
all four useful combinations remain possible:

| Directory | Payload codec | Typical use |
|---|---|---|
| fixed | none | lowest directory CPU cost |
| compact | none | JPEG, PNG, encoded audio/video |
| fixed | zstd | v1-like structured payloads |
| compact | zstd | text and small structured records |

The physical plaintext body remains:

```text
encoded_directory[directory_bytes] || stored_payload
```

When encrypted, that complete body is encrypted and followed by the AEAD tag, as
in v1. CRC32C continues to cover the complete physical body. The payload starts at
`directory_bytes`; its stored length is therefore derivable from
`stored_body_bytes`, `directory_bytes`, and the optional AEAD tag.

## Compact directory encoding version 1

A compact directory starts with this four-byte header:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 1 | compact encoding version (`1`) |
| 1 | 1 | SampleId mode |
| 2 | 1 | payload-size mode |
| 3 | 1 | flags mode |

The three field streams immediately follow in this order:

```text
sample_id_stream || payload_size_stream || flags_stream
```

The block header supplies the record count. Every mode must decode exactly that
many values. Trailing directory bytes, truncated values, arithmetic overflow, and
non-minimal unsigned LEB128 encodings are errors.

### SampleId modes

| Value | Name | Encoding |
|---:|---|---|
| 0 | explicit-128 | `record_count` literal 16-byte SampleIds |
| 1 | consecutive-128 | one 16-byte base; record `i` is `base + i` |

SampleIds are interpreted as unsigned little-endian 128-bit integers only for the
checked `consecutive-128` reconstruction. Overflow is invalid. Reconstructed bytes
are the logical SampleIds; physical position never replaces identity.

The first implementation intentionally omits general delta and XOR modes. They can
be added under a new compact encoding version only after real datasets show that
their space benefit justifies another parser path.

### Payload-size modes

| Value | Name | Encoding |
|---:|---|---|
| 0 | constant-u64 | one little-endian `u64`, repeated for every record |
| 1 | uleb128 | one minimal unsigned LEB128 value per record |

The checked sum of all decoded sizes must equal `raw_payload_bytes` before records
are exposed. A constant zero size is valid.

### Flags modes

| Value | Name | Encoding |
|---:|---|---|
| 0 | all-zero | no flag bytes |
| 1 | constant-u32 | one little-endian `u32`, repeated for every record |
| 2 | uleb128 | one minimal unsigned LEB128 value per record, bounded to `u32` |

Record flags remain opaque. Compact encoding does not assign meaning to any flag.

## Writer policy

The API should expose `DirectoryEncoding::{Fixed, Compact, Auto}` independently
from `BlockCodec::{None, Zstd}`.

For each block, `Auto` constructs the smallest valid compact representation using
only the modes above, then uses it only when it is smaller than the 28-byte fixed
directory. Ties use fixed encoding. This rule is deterministic for a fixed ordered
record stream, but exact physical layout identity still belongs to a builder and
layout recipe rather than to the logical snapshot.

`Compact` requires compact output even when it is larger; this is useful for
fixtures and controlled benchmarking. It does not make arbitrary IDs implicit:
non-consecutive IDs use `explicit-128`.

The target block byte calculation continues to use the conservative fixed-width
directory bound while records are buffered. This preserves the v1 memory bound and
prevents compact-size estimation from admitting an unexpectedly large block.

## Reader safety

Reader limits must be checked before allocations and again while decoding:

- `record_count` is checked against `max_records_per_block` from the block header;
- `directory_bytes` must not exceed both the physical body and a configured
  `max_stored_directory_bytes`;
- the maximum decoded directory state is bounded by `record_count * 28`, even
  though no fixed directory buffer is required;
- the checked payload-size sum must equal `raw_payload_bytes`;
- every ULEB128 decoder rejects more than 10 bytes for `u64`, values outside its
  target integer width, non-minimal encodings, and unterminated values;
- no record, fingerprint update, or decoded block state is exposed until the
  complete directory, payload sizes, CRC32C, optional AEAD, and payload codec have
  validated.

Compact directory decoding is structural parsing, not decompression. It requires
no compressor context, decompressor workspace, dictionary, or expansion ratio
limit.

## Identity and manifests

`ShardId` remains BLAKE3 over exact shard bytes, so v1 and v2 physical layouts have
different ShardIds.

The logical content fingerprint remains exactly the v1 record formula, including
its existing domain strings. A v1-to-v2 rebalance that preserves SampleIds, flags,
and payload bytes therefore preserves the aggregate content fingerprint. Changing
the container version does not create a new logical snapshot.

`LayoutRecipe` must record the container format version and requested directory
encoding. Validation requires container version 2 and one of `fixed`, `compact`,
or `auto`; manifests with absent legacy fields are rejected.

## S3, caching, and encryption

Compact directories do not change object count, request count, shard assignment,
block-boundary retry, streaming cache fill, or range-resume boundaries. Smaller
objects reduce transfer and cache occupancy for small-record datasets. Large media
datasets should see little size change.

Encryption still seals the encoded directory and stored payload together. V2 must
use a version-specific key-derivation context string while retaining the same
salt/counter/AAD construction. Plain and encrypted v2 golden vectors live under
`crates/shardpack-format/tests/data`.

Cache keys remain exact ShardIds. A v1-to-v2 rebalance creates new immutable cache
objects and a new layout, never an in-place rewrite.

## Expected cost

Fixed-directory blocks retain the v1 fast path. Compact blocks add bounded mode
dispatch and integer decoding but no general-purpose decompression. For media,
payload decode and augmentation should dominate. For tiny records, fewer bytes may
offset the variable-length parsing cost, but this must be measured rather than
assumed.

The implementation is not release-ready until the following compare v1 fixed and
v2 auto on identical logical records:

1. approximately 100-byte text with consecutive and random SampleIds;
2. approximately 1-KiB structured records with mixed sizes and flags;
3. JPEG records representative of image training;
4. `none` and `zstd` payload codecs where applicable;
5. plain and AES-256-GCM blocks;
6. stored bytes, writer records/s, reader records/s, first-record latency, and peak
   resident memory;
7. local sequential reads and cold/warm S3-compatible object-store reads.

Acceptance requires exact v1/v2 content-fingerprint equality, no material JPEG
throughput regression in `Auto`, and a measured small-record storage benefit large
enough to justify the additional parser surface.

### Japanese Wikipedia text result

On 2026-11-14, `benches/v2_repack.rs` repacked the existing Japanese Wikipedia
dataset using identical logical records, 1-MiB target blocks, Zstd level 1, and
the original 20-shard boundaries. The machine used an Intel Core Ultra 9 285K.
Reads were local sequential reads against the Linux page cache, so the throughput
numbers are useful for comparing parser overhead, not storage-device cold-read
performance.

| Mode | Stored bytes | Directory bytes | Bytes/record | Write Mrec/s | Read Mrec/s |
|---|---:|---:|---:|---:|---:|
| v1 fixed | 701,534,063 | 279,385,456 | 28.000 | 1.541 | 8.908 |
| v2 fixed | 701,534,063 | 279,385,456 | 28.000 | 1.545 | 8.854 |
| v2 compact | 434,956,121 | 12,807,514 | 1.284 | 1.566 | 9.099 |
| v2 auto | 434,956,121 | 12,807,514 | 1.284 | 1.561 | 9.131 |

All four outputs contained 9,978,052 records in 1,308 blocks and produced the
same content fingerprint. Compact/auto reduced complete storage by 266,577,942
bytes (38.00%) without changing record granularity. The compact result is also
26,448,945 bytes smaller than the earlier 32-sequence grouped dataset while
retaining per-sequence shuffle, filtering, checkpoint, and identity semantics.

## Implementation status

Completed:

1. Compact directory encoder/decoder with canonical-varint and malformed-input tests.
2. V2-only sync and async readers, including block-boundary recovery and explicit
   v1 rejection.
3. V2 writers with `Fixed`, `Compact`, and deterministic `Auto` policies.
4. Plain and independently constructed encrypted golden vectors.
5. Optional manifest recipe fields with legacy golden-manifest compatibility.
6. Rust dataset/rebalance, Python, C ABI, and .NET writer options.

Remaining before declaring `Auto` production-ready:

1. Add continuous fuzz targets for compact directory parsing.
2. Run and publish the complete benchmark matrix above, including S3-compatible reads.
