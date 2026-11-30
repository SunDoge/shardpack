# Cloudflare and Backblaze B2 deployment

This deployment profile stores ShardPack-authenticated ciphertext in a public
Backblaze B2 bucket and uses Cloudflare as a credential-free CDN. B2, Cloudflare,
other mirrors, and clients are outside the trust boundary; only holders of the
layout key can decode records. CDN contents are never layout roots or durable
copies.

## Object-size constraint

Cloudflare Workers can stream responses larger than their 128 MiB isolate memory
limit, and Cloudflare does not impose a Worker response-body size limit. The
Workers Cache API limits an individual cacheable object to 512 MB. The standard
CDN cache has a separate Enterprise limit. Cloudflare
also evaluates a Range request against the complete object's size, so requesting
a small range from a 1 GiB shard does not make that shard cacheable.

References:

- [Workers platform limits](https://developers.cloudflare.com/workers/platform/limits/)
- [Cloudflare Range request behavior](https://developers.cloudflare.com/cache/reference/range-requests/)
- [Workers streaming APIs](https://developers.cloudflare.com/workers/runtime-apis/streams/)

Use this layout profile when complete-shard edge caching is desired:

```toml
# Layout recipe values; these are writer/materializer options, not storage config.
target_shard_bytes = 402653184 # 384 MiB soft target
max_shard_bytes = 503316480    # 480 MiB hard ceiling
target_block_bytes = 16777216  # 16 MiB
```

The 384 MiB soft target leaves space for the container directory, block framing,
and encryption overhead. The writer splits on the estimated size and checks the
actual object size after sealing. A non-jumbo shard above 480 MiB is rejected
before upload. A single oversized record remains legal as a jumbo shard and is
outside the CDN cache profile.

Enable the profile on new Python publications:

```python
writer = DatasetWriter(
    snapshot_id,
    "./staging",
    config_path="shardpack.toml",
    cloudflare_b2=True,
    encryption_key_id="training-v1",
    encryption_key_path="/secure/training-v1.key",
)
```

Rust callers can start with `MaterializeOptions::cloudflare_b2()`. To repack an
existing encrypted layout, use the source layout's key ID and raw 32-byte key
file:

```sh
shardpack --config shardpack.toml rebalance \
  layouts/<layout-id>.layout.pb --staging-directory ./staging --cloudflare-b2 \
  --encryption-key-id training-v1 --encryption-key-path /secure/training-v1.key
```

The profile supplies defaults for both shard size limits. For CDN training,
start with a 56 MiB target and a 64 MiB ceiling, leaving room for framing.
Pass `target_shard_bytes=58_720_256, max_shard_bytes=67_108_864` alongside
`cloudflare_b2=True`, or add `--target-shard-bytes 58720256 --max-shard-bytes 67108864`
to the rebalance command. A slow edge fill can time out even for an object well
below the cache size limit.

On S3 stores, the profile probes the content-addressed
key before writing because B2 rejects conditional PUT and multipart completion.
An existing shard or layout is validated and reused. Concurrent publishers of
the same content can create duplicate B2 versions with identical bytes.

Catalog state still requires atomic conditional writes. For CLI rebalance with
B2 as the data store, configure `[catalog]` to use a separate store with atomic
conditional-write support.

The generic S3 profile may retain its approximately 1 GiB soft target. A
Cloudflare/B2 layout is another physical materialization of the same snapshot;
it does not require a new snapshot or a binary-format change.

The materializer records `max_shard_bytes` in the immutable layout recipe and
refuses to publish a non-jumbo shard that exceeds it. A hard limit should retain
substantial headroom above the soft target because headers, directories,
encryption tags, and compression framing are not part of the soft payload target.

## Range handling

Prefer a cacheable full-object `200 OK` response and let Cloudflare satisfy
client Range requests from that representation. A Range request does not make an
otherwise ineligible or oversized object cacheable.

Consequently, the default design is:

```text
GPU client GET / Range GET
        |
        v
Cloudflare cached complete shard
        |
      miss
        v
public B2 object
```

If shards must remain larger than the cache limit, an optional Worker may expose
synthetic, cacheable segment URLs and fill each segment with a B2 Range GET. Use
coarse 64--128 MiB segments rather than one request per 16 MiB block to avoid
excessive Worker and B2 operations. This is a fallback, not the default hot path.

## Identity, headers, and trust boundary

Shard paths are content-addressed by `ShardId`. The profile sets
`Cache-Control: public, max-age=31536000, immutable` and
`Content-Type: application/x-shardpack` when uploading a new encrypted shard
within the profile ceiling to S3. Existing objects keep their original metadata.
Plaintext and oversized jumbo shards do not acquire the cache policy from this
profile. The Worker can cap the edge TTL independently. A successful immutable
shard response should provide equivalent semantics to:

```http
Cache-Control: public, max-age=31536000, immutable
ETag: "<origin object validator>"
Content-Type: application/x-shardpack
Accept-Ranges: bytes
Content-Length: <exact shard byte size>
```

The public bucket contains only encrypted shards with content-addressed,
non-semantic paths. Upload, listing, mutation, and deletion remain authenticated;
only object download is public. The key and any sensitive manifest metadata are
distributed through a separate control plane. A private bucket plus an
authenticating Worker remains an optional policy choice, not a runtime
requirement.

The training config uses a read-only HTTP store pointed at the Cloudflare custom
domain:

```toml
[stores.training]
type = "http"
base_url = "https://data.example.com/shardpack"
```

This same interface accepts another CDN or an IPFS HTTP gateway. Exact ciphertext
BLAKE3 and block AEAD verification prevent an untrusted transport from silently
changing training data.

Cloudflare cache retention is popularity-based and may evict an object before
its freshness TTL expires. Therefore a cache hit is never assumed for
correctness, resume, or durability. See [cache retention versus freshness](https://developers.cloudflare.com/cache/concepts/retention-vs-freshness/).

## Cost model

Backblaze documents B2-to-Cloudflare delivery through the Bandwidth Alliance as
free of B2 download bandwidth charges. This applies to traffic delivered through
the Cloudflare path, including an edge miss that causes Cloudflare to contact B2.
Caching still reduces B2 API operations, origin load, and repeated-read latency.
It does not remove Cloudflare CDN costs or B2 request charges. Direct access to
the discoverable B2 origin can bypass Cloudflare and may incur download charges,
so use non-semantic content hashes, budget alerts, and provider-side limits. A
Worker/private origin is required if origin bypass itself is unacceptable.

See [Backblaze's Cloudflare integration](https://www.backblaze.com/docs/cloud-storage-cloudflare-integrations/).

For training economics, the preferred hierarchy remains:

```text
local NVMe cache -> Cloudflare edge -> B2 origin
```

Cloudflare reduces origin transfer cost and can accelerate shared hot shards;
node-local NVMe remains the predictable cache for repeated epochs. When the Rust
dataloader configures `LocalCache` for plaintext derivation, subsequent epochs
can read the derived plaintext shard. Set `stage_downloads=True` on
`ShardPackSource` (or `Dataset.records`) with a `cache_dir` to finish and verify
each prefetched download before admitting its records. Rust callers can enable
the same mode with `LocalCache::with_staged_downloads(true)`. Keep the default two
active streams initially. If a CDN transfer breaks, remote immutable reads
request only the remaining byte range and retain the shard's final digest
verification.
