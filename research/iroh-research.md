# Delta-Based Uploads/Downloads with Iroh — Architecture + Spike Results

**Context:** follow-up to earlier research that ruled out BitTorrent for this project (fixed-offset/fixed-size piece hashing means a small edit near the start of a file invalidates almost every downstream piece hash) and landed on casync/desync — content-defined chunking (CDC) with a content-addressed chunk store — as the right model, with the caveat that no mature native-Rust casync implementation exists, so desync (Go binary) would have to be wrapped by a thin Rust orchestration layer.

This doc investigates whether [Iroh](https://docs.iroh.computer/) can replace desync as the transport/storage layer while keeping the whole stack in Rust, looks at Automerge's sync protocol as a possible model for the negotiation layer, and — critically — reports the results of a small empirical spike that validates (and complicates) the core assumptions before any of this gets built.

## 1. What Iroh actually is

Iroh is a family of protocols on top of a QUIC-based peer-to-peer networking layer (NAT traversal via hole punching, relay fallback, TLS-encrypted, 256-bit node IDs). The pieces relevant here:

- **iroh-blobs** — content-addressed blob storage and transfer. Every blob is identified by its BLAKE3 root hash. Transfers are BLAKE3 "verified streaming," so integrity is checked incrementally as bytes arrive, downloads are resumable, and range requests can fetch a verifiable sub-range of a blob without pulling the whole thing.
- **iroh-gossip** — pub/sub broadcast to a swarm of peers on a topic (epidemic broadcast trees / HyParView + PlumTree).
- **iroh-docs** — multi-writer, key-value documents with CRDT-style range-based set reconciliation, so peers converge on the same set of `(namespace, author, key) -> content hash` entries and get live update notifications over gossip.
- **Downloader** — a stateful component in iroh-blobs that fetches a set of hashes from multiple providers concurrently — swarm-style multi-source fetching, answering the "but BitTorrent could pull from many peers at once" concern without BitTorrent's chunking flaw.
- **sendme** — n0's reference CLI built on iroh-blobs: point it at a file, get a ticket, hand it to a peer, they fetch it directly with resumable, verified transfer. Good example of the low-level plumbing.

## 2. The catch: Iroh's own chunking is fixed-size, not content-defined

BLAKE3 (and therefore iroh-blobs) chunks a blob into **fixed-size** pieces (1KiB leaves, 16KiB chunk groups) arranged as a Merkle tree. This makes incremental verification and range requests possible, but it means: re-hash a whole artifact after a small edit near the start, and every downstream chunk's offset shifts, producing a new tree and a new root hash — the *same structural problem BitTorrent had*. **iroh-blobs by itself is a transport and content-addressed store, not a delta-sync mechanism.** CDC still has to happen at the application layer.

## 3. Automerge's sync protocol — useful pattern, wrong data model

[iroh's Automerge integration](https://docs.iroh.computer/protocols/automerge) demonstrates a protocol handler that drives an Automerge sync loop (exchange length-prefixed sync messages over a bidirectional iroh QUIC stream until both sides report "done") — Automerge's protocol exchanges compact state ("heads" + a Bloom filter over the change set) and sends only the changes the other side is missing.

- **Automerge itself is the wrong tool for the artifact bytes.** It's an op-based CRDT for JSON-like/text data; representing a binary build artifact as a Text/byte-list CRDT means every byte or run of bytes becomes a permanently-retained, individually-addressed op — no dedup benefit, unbounded history growth, bad fit for MB–GB binaries.
- **The transferable idea is the sync-protocol *shape***: exchange a compact manifest (or Bloom filter, for very large sets) of what each side has, compute the missing set, transfer only that — with iroh-blobs still doing the actual verified-streaming byte transfer.
- **iroh-docs likely already provides this negotiation for free at the right granularity.** Model one small entry per *artifact version* (`version tag -> manifest hash`), not one entry per chunk (wrong granularity — a manifest can have thousands of chunk hashes, too many for docs entries). iroh-docs' built-in range-based set reconciliation + gossip notifications would then tell consumers "there's a new version" without any custom protocol code. A bespoke protocol is really only justified if approximate (Bloom-filter-style) reconciliation is needed at the chunk level for very large swarms — likely not needed at this artifact's scale (low thousands of chunks per version).

## 4. Proposed architecture

1. **Chunk with CDC, not with iroh.** Run each artifact version through `fastcdc`/`chunkrs` (rolling/gear hash), so chunk boundaries move with the content and a local edit only perturbs the 1–2 chunks around it.
2. **Store each CDC chunk as its own iroh blob.** iroh-blobs doesn't care where bytes came from — add each CDC-cut chunk individually, it gets its own BLAKE3 hash. Chunks identical to a previous version already exist locally/remotely under the same hash — automatic dedup, no diffing required.
3. **Build a manifest per artifact version** as an iroh **HashSeq** (ordered list of chunk hashes — the casync `.caibx` equivalent). Needs chunk-length metadata alongside it (HashSeq alone doesn't carry offsets/lengths).
4. **Distribute the manifest** via a ticket (simple, `sendme`-style pull) or via **iroh-docs** (`version -> manifest hash` entries, gossip-pushed "new version" notifications to a fleet).
5. **Fetch only what's missing** — diff the new manifest's hashes against the local blob store (cheap set membership), hand the missing set to the **Downloader**, optionally pulling from multiple peers concurrently.
6. **Reassemble** by concatenating chunks in manifest order (verification already handled per-chunk during transfer).

## 5. Spike: does the core assumption actually hold?

Ran a real, three-part empirical test rather than taking the CDC assumption on faith — because this is exactly the "unvalidated savings" risk that made desync's numbers speculative.

**Setup:** two real, consecutive ripgrep release binaries (`14.1.0` → `14.1.1`, ~6.6MB compiled Rust binaries from actual GitHub releases), a controlled synthetic pair (2MB of random bytes, v2 = v1 with a single 137-byte insertion near the start) to isolate the theory, and a gzip-compressed variant of the synthetic pair to test the effect of compression.

| Case | Chunking | Bytes needed to sync v2 |
|---|---|---|
| Synthetic: identical 2MB + one 137-byte insert | Fixed-size (16KiB) | **100%** — everything downstream shifts, as predicted |
| Same synthetic case | CDC (FastCDC, 16KiB avg) | **1.3%** — only the perturbed region needs fetching |
| Same synthetic case, **gzip-compressed first** | CDC (FastCDC, 16KiB avg) | **91.5%** — compression destroys almost all the benefit |
| Real ripgrep `14.1.0`→`14.1.1` binary | Fixed-size (16KiB) | 100% |
| Real ripgrep `14.1.0`→`14.1.1` binary | CDC (16KiB avg) | **96.1%** |
| Real ripgrep `14.1.0`→`14.1.1` binary | CDC (4KiB avg, finer grain) | **92.5%** |

**Findings:**

1. **The core theory is confirmed in isolation.** On identical content with a small localized edit, CDC recovers the delta almost perfectly (1.3% vs 100% for fixed chunking) — casync/desync's mechanism works exactly as designed in the textbook case.
2. **Real compiled binaries don't behave like "mostly identical content with a local edit," and CDC barely helps (96.1% → 92.5% delta, vs 100% for fixed).** Two adjacent patch releases of the same tool only shared 18 of 391 chunk hashes. Recompilation changes bytes almost everywhere — relocations, symbol/string tables, section layout shifting with even trivial source changes — not just in the region that logically changed. CDC's core assumption ("most bytes are untouched") doesn't hold for freshly-compiled binaries the way it holds for edited text, logs, or appended data.
3. **Compression is a second, independent way to kill the benefit**, even in the easy synthetic case: gzip-compressing before chunking pushed the CDC win from 1.3% delta back up to 91.5%, because compressed output is extremely sensitive to any upstream change — a single byte changes the entire compressed stream downstream of it.

**Implication for this project specifically:** artifacts built via Gradle are most likely JARs — zip/deflate-compressed archives — which sit close to the worst case tested here, not the best case. Chunking a `.jar` as-produced is likely to land near the ripgrep result (a few percent savings) rather than the synthetic best case (98%+ savings), for two compounding reasons: (a) JVM/Gradle build output isn't guaranteed to be byte-stable across builds even for unrelated code, and (b) zip/deflate compression scrambles byte-level continuity on top of that.

## 6. Recommendation before further build-out

Don't commit to the full architecture yet — validate against a **real build artifact from one of the actual services** first, the same way this spike validated against ripgrep:

- Pull two consecutive real build artifacts (two adjacent CI-built JARs/tarballs for the same service) and run them through the same CDC-vs-fixed comparison script.
- If dedup is similarly poor (~90%+ delta), consider chunking **before** compression — e.g. chunk the uncompressed class files / resources that go into the JAR, store those chunks content-addressed, and compress only at the final packaging step (or store chunks pre-compressed individually so compression doesn't span chunk boundaries). This is a meaningfully different pipeline than "just CDC the finished JAR."
- If build reproducibility is poor (unrelated files changing bytes for unrelated reasons — timestamps, non-deterministic ordering, etc.), that's worth fixing independently, since it hurts every approach in this family (casync, desync, iroh-based), not just this one.

**If that validates well enough to proceed with the prototype**, a reasonable first slice for the build-out:
1. Small Rust binary: CDC-chunk a file with `fastcdc`/`chunkrs`, add each chunk to an in-memory `iroh-blobs` store, build a `HashSeq` manifest.
2. Two local `iroh::Endpoint`s on loopback: publish the manifest via a ticket, have the second endpoint diff against its (initially empty, then partially-populated) local store and pull only the missing chunks via the `Downloader`.
3. Reassemble and verify byte-for-byte equality with the original.
4. Only after that works end-to-end: decide between plain tickets vs. `iroh-docs` for version/manifest discovery.

The spike script (`spike.py`, using the `fastcdc` and `blake3` PyPI packages) that produced the numbers above is a quick reference for the chunking/overlap math if useful while porting the logic to Rust for the prototype.
