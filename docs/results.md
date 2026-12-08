# Dedup measurements

Results from `iroh-share analyze OLD NEW`. This is the Section 1 go/no-go check in
[research/plan.md](../research/plan.md). "Fetch %" is the share of NEW's bytes a peer already
holding OLD would still have to download. Lower is better.

**Target workload: game builds (hypothetical).** There's no CI with real artifacts yet, so the
check was run on public proxies below. It should be re-run once real builds exist.

## How to run the check on real builds

```sh
cargo run -p share-cli -- analyze path/to/build-OLD/Game.pak path/to/build-NEW/Game.pak \
  --fixed 16k --cdc 16k --cdc 4k --cdc 1k
# add --json for machine-readable output
```

Run it per large file (content packs, executable), on:

1. Two consecutive builds: the realistic update case.
2. Two builds of the same commit: how much the build process changes on its own (timestamps,
   ordering, random IVs). Ideally this is close to 0%.

## 2026-11-30: port check and public proxies

All runs use FastCDC 2020 with min = avg/4 and max = avg×4.

### ripgrep 14.1.0 → 14.1.1 (x86_64 musl binary, 6.3 MiB): reproduces the research spike

| strategy | chunks | reused | fetch % | research spike |
|---|---:|---:|---:|---:|
| fixed 16KiB | 403 | 0 | 100.0% | 100% |
| cdc avg 16KiB | 336 | 15 | 96.3% | 96.1% |
| cdc avg 4KiB | 1279 | 80 | 93.6% | 92.5% |

These are within about 1 point of the spike. Chunk counts differ slightly (the spike's Python
`fastcdc` normalizes differently), but the conclusion holds: freshly compiled native binaries
barely dedupe. For a game, that covers the executable and native libraries. They're usually a
small part of a build next to the content.

### Content-archive proxies: two Gradle-built JARs

A JAR is a zip archive: many entries, each compressed separately. Content packs in common
engines (e.g. Unreal `.pak`) share that per-entry or per-block structure, so these are the
closest public stand-in for packed game content.

**spring-core 6.2.0 → 6.2.1 (1.9 MiB)**

| strategy | chunks | reused | fetch % |
|---|---:|---:|---:|
| fixed 16KiB | 120 | 0 | 100.0% |
| cdc avg 16KiB | 96 | 3 | 97.1% |
| cdc avg 4KiB | 378 | 45 | 90.9% |
| cdc avg 1KiB | 1547 | 432 | 75.6% |

**kotlin-stdlib 2.1.0 → 2.1.10 (reproducible archive settings, 1.6 MiB)**

| strategy | chunks | reused | fetch % |
|---|---:|---:|---:|
| fixed 16KiB | 104 | 0 | 100.0% |
| cdc avg 16KiB | 84 | 75 | 7.9% |
| cdc avg 4KiB | 331 | 309 | 6.3% |
| cdc avg 1KiB | 1386 | 1314 | 5.6% |

### Why the two archives differ: timestamps, not compression

Comparing the archive entries directly:

| pair | entries | content changed | unchanged but new timestamp | bytes in changed entries |
|---|---:|---:|---:|---:|
| spring-core | 1263 | 32 (+1 added) | **1144** | 5.5% |
| kotlin-stdlib | 995 | 2 | 0 (all fixed at 1980-02-01) | ~0% |

Because each entry is compressed separately, an unchanged entry compresses to the same bytes in
both versions. Compression alone doesn't destroy dedup for this kind of archive, which corrects
the research's §5 concern. What does destroy it is **per-entry metadata that changes on every
build** (here, the modification timestamp in each local header) sitting right next to the
compressed data. In spring-core, a real delta of about 5.5% becomes a 76–97% fetch. kotlin-stdlib
has stable metadata, so plain CDC already gets close to the true delta.

## What this means for game builds

How well plain CDC works depends on how the content packer lays out bytes:

| Packing | Expected dedup with CDC | Closest proxy |
|---|---|---|
| Loose or uncompressed files | Good: only changed assets move | spike synthetic case (~1%) |
| Per-file or per-block compression, stable metadata | Good: near the true changed-asset share | kotlin-stdlib (6–8%) |
| Per-file compression, metadata that changes every build | Poor with plain CDC, fixable | spring-core (76–97%) |
| Whole-archive compression (one stream, e.g. full-bundle LZMA) | Poor, and CDC can't fix it | spike gzip case (91.5%) |
| Encryption with a fresh key or IV per build | None | — |
| Native executables | Poor | ripgrep (93–96%) |

Concretely:

1. **Make content builds reproducible.** Stable timestamps, a deterministic file order, and
   deterministic or no encryption. This is the biggest lever, as in the JAR case.
2. **Prefer per-file or per-block compression to whole-archive compression** for anything
   distributed this way. A packer that compresses the whole archive as one stream can't be
   rescued by chunking.
3. **If the packer's metadata can't be made stable**, container-aware chunking (plan Section 6)
   is the fix. Cut chunks at entry and header boundaries so changed metadata only invalidates a
   small header chunk. It's implemented for zip (`--zip`, results below), and the same idea
   applies to any per-entry archive format whose layout we can parse.
4. **Chunk size:** 1 KiB beat 16 KiB on both archives, but needs about 4× the chunks of 4 KiB.
   Keep 16 KiB as the default, and revisit it against real content packs, where individual
   assets are often much larger than class files.

## Status of the check

No real artifacts exist, so the check is **provisionally passed on proxies**. CDC dedup is
viable for game content as long as the packing follows points 1–2 above. Section 2 (manifest and
local store) is needed whatever the outcome, so work continues.

- [ ] Re-run on two consecutive builds of a real game (content packs and executable) once a
      pipeline exists.
- [ ] Re-run on two builds of the same commit, to measure build churn on its own.
- [x] Section 6 (zip-aware chunking) is built; see below.

## 2026-12-08: zip-aware chunking (Section 6)

`--zip` (`Strategy::Zip`) forces a chunk boundary at the start of every entry's local header,
at the start of its data, and at the central directory, then runs CDC inside each span. A
changed timestamp then only invalidates that entry's small header chunk, and its unchanged
compressed data is reused. Files that aren't zip archives chunk exactly as with plain CDC.

"Fetch %" counts chunk bytes only, as above. "+ manifest" is the new version's manifest (its
`HashSeq` of 32-byte hashes plus the meta blob), which every fetch downloads, and "total %"
includes it. Zip mode makes many more, smaller chunks (about one per header and one per entry),
so its manifest is much larger.

```sh
cargo run -p share-cli -- analyze OLD.jar NEW.jar --cdc 16k --cdc 4k --cdc 1k --zip 16k --zip 4k --zip 1k
```

**spring-core 6.2.0 → 6.2.1** (1144 of 1263 entries have only a new timestamp)

| strategy | chunks | reused | fetch % | + manifest | total % |
|---|---:|---:|---:|---:|---:|
| cdc avg 16KiB | 96 | 3 | 97.1% | 3.3 KiB | 97.2% |
| cdc avg 4KiB | 378 | 45 | 90.9% | 12.6 KiB | 91.6% |
| cdc avg 1KiB | 1547 | 432 | 75.6% | 51.4 KiB | 78.3% |
| zip avg 16KiB | 2541 | 1321 | 16.6% | 83.2 KiB | **20.9%** |
| zip avg 4KiB | 2658 | 1414 | 16.5% | 87.0 KiB | 21.0% |
| zip avg 1KiB | 3584 | 2215 | 16.5% | 117.7 KiB | 22.6% |

**kotlin-stdlib 2.1.0 → 2.1.10** (stable metadata)

| strategy | chunks | reused | fetch % | + manifest | total % |
|---|---:|---:|---:|---:|---:|
| cdc avg 16KiB | 84 | 75 | 7.9% | 2.9 KiB | 8.1% |
| cdc avg 4KiB | 331 | 309 | 6.3% | 11.1 KiB | **7.0%** |
| cdc avg 1KiB | 1386 | 1314 | 5.6% | 46.1 KiB | 8.4% |
| zip avg 16KiB | 2006 | 1996 | 5.2% | 65.7 KiB | 9.2% |
| zip avg 4KiB | 2126 | 2104 | 5.2% | 69.6 KiB | 9.4% |
| zip avg 1KiB | 2975 | 2903 | 5.2% | 97.8 KiB | 11.2% |

**guava 33.3.0 → 33.3.1** (2.9 MiB)

| strategy | chunks | reused | fetch % | + manifest | total % |
|---|---:|---:|---:|---:|---:|
| cdc avg 16KiB | 150 | 125 | 15.4% | 5.2 KiB | 15.6% |
| cdc avg 4KiB | 604 | 526 | 12.4% | 20.1 KiB | 13.1% |
| cdc avg 1KiB | 2441 | 2178 | 10.3% | 81.1 KiB | **13.0%** |
| zip avg 16KiB | 4128 | 4048 | 9.4% | 135.1 KiB | 13.9% |
| zip avg 4KiB | 4306 | 4195 | 8.8% | 141.0 KiB | 13.5% |
| zip avg 1KiB | 5682 | 5421 | 8.6% | 186.6 KiB | 14.8% |

What this shows:

- **When entry metadata changes every build, zip mode is the fix**: spring-core goes from
  91–97% to 21%. That remainder is the 5.5% of genuinely changed entries plus every header and
  central-directory record whose timestamp moved; only stable timestamps remove it.
- **When metadata is already stable, zip mode doesn't pay**: its chunk bytes are the true
  delta (5.2% for kotlin-stdlib), but the larger manifest costs more than it saves. Plain CDC
  at 4 KiB is as good or better.
- **Chunk size barely matters in zip mode**, since most spans are already smaller than the
  minimum chunk; 16 KiB keeps the manifest smallest.
- **More chunks cost more than manifest bytes**: the downloader requests each missing chunk
  separately, so 1220 missing chunks means 1220 requests (32 in flight) where plain CDC needed
  93. Batching requests would help if zip mode becomes common.

So: **make archives reproducible first** ([reproducible-archives.md](reproducible-archives.md)),
and use `--zip` for archives whose metadata can't be fixed. It stays opt-in for `add`, `share`
and `publish`.
