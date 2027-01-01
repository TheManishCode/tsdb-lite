# tsdb-lite

A time-series store whose compression is measured in bits per sample, not claimed.

Every metric pipeline eventually asks the same question: what does a year of this cost to keep? The answer is not "we use
compression" - it is a number of bits per sample, measured against the naive layout, on data whose shape you can see. This
repository is that number, with the codec that produces it.

## Why this exists

Storage for time-series data is a solved problem in the large and an unsolved one in the small: the databases that solve
it are enormous, and the code most teams actually ship stores `(int64 timestamp, float64 value)` pairs at 128 bits a
sample. A regular metric with a slowly changing gauge compresses by roughly fifty times, and the codec that does it is
three hundred lines.

## What is here

| Module | What it does |
| --- | --- |
| `tsdb.bits` | a bit reader and writer, because a codec is wrong at the bit level before it is wrong anywhere else |
| `tsdb.codec` | Gorilla-style compression: delta-of-delta timestamps, XOR'd values, with bits per sample reported |
| `tsdb.store` | sealed chunks with time bounds, so a window query decodes only the chunks it needs |
| `tsdb.snapshot` | save and reopen sealed chunks in a versioned SQLite file |

## The measurement

```
series: 1000 samples, 15-second grid, constant value
bits per sample: 2.17      (naive: 128)
```

An earlier timing run compared the same narrow window at two series lengths:

```
series length      chunks   window query   chunks decoded
1,000 samples          8      0.326 ms            1
100,000 samples      782      0.356 ms            1

decoding all 100,000 samples: 233.9 ms
```

Both queries decoded one chunk. Those timings predate the chunk index and do not show the old linear scan of chunk
headers separately. The store now binary-searches the first chunk whose end is at or after the window start, then
stops before any chunk that starts after the window end. After flushing, looking up a window among `N` sealed chunks
visits `O(log N + K)` chunk headers, where `K` is the number that overlap. The tests count header visits and decodes
rather than enforcing a wall-clock threshold. Queries search the pending tail directly without sealing it, and reading
one series does not force any other series to seal.

### Sealing on time as well as on count

A bursty series - quiet for a while, then busy - produces chunks that span minutes each if they are sealed on sample
count alone, and a query that touches one sample of such a chunk pays for all of them. Sealing when the span reaches a threshold reduces
that cost. The triggering sample belongs to the sealed chunk, so the threshold is not a hard cap.

| sealing | chunks | storage | window query | samples decoded |
| --- | --- | --- | --- | --- |
| 128 samples | 40 | 8.89 bits/sample | 0.302 ms | 128 |
| 128 samples or 600 s | 230 | 17.50 bits/sample | 0.081 ms | 22 |

On this 5,000-sample fixture, a 600-second trigger reduced the number of samples decoded from 128 to 22 and increased
storage from 8.89 to 17.50 bits/sample. The widest chunk after the change spanned up to 640 seconds in this fixture;
with bigger gaps, a chunk can span longer. The timing is for this window, not a speedup guarantee.

A constant series costs the codec's floor - one bit for the zero delta-of-delta, one for the unchanged value - plus the
header amortised over the series. A slowly changing gauge costs a few bits more. The tests assert the round trip exactly,
including infinities, negative zero and denormals, and assert that a truncated payload raises rather than inventing
values.

Timestamps are signed 64-bit integers. A chunk cannot encode a change in the sampling interval larger than its
signed 32-bit delta-of-delta field. The store starts a fresh chunk before such a sample rather than failing a
subsequent read or discarding data.

### Reading the newest samples

"What is the reading now" is the most common dashboard query, and asking for it with a wide window decodes every chunk
in that window to throw all but the last sample away. `last_samples` walks the chunk metadata from the newest end until
it holds enough samples, then decodes only those chunks. On the 200,000-sample fixture (1,563 chunks), asking for the
last ten samples:

| read | wall clock |
| --- | --- |
| a window over everything, then take the last ten | 768 ms |
| `last_samples(path, "cpu", 10)` | 0.6 ms |

Both return the same ten rows. The difference is 1,563 chunk decodes against one.

### Summarizing a window

A year of a fifteen-second series is two million samples, and a chart or a capacity plan wants one point an hour.
`aggregate` (and `iter_aggregate`, which streams) summarizes a window into buckets of a chosen size, aligned to the
requested start so the same window always produces the same buckets, and yields each bucket as it fills.

Measured on the 200,000-sample fixture, one hour per bucket:

| read | rows out | wall clock | peak traced memory |
| --- | --- | --- | --- |
| every sample | 200,000 | 2.80 s | 22.16 MiB |
| hourly mean | 56 | 2.78 s | 0.03 MiB |

The clock is the same because every sample is still decoded; what changes is the memory and the size of the answer. A
narrower window, or one whose chunks can be skipped, is where the time comes back.

### Keeping the summary instead of the samples

`aggregate` summarizes a window at read time, which still decodes every sample each time someone asks. A rollup asks
once: `rollup` writes a second snapshot holding each series summarized into buckets, and the raw samples can then leave
retention entirely. The source is opened read-only and the copy is written atomically, so a failed pass leaves the
original as it was.

Measured on the 200,000-sample fixture, one hour per bucket:

| | samples | file bytes | whole-window read | peak traced memory |
| --- | --- | --- | --- | --- |
| raw | 200,000 | 376,832 | 1,312 ms | 22.14 MiB |
| hourly rollup | 56 | 12,288 | 44 ms | 0.01 MiB |

The rollup itself took 0.49 s. It is a different answer, not a smaller one: the mean of each hour cannot be turned back
into the samples it came from, which is why it is a separate file rather than a compaction. A gap stays a gap.

Buckets are aligned to each series' first timestamp by default, so the same source always produces the same buckets.
That is the wrong grid for comparing two rollups: a month rolled up today and the same month rewritten tomorrow with a
few more samples start at different samples and land on different bucket boundaries. `align="epoch"` (or
`--align epoch`) puts the buckets on multiples of the step instead, so the two agree row by row. On a series sampled
from 103 with a step of 10, the default grid gives one bucket at 103 while the epoch grid gives 100 and 110; a snapshot
of the same series that also holds samples from 100 gives 100 and 110 on the epoch grid, which is what makes the two
files comparable.

### Appending without rewriting

`tsdb.snapshot.append_rows(path, rows)` adds a batch in one transaction. For each series it re-encodes only the last
chunk, and only when that chunk is not already full; everything before it is left exactly as it was. Loading a snapshot,
appending and saving again rewrites every row, so the cost of one small batch used to be the whole file.

Measured on a 200,000-sample snapshot (1.6 MB, 64.72 bits/sample) with a 100-sample batch:

| write | wall clock | peak traced memory |
| --- | --- | --- |
| load, append, save | 15 ms | 1.81 MiB |
| `append_rows` | 5 ms | 0.02 MiB |

Both numbers for the first row grow with the file; the second row does not, because it touches one chunk and the
transaction. A full last chunk is left alone, which a test asserts by counting what was written.

### Compacting a snapshot

The sample-count trigger only ever runs forward, so a snapshot written with a small chunk size keeps that chunk count
for good: every chunk carries its own header and start-up cost, and a query touching one sample pays for a whole chunk.
`compact` decodes every series, re-appends the samples into a store with a larger chunk size and replaces the file
atomically, so a failure leaves the original in place. Every sample is preserved bit for bit, and the stored span trigger
is kept, so chunks that were split by a time limit stay split.

Measured on 20,000 samples whose values cycle modulo 97, written with 16-sample chunks and compacted to 128:

| | chunks | bytes | bits per sample |
| --- | --- | --- | --- |
| before | 1,250 | 98,304 | 39.32 |
| after | 157 | 49,152 | 19.66 |

The compaction took 119 ms and returned every row unchanged.

Chunks are written to the new file as they are sealed, so the peak memory is a few chunks rather than the whole
snapshot. Measured on 200,000 samples written with 16-sample chunks and compacted to 128 (12,500 chunks to 1,563,
2,248,704 bytes to 1,617,920):

| compaction | wall clock | peak traced memory |
| --- | --- | --- |
| re-encoded in memory, then saved | 4.81 s | 1.82 MiB |
| written chunk by chunk | 4.90 s | 0.04 MiB |

The output is identical either way: the same chunks, the same bytes, and `verify` reports no problems. The clock is
unchanged because the work is the same; the peak is what the change is for.

### Streaming a window

A query that collects its result holds every matching sample at once. `iter_query` yields the same rows chunk by chunk,
decoding each chunk only when the consumer reaches it. Measured on one process with `tracemalloc`, a 200,000-sample
window whose values cycle modulo 97, in 128-sample chunks:

| consumption | peak traced memory | wall clock |
| --- | --- | --- |
| collected into a list | 22.2 MiB | 1.37 s |
| streamed chunk by chunk | 0.02 MiB | 1.27 s |

The point is the peak, not the clock: the two times are within noise of each other, and a single fixture is not a
speedup claim. A test asserts the streamed peak stays under a quarter of the collected one on the same fixture, and
another counts decodes to show that opening a stream reads no payload and the first row costs one chunk.

### Combining shards

Collectors write their own snapshot, and the question a capacity plan asks is about all of them at once. The obvious
merge - load the first, append the second - does not work when the two interleave: `append` refuses a timestamp older
than the last one it stored, which is the invariant that keeps chunks ordered. So the samples have to be put in order
first, and holding every sample to sort it is what a merge should not do. `merge` streams each series from every source
through a k-way merge instead, so memory stays at one chunk per source.

Measured on two shards of 100,000 samples each whose timestamps interleave:

| merge | wall clock | peak traced memory | result bytes |
| --- | --- | --- | --- |
| collect every row, sort, append, save | 2,399 ms | 22.92 MiB | 270,336 |
| `merge([first, second], out)` | 2,348 ms | 0.61 MiB | 270,336 |

The clock is the same because the same samples are re-encoded; the peak is what the streaming buys, and it does not grow
with the file. The merged snapshot is smaller than the two shards together (196,608 bytes each) because interleaved
samples sit closer together, so their deltas are smaller. A timestamp held by two sources for the same series is refused
rather than resolved: there is no way to say which value was measured, and the destination is never written. Sources
with different chunk settings are refused too, because the result would have to pick one silently.

### Retiring old samples

`drop` removes a series that is no longer collected. The other half of retention is time: keep the last thirty days and
throw the rest away. A cutoff almost never lands on a chunk boundary, so the obvious implementation decodes every chunk,
filters it and writes the survivors back, which costs the whole file to delete most of it. `expire` reads the chunk index
instead: a chunk whose last sample is older than the cutoff holds nothing that survives, so it leaves the index with its
payload unread, and only the one chunk that straddles the cutoff is decoded and re-encoded.

Measured on the 200,000-sample fixture (1,563 chunks) with a cutoff 90% of the way in:

| retention pass | wall clock | peak traced memory | chunks decoded |
| --- | --- | --- | --- |
| read the whole window, filter, write back | 1,248 ms | 2.24 MiB | 1,563 |
| `expire(path, 180_000)` | 107 ms | 0.02 MiB | 1 |

Both keep the same 20,000 samples, and `verify` reports no problems afterwards. The pass dropped 1,406 chunks without
decoding them, decoded one and rewrote it as one. The cutoff timestamp itself is kept: `expire` removes samples stamped
strictly before it: a cutoff that lands on a sample keeps it, and one that falls between two samples keeps the later.

## Saving a snapshot

Install the command, then import a CSV file and query an inclusive time window:

```sh
pip install .
printf 'series,timestamp,value\ncpu,1700000000,0.42\n' > metrics.csv
tsdb-lite import metrics.csv metrics.sqlite
tsdb-lite series metrics.sqlite
tsdb-lite query metrics.sqlite cpu 1700000000 1700000000
```

The input columns are `series,timestamp,value` in that order. Timestamps must increase within each series, but series
can be interleaved. `import` replaces the destination snapshot only after the entire CSV has been read and validated, by the same reader `append` uses. A file saved with a UTF-8 byte-order mark is read too: the mark is dropped rather than becoming part of the first header cell.
To add another batch, run `tsdb-lite append more.csv metrics.sqlite`. `append` requires an existing snapshot,
keeps its chunk settings, and refuses timestamps at or before the last stored sample for that series; `--sort` orders a
batch that was written in completion order instead of refusing it, and still refuses a timestamp that appears twice. It writes only the
chunks the batch needs, in one transaction, so an invalid batch leaves the previous snapshot unchanged and a large file
is not rewritten; use a single writer.
`query` reads only matching chunk payloads from the snapshot and prints `timestamp,value` CSV to stdout, with a header
even if the window is empty. `--step N --agg mean|min|max|last|count` summarizes the window into buckets of N
timestamps aligned to the requested start, printing `bucket,value`; only buckets that hold samples are printed, so a gap
stays a gap instead of becoming a zero. It streams: each chunk is decoded and written as it is reached, so a window larger than
memory can be redirected to a file. `series` lists each stored name, its sample and chunk counts, and its first and last
timestamps without decoding samples. `compact` re-encodes a snapshot, merging neighbouring chunks up to
`--chunk-samples`, and reports the chunk and byte counts on both sides. `verify` decodes every chunk and checks it
against the metadata that indexes it, reporting each problem on stderr and exiting `1` when it finds one, because a
query only opens the chunks its window touches and damage elsewhere stays hidden until someone asks for that window.
It reads the settings row too: a stored chunk size nothing can honour, or a span that is not positive, is reported
there rather than discovered by the next write.
`settings metrics.sqlite` prints the chunk size and span the snapshot was written with, which is what `compact`
re-encodes to.
`stats metrics.sqlite` prints each series' compressed payload bytes and bits per sample, which is the codec's own number, and `--total` adds the snapshot's file size beside the payload: the payload is what the codec achieved, the file is what a deployment pays for
rather than the file's size divided by the samples; `--total` adds a final row for the whole snapshot, which is the number
a capacity plan asks for.
`tail metrics.sqlite cpu -n 5` prints the newest samples of a series by walking the chunk metadata from the newest end,
so it decodes the chunks that hold them and nothing else.
`merge both.sqlite jan.sqlite feb.sqlite` combines snapshots into one in timestamp order, streaming each series rather
than holding the samples, and reports the series count with the sample totals and the byte counts that went in and came
out.
`rollup metrics.sqlite hourly.sqlite --step 3600 --agg mean` writes a second snapshot holding each series summarized
into buckets of that width, and reports the sample and byte counts on both sides; it refuses to overwrite its source.
`--align epoch` puts the buckets on multiples of the step instead of at each series' first sample, which is what makes
two rollups of different windows comparable; the report's last column says which grid it wrote.
`expire metrics.sqlite 1700000000` removes every sample stamped strictly before that timestamp in one transaction and
prints how many chunks it dropped without decoding, how many it decoded and rewrote, and how many samples went; `--series`
restricts it to one series, and `--dry-run` does the work inside the transaction and rolls it back, so the counts are the
real ones and the file is untouched. The report's last column says which of the two ran, because the counts alone read
the same either way. `drop metrics.sqlite cpu` removes one series and its chunks in a single transaction, which is what retention needs for a
series that is no longer collected; an unknown name is refused rather than silently doing nothing.
Diagnostics go to stderr.

The Python API is available for callers that work with samples directly:

```python
from pathlib import Path

from tsdb.snapshot import load, save
from tsdb.store import Store

store = Store(chunk_samples=64)
store.append("cpu", 1_700_000_000, 0.42)
path = Path("metrics.sqlite")
save(store, path)
assert load(path).query("cpu", 1_700_000_000, 1_700_000_000) == [(1_700_000_000, 0.42)]
```

Saving flushes pending samples and replaces the whole snapshot only after SQLite closes the new file. `load()` keeps
all chunk metadata and compressed payloads in memory, but does not decode the samples. For a read-only window, use
`tsdb.snapshot.query(path, series, start, end)` to avoid loading unrelated payloads, or
`tsdb.snapshot.iter_query(...)` to consume the window chunk by chunk. This is an explicit snapshot,
not a live database: appends are not written until you save, and this is not a concurrent-writer or power-loss guarantee.

## Design notes

**A decoder that invents values is worse than one that refuses.** Every read past the end of the buffer raises, and the
payload carries its own bit length so padding is never mistaken for data.

**The encoder and decoder must agree about the first sample.** They did not, for one commit: the encoder started its XOR
chain from zero while the decoder started from the first value, which corrupted every sample after the first. The test
that caught it round-trips a real series rather than checking a shape.

**The floor is reported, not beaten.** A constant series cannot cost less than two bits per sample in this design. A test
that asserted a smaller number would pass only if the codec were dropping samples.

## Development

```
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && python -m pytest -q
```
