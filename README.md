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

## The measurement

```
series: 1000 samples, 15-second grid, constant value
bits per sample: 2.17      (naive: 128)
```

And a window query whose cost follows the window rather than the series:

```
series length      chunks   window query   chunks decoded
1,000 samples          8      0.326 ms            1
100,000 samples      782      0.356 ms            1

decoding all 100,000 samples: 233.9 ms
```

A 1,500-second window costs the same on a hundred thousand samples as on a thousand - one chunk - against 234 ms to
decode the series outright. The test asserts the decode count rather than the clock, because a timing assertion is a
flaky test that gets deleted the first time it fails on a busy runner.

### Sealing on time as well as on count

A bursty series - quiet for a while, then busy - produces chunks that span minutes each if they are sealed on sample
count alone, and a query that touches one sample of such a chunk pays for all of them. Sealing on a maximum span fixes
that, at a price:

| sealing | chunks | storage | window query | samples decoded |
| --- | --- | --- | --- | --- |
| 128 samples | 40 | 8.89 bits/sample | 0.302 ms | 128 |
| 128 samples or 600 s | 230 | 17.50 bits/sample | 0.081 ms | 22 |

Nearly four times faster window queries for twice the storage, on a 5,000-sample bursty series. Neither is the right
default for every workload, so `max_span` is a parameter and both numbers are in this table rather than in a claim.

A constant series costs the codec's floor - one bit for the zero delta-of-delta, one for the unchanged value - plus the
header amortised over the series. A slowly changing gauge costs a few bits more. The tests assert the round trip exactly,
including infinities, negative zero and denormals, and assert that a truncated payload raises rather than inventing
values.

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
