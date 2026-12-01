# Java microbenchmarks

These opt-in [JMH](https://github.com/openjdk/jmh) benchmarks are separate from
production code and timing is not part of the unit-test pass/fail criteria.
Targets are tagged `manual`, so wildcard builds do not build the runners.

## BLAKE3 hasher

List the available benchmarks:

```sh
bazel run //src/benchmark/java/build/buildfarm/common/blake3:blake3_hasher_benchmark -- -l
```

Run the full suite with the annotated warmup, measurement, and fork defaults:

```sh
bazel run -c opt //src/benchmark/java/build/buildfarm/common/blake3:blake3_hasher_benchmark
```

For a quick harness/JNI smoke check (not a useful performance measurement):

```sh
bazel run -c opt //src/benchmark/java/build/buildfarm/common/blake3:blake3_hasher_benchmark -- \
  '.*Blake3HasherBenchmark.*' -p size=64 -wi 0 -i 1 -r 100ms -f 1 -foe true
```

Filter methods, override sizes, measure allocation, and save machine-readable results
using standard JMH options, for example:

```sh
bazel run -c opt //src/benchmark/java/build/buildfarm/common/blake3:blake3_hasher_benchmark -- \
  '.*Blake3HasherBenchmark.byteArray$' -p size=64,1024,1048576 \
  -prof gc -rf json -rff /absolute/path/to/blake3.json
```

Each operation constructs a fresh hasher, hashes `size` bytes, and returns the
final `HashCode` for JMH to consume. Scores are **ns per complete hash**, not per
byte or per primitive. The paths cover a byte array, a nonzero-offset array slice,
4 KiB streaming updates, heap/direct `ByteBuffer`s, individual bytes, and
little-endian longs. All paths hash identical data; trailing bytes for sizes not
divisible by eight are included in the long benchmark. Buffer rewinds are measured,
but input generation, buffer allocation, and JNI loading happen in trial setup.
The zero-byte case exposes construction/finalization overhead.

Run on an otherwise idle machine and compare the same JDK, hardware, and Bazel
compilation mode. `-c opt` matters for the native BLAKE3 implementation. Keep
forks and warmup enabled for real measurements; the full suite takes several minutes.
To derive MiB/s from a score, use `size * 1e9 / (ns_per_op * 1048576)`.

Correctness checks (including repeated buffer reuse and boundary sizes) run with:

```sh
bazel test //src/benchmark/java/build/buildfarm/common/blake3:Blake3HasherBenchmarkTest
```

## Adding benchmarks

Create a package under `src/benchmark/java`, load
`//tools/benchmark:java_benchmark.bzl`, and use `java_benchmark(name, srcs, deps)`.
The macro wires JMH's annotation processor (including generated harness code and
benchmark metadata) into a library and a runnable `org.openjdk.jmh.Main` binary.
Keep dependencies on production targets narrow and grant benchmark visibility only
where needed. Use thread-local state, prepare inputs outside measured methods,
return results (or consume them with a JMH `Blackhole`), and document what an
operation includes. Avoid invocation-level setup for tiny operations.
