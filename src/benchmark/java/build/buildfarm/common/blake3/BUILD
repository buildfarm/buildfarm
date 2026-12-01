load("@rules_java//java:java_test.bzl", "java_test")
load("//tools/benchmark:java_benchmark.bzl", "java_benchmark")

java_benchmark(
    name = "blake3_hasher_benchmark",
    srcs = ["Blake3HasherBenchmark.java"],
    deps = [
        "//src/main/java/build/buildfarm/common/blake3",
        "@buildfarm_maven//:com_google_guava_guava",
    ],
)

java_test(
    name = "Blake3HasherBenchmarkTest",
    srcs = ["Blake3HasherBenchmarkTest.java"],
    test_class = "build.buildfarm.common.blake3.Blake3HasherBenchmarkTest",
    deps = [
        ":blake3_hasher_benchmark_lib",
        "//src/main/java/build/buildfarm/common/blake3",
        "@buildfarm_maven//:com_google_guava_guava",
        "@buildfarm_maven//:junit_junit",
    ],
)
