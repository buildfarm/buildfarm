"""Bazel harness for opt-in JMH microbenchmarks."""

load("@rules_java//java:java_binary.bzl", "java_binary")
load("@rules_java//java:java_library.bzl", "java_library")

def java_benchmark(name, srcs, deps):
    """Builds JMH generated code and a runner accepting standard JMH arguments.

    Args:
        name: Name of the runnable benchmark target.
        srcs: Java sources containing JMH benchmarks.
        deps: Dependencies of the benchmark sources.
    """
    java_library(
        name = name + "_lib",
        testonly = True,
        srcs = srcs,
        plugins = ["//tools/benchmark:jmh_generator"],
        tags = ["manual"],
        deps = deps + ["@buildfarm_maven//:org_openjdk_jmh_jmh_core"],
    )

    java_binary(
        name = name,
        testonly = True,
        main_class = "org.openjdk.jmh.Main",
        tags = ["manual"],
        runtime_deps = [
            ":" + name + "_lib",
            "@buildfarm_maven//:org_openjdk_jmh_jmh_core",
        ],
    )
