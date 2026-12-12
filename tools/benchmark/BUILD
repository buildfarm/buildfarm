load("@rules_java//java:java_plugin.bzl", "java_plugin")

java_plugin(
    name = "jmh_generator",
    testonly = True,
    processor_class = "org.openjdk.jmh.generators.BenchmarkProcessor",
    visibility = ["//src/benchmark:__subpackages__"],
    deps = ["@buildfarm_maven//:org_openjdk_jmh_jmh_generator_annprocess"],
)
