load(":embedded_java_binary.bzl", "embedded_java_binary")

embedded_java_binary(
    name = "buildfarm-worker",
    jar = "//src/main/java/build/buildfarm:buildfarm-shard-worker_deploy.jar",
    launcher = "worker-launcher.sh",
    target_compatible_with = select({
        "@platforms//os:windows": ["@platforms//:incompatible"],
        "//conditions:default": [],
    }),
    visibility = ["//visibility:public"],
)
