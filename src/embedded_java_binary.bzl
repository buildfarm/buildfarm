"""Packages a deploy jar and its Bazel Java runtime in a single executable."""

load("@rules_java//java/common:java_common.bzl", "java_common")

def _embedded_java_binary_impl(ctx):
    runtime = ctx.attr._runtime[java_common.JavaRuntimeInfo]
    if not runtime.files.to_list():
        fail("An embeddable Java runtime is required (use --java_runtime_version=remotejdk_21)")

    executable = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.run_shell(
        inputs = depset([ctx.file.jar, ctx.file.launcher], transitive = [runtime.files]),
        outputs = [executable],
        arguments = [executable.path, ctx.file.launcher.path, ctx.file.jar.path, runtime.java_home],
        command = """
set -eu
package=$(mktemp -d)
trap 'rm -rf "$package"' EXIT
mkdir -p "$package/jre/bin"
cp -L "$4/bin/java" "$package/jre/bin/"
cp -RL "$4/conf" "$4/lib" "$4/legal" "$4/release" "$package/jre/"
cp "$3" "$package/worker.jar"
cat "$2" > "$1"
tar -C "$package" -czf "$package/payload.tar.gz" jre worker.jar
cat "$package/payload.tar.gz" >> "$1"
chmod +x "$1"
""",
        mnemonic = "PackageBuildfarmWorker",
    )
    return [DefaultInfo(executable = executable)]

embedded_java_binary = rule(
    implementation = _embedded_java_binary_impl,
    attrs = {
        "jar": attr.label(mandatory = True, allow_single_file = [".jar"]),
        "launcher": attr.label(mandatory = True, allow_single_file = [".sh"]),
        "_runtime": attr.label(default = "@rules_java//toolchains:current_java_runtime"),
    },
    executable = True,
)
