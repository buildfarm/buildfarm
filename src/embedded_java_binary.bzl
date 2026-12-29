"""Packages a deploy jar, default config, and Java runtime in a single executable."""

load("@rules_java//java/common:java_common.bzl", "java_common")

def _embedded_java_binary_impl(ctx):
    runtime = ctx.attr._runtime[java_common.JavaRuntimeInfo]
    if not runtime.files.to_list():
        fail("An embeddable Java runtime is required (use --java_runtime_version=remotejdk_21)")

    executable = ctx.actions.declare_file(ctx.label.name)
    ctx.actions.run_shell(
        inputs = depset([ctx.file.jar, ctx.file.launcher, ctx.file.config], transitive = [runtime.files]),
        outputs = [executable],
        arguments = [executable.path, ctx.file.launcher.path, ctx.file.jar.path, runtime.java_home, ctx.file.config.path],
        command = """
set -eu
package=$(mktemp -d)
trap 'rm -rf "$package"' EXIT
mkdir -p "$package/jre/bin"
cp -L "$4/bin/java" "$package/jre/bin/"
cp -RL "$4/conf" "$4/lib" "$4/legal" "$4/release" "$package/jre/"
cp "$3" "$package/worker.jar"
cp "$5" "$package/worker.yml"
cat "$2" > "$1"
tar -C "$package" -czf "$package/payload.tar.gz" jre worker.jar worker.yml
cat "$package/payload.tar.gz" >> "$1"
chmod +x "$1"
""",
        mnemonic = "PackageBuildfarmWorker",
        # rules_java's runtime files omit the JDK's legal directory. Package it from
        # the same toolchain installation so the redistributed runtime includes its notices.
        execution_requirements = {"no-sandbox": "1", "no-remote": "1"},
    )
    return [DefaultInfo(executable = executable)]

embedded_java_binary = rule(
    implementation = _embedded_java_binary_impl,
    attrs = {
        "config": attr.label(mandatory = True, allow_single_file = [".yml"]),
        "jar": attr.label(mandatory = True, allow_single_file = [".jar"]),
        "launcher": attr.label(mandatory = True, allow_single_file = [".sh"]),
        "_runtime": attr.label(default = "@rules_java//toolchains:current_java_runtime"),
    },
    executable = True,
)
