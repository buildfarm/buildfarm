---
layout: default
title: Quick Start
nav_order: 3
has_children: true
---

# Quick Start

Run a Bazel build through Buildfarm on one Linux x86-64 machine. You’ll need Bazel and a C++ compiler. The standalone worker includes Java and its configuration.

## 1. Download the worker

Download `buildfarm-worker-linux-x86_64` from the [Buildfarm releases page](https://github.com/buildfarm/buildfarm/releases).

## 2. Run the worker

```sh
chmod +x buildfarm-worker-linux-x86_64
./buildfarm-worker-linux-x86_64
```

Leave it running in this terminal. It listens at `localhost:8981`.

## 3. Run a build against the worker

In a second terminal, create an empty directory with these three files:

`MODULE.bazel`:

```python
module(name = "hello_buildfarm")
bazel_dep(name = "rules_cc", version = "0.2.18")
```

`BUILD.bazel`:

```python
load("@rules_cc//cc:cc_binary.bzl", "cc_binary")

cc_binary(name = "hello", srcs = ["hello.cc"])
```

`hello.cc`:

```cpp
#include <iostream>

int main() {
  std::cout << "Hello, Buildfarm!\n";
}
```

Run this from that directory:

```sh
bazel build --remote_executor=grpc://localhost:8981 :hello
```

On a fresh cache, Bazel reports two `remote` actions: compiling `hello.cc` and linking `hello`. The executable lands at `bazel-bin/hello`.

## What ran where?

![Bazel schedules a compile action and then a link action. The standalone worker checks the action cache, runs each missing action using CAS inputs, and stores the result and output blobs. Bazel downloads the finished executable.]({% link assets/images/standalone-build.svg %})

Bazel analyzes the target locally and sends the worker individual **actions**: commands with declared inputs and outputs. The linker action consumes the compiler’s object file, which is already in the worker’s **content-addressable storage (CAS)**. The **Action Cache** records which output digests each action produced; CAS stores the bytes. Bazel downloads the finished executable into its output tree.

## Prove the cache survives a restart

1. Stop the worker with Ctrl-C, then run `./buildfarm-worker-linux-x86_64` again. Leave `~/.local/state/buildfarm` in place; it holds the Action Cache and CAS.
2. In the Bazel workspace, clear Bazel’s local outputs and repeat the same build:

   ```sh
   bazel clean
   bazel build --remote_executor=grpc://localhost:8981 :hello
   ```

The summary should now show two `remote cache hit` results. Bazel had no local outputs to reuse, so it obtained the cached results and their outputs from the restarted worker without rerunning the compile or link commands.
