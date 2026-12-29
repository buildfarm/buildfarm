---
layout: default
title: Single-machine Redis setup
parent: Quick Start
---

# Single-machine Redis setup

Run Redis, a Buildfarm server, and a Buildfarm worker on one Linux host to try the Redis-backed deployment. Bazel connects to the server on port `8980`; the server coordinates with the worker, which serves CAS traffic on port `8981`. Both Buildfarm processes use Redis on port `6379` as their backplane.

## Start the three processes

1. Install Redis with your system's package manager. In a terminal, run a local instance bound to loopback. Use a dedicated directory to keep this instance's data separate from other Redis installations:

   ```sh
   mkdir -p "$HOME/.local/state/buildfarm-redis"
   redis-server --bind 127.0.0.1 --port 6379 \
     --dir "$HOME/.local/state/buildfarm-redis" --appendonly yes
   ```

   From another terminal, `redis-cli -h 127.0.0.1 -p 6379 ping` should return `PONG`. If you choose another port, update `redisUri` in `examples/backplane.yml` or pass `--redis_uri` to both Buildfarm processes.

2. From the Buildfarm checkout, start the server in its own terminal:

   ```sh
   bazel run //src/main/java/build/buildfarm:buildfarm-server -- \
     "$PWD/examples/config.minimal.yml"
   ```

3. From the same checkout in another terminal, start the worker. Give its metrics endpoint a separate port from the server's:

   ```sh
   bazel run //src/main/java/build/buildfarm:buildfarm-shard-worker -- \
     --prometheus_port=9091 "$PWD/examples/config.minimal.yml"
   ```

   The example config uses `localhost:8981` for the worker. For a complete execution test, the worker host must have the tools used by the build actions.

## Use the endpoint

Use your own workspace or the [Quick Start example]({% link docs/quick_start.md %}#3-run-a-build-against-the-worker). For remote execution, run:

```sh
bazel --output_base="$(mktemp -d)" build \
  --remote_executor=grpc://localhost:8980 \
  --spawn_strategy=remote --noremote_local_fallback \
  --noremote_accept_cached :hello
```

For remote caching only, use `--remote_cache=grpc://localhost:8980` and omit the execution options. To check for cache hits, build again from a fresh output base with cache reads enabled. There is no need to clear Redis or delete the worker's CAS to force execution; `--noremote_accept_cached` bypasses cache reads for that build.

To stop the setup, stop the worker and server with Ctrl-C, then stop the Redis process. Preserve Redis's data directory and the worker's configured `root` if you want to keep cached data.

## Container alternative

On a Linux host with Docker, the Buildfarm checkout includes a script that starts all three containers. Run it from the checkout root:

```sh
./examples/bf-run start
```

The Bazel endpoint is again `grpc://localhost:8980`. Use `./examples/bf-run stop` to stop and remove the containers.
