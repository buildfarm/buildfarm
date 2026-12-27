#!/bin/sh
# Copyright 2026 The Buildfarm Authors. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -eu

payload_line=$(awk '/^# BUILD_FARM_PAYLOAD$/ { print NR + 1; exit }' "$0")
install=$(mktemp -d "${TMPDIR:-/tmp}/buildfarm-worker.XXXXXXXX")
trap 'rm -rf "$install"' EXIT
trap 'exit 143' INT TERM HUP
tail -n +"$payload_line" "$0" | tar -xzf - -C "$install"

# Forward termination to the JVM so the worker can run its shutdown hooks.
"$install/jre/bin/java" "-Dbuildfarm.worker.defaultConfig=$install/worker.yml" \
  -jar "$install/worker.jar" "$@" &
worker=$!
trap 'kill -TERM "$worker" 2>/dev/null || true' INT TERM HUP
status=0
while :; do
  wait "$worker" && status=0 || status=$?
  if ! kill -0 "$worker" 2>/dev/null; then
    exit "$status"
  fi
done
# BUILD_FARM_PAYLOAD
