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

workspace=${BUILD_WORKSPACE_DIRECTORY:?Run this with bazel run //:docs-preview}
port=${1:-4001}

printf 'Docs preview will be available at http://localhost:%s/buildfarm/\n' "$port"
exec docker run --rm --init \
  --publish "${port}:4000" \
  --mount "type=bind,source=$workspace/_site,target=/site,readonly" \
  --workdir /site \
  --env JEKYLL_ENV=production \
  ruby:3.3-bookworm sh -eu -c '
    # Resolve Linux gems in a disposable copy of the lockfile.
    cp Gemfile Gemfile.lock /tmp/
    cd /tmp
    platform=$(ruby -rrubygems -e '\''puts Gem::Platform.local'\'')
    bundle _2.5.22_ lock --add-platform "$platform"
    bundle _2.5.22_ install

    # Leave the site URL empty so links use the current browser origin.
    printf "url: \"\"\n" > /tmp/preview.yml
    exec bundle _2.5.22_ exec jekyll serve \
      --source /site --config /site/_config.yml,/tmp/preview.yml \
      --host 0.0.0.0 --port 4000 --destination /tmp/buildfarm-docs --disable-disk-cache
  '
