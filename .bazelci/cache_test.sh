#!/bin/bash
# Copyright 2022-2025 The Buildfarm Authors. All rights reserved.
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

# This is a CI integation test for a typical eployment of buildfarm.
# It ensures that the buildfarm services can startup and function as expected given PR changes.
# All of the needed buildfarm services are initialized (redis, server, worker).
# We ensure that the system can build a set of bazel targets.

set -e

# Run redis container
docker run --rm -d --name buildfarm-redis --network host redis:7.2.4 --bind localhost
trap 'docker stop buildfarm-redis >/dev/null || true' EXIT

if [ "${CACHE_EXPECTATIONS:-baseline}" = cdc ]; then
    CDC_ARTIFACTS=$(mktemp -d /tmp/buildfarm-cdc.XXXXXX)
    export CDC_ARTIFACTS
    echo "CDC artifacts: $CDC_ARTIFACTS"
fi

# Build a container for buildfarm services
cp "$(command -v bazel)" bazel
docker build -t buildfarm .

#Start the servies and do a test build
docker run \
    --rm \
    -v /tmp:/tmp \
    --network host  \
    --env CACHE_TEST \
    --env CACHE_EXPECTATIONS \
    --env CDC_ARTIFACTS \
    --env BUILDFARM_CONFIG \
    --env RUN_TEST \
    --env TEST_ARG1 \
    --env TEST_ARG2 \
    --env SHA1_TOOLS_REMOTE \
    buildfarm buildfarm/.bazelci/test_buildfarm_container.sh
