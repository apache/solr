#!/bin/bash
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Waits until ZooKeeper serves: until one of its servers is the leader or a
# standalone server. Every address the name resolves to is asked, so a headless
# Kubernetes service works. Use it in a Kubernetes init container to delay Solr
# pods until the ZooKeeper service has settled down, or run it in the Solr
# container before exec'ing Solr. 'solr zk wait' does the work.

set -euo pipefail

SCRIPT="$0"

if [[ "${VERBOSE:-}" == "yes" ]]; then
  set -x
fi

function usage {
  echo "$1"
  echo "Usage: $SCRIPT [--max-attempts count] [--wait-seconds seconds] zookeeper-service-name"
  exit 1
}

max_attempts=120
wait_seconds=2

while (( $# > 0 )); do
  case "$1" in
   --help)
     cat <<EOM
Usage: $SCRIPT [options] zookeeper-service-name

Options:
  --max-attempts count: number of attempts to check ZooKeeper is up. Default: $max_attempts
  --wait-seconds seconds: number of seconds to wait between attempts. Default: $wait_seconds

The name is a ZooKeeper connection string such as zk-headless or zk1:2181,zk2:2181;
SOLR_ZK_HOST, or else solr-zookeeper-headless, by default.
EOM
     exit 0
     ;;
   --max-attempts)
     max_attempts="$2";
     shift 2;
     ;;
   --wait-seconds)
     wait_seconds="$2";
     shift 2;
     ;;
   *)
    if [ -n "${lookup_arg:-}" ]; then
      usage "Cannot specify multiple zookeeper service names"
    fi
    lookup_arg=$1;
    shift;
    ;;
  esac
done

grep -q -E '^[0-9]+$' <<<"$max_attempts" || usage "--max-attempts $max_attempts: not a number"
if (( max_attempts == 0 )); then
  echo "The --max-attempts argument should be >0"
  exit 1
fi
grep -q -E '^[0-9]+$' <<<"$wait_seconds" || usage "--wait-seconds $wait_seconds: not a number"

lookup_arg="${lookup_arg:-${SOLR_ZK_HOST:-solr-zookeeper-headless}}"

echo "Looking up '$lookup_arg'"
exec solr zk wait -z "$lookup_arg" --max-wait "$(( max_attempts * wait_seconds ))" --interval "$wait_seconds" --verbose
