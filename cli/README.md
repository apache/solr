<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements.  See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License.  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Solr CLI module

`bin/solr` and `bin/solr.bat` are launchers of this module: a Kotlin command line client, built
with [Clikt](https://ajalt.github.io/clikt/), that starts, stops and inspects Solr nodes and talks to
a cluster and its ZooKeeper. It runs in its own JVM with its jars in `lib/cli` of the distribution.

The user-facing reference is generated from the CLI's help into the ref guide
(`solr/solr-ref-guide/modules/deployment-guide/pages/cli/`). Every change that users notice, per
command, is in [CHANGES.md](CHANGES.md).

## Why it replaces the old scripts

Before this module, `bin/solr` was three implementations of one tool:

- `bin/solr` (bash, 1400 lines) and `bin/solr.cmd` (batch, 1300 lines), which started and stopped
  nodes, each with its own parsing, defaults and bugs;
- the Java tools in `solr/core` (`org.apache.solr.cli`, 77 files, commons-cli and picocli), which the
  scripts called for everything else, on the class path of Solr's own server;
- `install_solr_service.sh`, `solr.in.sh` and `solr.in.cmd` for services and settings.

This module is one implementation for Linux, macOS and Windows:

- **One behaviour everywhere.** Options, defaults, exit codes and messages are the same on every
  operating system; macOS behaves like Linux.
- **One settings model.** Every setting has one key (`solr.port`), one environment variable
  (`SOLR_PORT`) and one place in a YAML config file, with profiles. `bin/solr config show` says where
  each value comes from, and `config check` finds typos.
- **Testable.** Commands run in-process against fakes of the operating system, the network and
  ZooKeeper (unit tests), and as the launcher against a real distribution (end-to-end tests). The
  BATS and CATS shell test suites are gone; their cases are end-to-end tests now (see the end of
  CHANGES.md for the two exceptions).
- **Separate from the server.** The CLI no longer loads Solr's server classes; `solr-core` loses its
  CLI dependencies, and the CLI depends only on SolrJ (with its ZooKeeper and streaming modules).
- **Documented from the code.** The ref guide's command pages are generated from the help, and the
  build fails when they differ.

## What is new

Beyond the commands of the old CLI:

| Area | Commands |
| --- | --- |
| Settings | `config show`, `config check`, `config migrate` (from `solr.in.sh`/`solr.in.cmd`), `config schema`, profiles (`--profile`) |
| Operations | `restart --all` (rolling), `upgrade --to <dir>`, `status --watch`, `healthcheck --watch`, `logs [-f]`, `doctor [--bundle]` |
| Security | `auth user add/list/passwd/remove`, `auth role grant/revoke`, `tls create/import-ca/info`, a `secure` example that runs on Windows too |
| Data | `backup create/list/restore/delete` |
| Services | `service install/uninstall` on systemd and, without root, as a launchd agent on macOS |
| ZooKeeper | `zk wait`, used by the Docker image's `wait-for-zookeeper.sh` |
| Usability | `--output json` on several commands, `completion bash/zsh/fish` |

## What changed for users

The full list is in [CHANGES.md](CHANGES.md). The ones most users notice:

- Settings move from `solr.in.sh`/`solr.in.cmd` to a YAML file (`SOLR_CONFIG`); `bin/solr config
  migrate` converts an existing include script. Several variables and properties were renamed so that
  all follow one rule.
- Some commands moved under a group: `snapshot-create` is `snapshot create`, `cluster` is
  `zk cluster`, `start -e <name>` is `start example <name>`, `config -c` is `config collection`.
- `bin/solr.cmd` is gone; Windows uses `bin\solr.bat`. Short flags are reserved for `-c -p -z -s -h`.
- `install_solr_service.sh` is `bin/solr service install <archive>`.

## Reviewing

- `src/jvmMain/kotlin/org/apache/solr/cli/Main.kt` is the command tree; each command is a class in
  `src/commonMain/kotlin/org/apache/solr/cli/commands`.
- The commands reach the operating system only through `platform/PlatformServices.kt` (processes,
  files, ports, users); the unit tests replace it with `FakePlatformServices`.
- Settings are declared once in `settings/SettingKeys.kt`; the config file, environment variables,
  system properties and the generated documentation all derive from it.
- `start/JvmArgsBuilder.kt` builds a node's command line, as the old `bin/solr` did.
- `src/launcher` is a Java 8 main class that checks the Java version before the CLI loads.

## Building and testing

```bash
./gradlew -p cli check                    # unit tests and the ref guide page check
./gradlew -p cli installDist              # the launcher in cli/build/install/solr
./gradlew -p cli generateRefGuidePages    # rewrite the ref guide's command pages
./gradlew -p solr/packaging dev           # a distribution for the end-to-end tests, then:
./gradlew -p cli e2eTest --tests "*ZkE2ETest"
```

To try a command without building the launcher, run `Main.kt` from the IDE with the command as
program arguments and `SOLR_INSTALL_DIR` (or `-Dsolr.install.dir`) set to a Solr distribution, for
example `solr/packaging/build/dev`.
