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

## Limitations of the old CLI

What reviewers who do not know the removed code should know about it (Solr 10 and `main` before this
module):

- **Three implementations to keep in step.** `bin/solr` (bash, 1400 lines) and `bin/solr.cmd` (batch,
  1300 lines) each parsed options, read settings, and started, found and stopped nodes on their own.
  Everything else ran as one of 77 Java tools in `solr-core`, started by `run_tool` with the whole
  server on the class path (`lib`, `WEB-INF/lib`, `server/lib`, `server/lib/ext`).
- **Settings were scripts.** `solr.in.sh` was sourced (`. "$SOLR_INCLUDE"`) and `solr.in.cmd` was
  `CALL`ed: code rather than data, a different file per OS, nothing validated, and no way to see
  which value a node actually got or where it came from.
- **Platform gaps.** The `secure` example refused to run on Windows ("requires Unix or macOS") and
  built its key stores with `keytool -storepass <password>` and `openssl`, so the password was
  visible in the process list. `install_solr_service.sh` was Linux only, picked `adduser` options by
  matching the distribution's name (Debian, Red Hat, ...), and had no uninstall; macOS had no service
  at all.
- **Finding nodes was fragile.** `bin/solr` found nodes with `ps auxww | grep start.jar`, the Java
  tools read the command line through the JDK, which gives up beyond 4096 bytes on Linux (fixed late,
  in #5466), and Windows needed WMI through JNA. `stop` fell back to `kill -9`.
- **Failures that looked like success.** `snapshot`, `export` and the `package` commands printed an
  error and exited with 0, so scripts could not rely on exit codes.
- **Defaults and checks.** `auth enable` left `blockUnknown` false, so requests without credentials
  still went through. A failed `create` could overwrite the configset of an existing collection,
  deploying a package replaced the whole `PKG_VERSIONS` paramset, and `post --mode web` followed links
  to other hosts.
- **Tests covered the scripts, not the platforms.** The BATS and CATS shell suites started real nodes
  on Linux (bash) and Windows (`cmd.exe`) only; macOS was not tested, and the Java tools had their own
  unit tests in `solr-core`.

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

## What is improved

Commands that exist in both CLIs behave better. Each point has its entry in [CHANGES.md](CHANGES.md).

- **Exit codes that scripts can trust.** `snapshot`, `export`, `post`, `postlogs` and the `package`
  commands used to print a failure and still exit with 0; they exit with 1 now. Invalid settings and
  a broken config file end with one `Error:` line instead of a stack trace.
- **Finding and stopping nodes.** Only processes that name a Solr port count as nodes, so
  `stop --all` leaves other Jetty applications alone. On Linux the command line is read from `/proc`,
  so a node with a long command line is still found (the JDK stops at 4096 bytes). A node whose
  process is hidden, as on Windows, is stopped through its stop port. `start` in the foreground stops
  the node when the CLI gets `SIGTERM` or Ctrl+C, and refuses a port that anything listens on.
- **Clearer diagnosis.** `status` tells a node that wants credentials or fails the TLS handshake apart
  from one that is not running. An unreachable ZooKeeper fails after `--timeout` instead of retrying
  forever. On a Java older than 21, `bin/solr` says which Java it needs.
- **Safer defaults.** `auth enable` blocks unknown users by default, refuses empty passwords and a
  password equal to the user name, and never prints credentials. It asks for a missing password at a
  terminal, warns about one on the command line, and writes `basicAuth.conf` readable by its owner
  only. The `secure` example keeps passwords off every command line.
- **Untrusted input is checked.** `post --mode web` stays on the start host, follows `robots.txt` as
  RFC 9309 does, and never follows a redirect from https to http. Package repositories are HTTP(S)
  only, size-limited and read without the cluster's credentials. `service install` extracts the
  archive itself and refuses entries outside its target, links and special files, and checks the
  names that go into the unit file.
- **No silent damage.** `create` checks that the collection does not exist before it uploads a
  configset, so a failed `create` no longer overwrites the configset of an existing collection.
  Deploying a package keeps the versions of the other packages, `export` removes a partial file, and
  a `post` dry run no longer commits.
- **One behaviour on every OS.** The `secure` example runs on Windows too, and `service install` on
  macOS. Options, exit codes and messages are the same everywhere, without the quirks of shell and
  batch scripts around `CDPATH`, symbolic links of `bin/solr` or Windows' 8191-character command
  line.
- **Tested.** The commands have unit tests against fakes of the operating system, HTTP and ZooKeeper,
  and end-to-end tests through the launcher against a real distribution on Linux, macOS and Windows.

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
