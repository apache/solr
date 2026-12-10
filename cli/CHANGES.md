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

# Changes

## Changes between Legacy and New CLI

- `bin/solr` and `bin/solr.bat` are generated launchers of the CLI, which runs on its own JVM with
  its jars in `lib/cli`; `bin/solr.cmd` is gone, Windows uses `bin\solr.bat`
- On a Java older than 21, `bin/solr` says which Java it needs and exits with 1, instead of failing
  with a class version error
- `bin/solr snapshot-create` is now `bin/solr snapshot create`
- `bin/solr snapshot-delete` is now `bin/solr snapshot delete`
- `bin/solr snapshot-describe` is now `bin/solr snapshot describe`
- `bin/solr snapshot-list` is now `bin/solr snapshot list`
- `bin/solr snapshot-export` is now `bin/solr snapshot export`
- `bin/solr cluster` is now `bin/solr zk cluster`
- `bin/solr start -e *` (`--example`) is now `bin/solr start example *`
- `bin/solr -v` and `bin/solr -V` are only `bin/solr --version` (`-v` is `--verbose` on commands)
- The hidden `zk-tool-help` command with `--print-long-zk-usage` and `--print-zk-subcommand-usage`
  is gone; `bin/solr zk` and `bin/solr zk <command> --help` print the help
- `bin/solr` without a command, and a command group without its subcommand (`zk`, `snapshot`,
  `package`, `auth`, `service`), print the help and exit 2; `--help` exits 0 (SOLR-18649, SOLR-18654)
- `--jettyconfig` is now `--jetty-config`
- `solr.ulimit.checks` is now `solr.ulimit.checks.enabled`
- `SOLR_TIP` is now `SOLR_INSTALL_DIR`
- `-DdisableAdminUI` is now `solr.admin.enabled`
- Environment variable `STOP_KEY` is now `SOLR_STOP_KEY`
- System property `STOP.KEY` is now `solr.stop.key`
- Default stop key is now `SolrRocks` (previously `solrrocks`)
- Environment variable `STOP_PORT` is now `SOLR_STOP_PORT`
- System property `STOP.PORT` is now `solr.stop.port`
- Environment variable `ZK_CREATE_CHROOT` is now `SOLR_ZK_CREATE_CHROOT`
- Environment variable `ENABLE_REMOTE_JMX_OPTS` is now `SOLR_JMX_ENABLED`
- System property `solr.jetty.inetaccess.includes` is now `solr.security.acl.allow`
- System property `solr.jetty.inetaccess.excludes` is now `solr.security.acl.deny`
- Environment variable `GC_LOG_OPTS` is now `SOLR_GC_LOG_OPTS`
- System property `solr.placementplugin.default` is now `solr.plugins.placement`
  - value is still mapped on start via CLI to old property for compatibility
- System property `solr.enableRemoteStreaming` is now `solr.features.remoteStreaming.enabled` and
  `solr.features.remoteStreaming.mode`
  - value is still mapped on start via CLI to old property for compatibility
- System property `solr.enableStreamBody` is now `solr.features.streamBody.enabled`
  - value is still mapped on start via CLI to old property for compatibility
- System property `solr.port` is now `solr.port.bind` in favor to `solr.port.advertise`
- Value of environment variable `SOLR_JAVA_STACK_SIZE` is now value of `-Xss`, like `256k`
- Setting `SOLR_SSL_KEY_STORE` is not automatically enabling SSL
- Environment variable `SOLR_SSL_NEED_CLIENT_AUTH` is now `SOLR_SSL_CLIENT_NEED_AUTH`
- System property `solr.jetty.ssl.needClientAuth` is now `solr.ssl.client.needAuth`
  - value is still mapped on start via CLI to old property for compatibility
- Environment variable `SOLR_HEAP_DUMP` is now `SOLR_HEAP_DUMP_ENABLED` in favor to `SOLR_HEAP_DUMP_DIR`
- Heap dump must now be explicitly enabled via `SOLR_HEAP_DUMP_ENABLED`
  - Setting `SOLR_HEAP_DUMP_DIR` will not add additional properties if heap dump not enabled
- System property `solr.httpclient.builder.factory` is now `solr.auth.client.builder`
  - value is still mapped on start via CLI to old property for compatibility

## Setting names

Every setting has one canonical key (`solr.ssl.key-store`). Its environment variable is the key
upper-cased with `.` and `-` replaced by `_` (`SOLR_SSL_KEY_STORE`); boolean settings end in
`.enabled`/`_ENABLED`. Values resolve in the order flag, environment variable, config file
(YAML), default. The key registry is `SettingKeys`; all keys are listed there.

Changes compared to the legacy `solr.in.sh` variables and to earlier drafts of this module:

- `ZK_HOST` is now `SOLR_ZK_HOST`
- `ZK_CLIENT_TIMEOUT` is now `SOLR_ZK_CLIENT_TIMEOUT`
- `SOLR_ZK_CREATE_CHROOT` is now `SOLR_ZK_CREATE_CHROOT_ENABLED`
- `SOLR_WAIT_FOR_ZK` and `SOLR_CLOUD_WAIT_FOR_ZK_SECONDS` are gone: since SOLR-18630 a node waits
  `SOLR_ZK_CLIENT_TIMEOUT` (`solr.zk.client-timeout`, 30000 ms by default) for ZooKeeper at startup
- `SOLR_DELETE_UNKNOWN_CORES` is now `SOLR_CORES_DELETE_UNKNOWN_ENABLED`
- `SOLR_SOLRXML_REQUIRED` is now `SOLR_SOLR_XML_REQUIRED_ENABLED`
- `SOLR_JETTY_HOST` / `SOLR_HOST_BIND` are now `SOLR_BIND_HOST`
- `SOLR_PORT_ADVERTISE` is now `SOLR_ADVERTISE_PORT`; `SOLR_HOST_ADVERTISE` is now `SOLR_ADVERTISE_HOST`
- `SOLR_SSL_RELOAD` is now `SOLR_SSL_RELOAD_ENABLED`
- `SOLR_SSL_CHECK_PEER_NAME` is now `SOLR_SSL_CHECK_PEER_NAME_ENABLED`
- `SOLR_SSL_CLIENT_NEED_AUTH` is now `SOLR_SSL_CLIENT_NEED_AUTH_ENABLED` (legacy `SOLR_SSL_NEED_CLIENT_AUTH`)
- `SOLR_SSL_CLIENT_WANT_AUTH` is now `SOLR_SSL_CLIENT_WANT_AUTH_ENABLED`
- `SOLR_SSL_CLIENT_HOSTNAME_VERIFICATION` is now `SOLR_SSL_CLIENT_HOSTNAME_VERIFICATION_ENABLED`
- `SOLR_PLUGIN_PLACEMENT_ENABLED` is now `SOLR_PLUGINS_PLACEMENT_ENABLED`
- `SOLR_FEATURE_REMOTESTREAMING_ENABLED` is now `SOLR_FEATURES_REMOTE_STREAMING_ENABLED`
- `SOLR_FEATURE_STREAMBODY_ENABLED` is now `SOLR_FEATURES_STREAM_BODY_ENABLED`
- `SOLR_ACL_ALLOW_LIST` / `SOLR_ACL_DENY_LIST` are now `SOLR_SECURITY_ACLS_ALLOW` / `SOLR_SECURITY_ACLS_DENY`
- `SOLR_JAVA_MEM` is now `SOLR_JAVA_MEMORY`
- `SOLR_STOP_WAIT` and `SOLR_START_WAIT` are seconds (the draft used milliseconds)
- `LOG4J_PROPS` is now `SOLR_LOG4J_PROPS`
- `SOLR_ZOOKEEPER_EMBEDDED_HOST` is now `SOLR_ZK_EMBEDDED_HOST`
- `SOLR_INCLUDE` (a `solr.in.sh`/`solr.in.cmd` script) is replaced by `SOLR_CONFIG` (a YAML file)
- The Docker image reads `SOLR_PORT` instead of `SOLR_PORT_LISTEN`, and its settings file is
  `/etc/default/solr.yaml` instead of `/etc/default/solr.in.sh`
- The Docker image's `wait-for-solr.sh` and `wait-for-zookeeper.sh` keep their options and run
  `solr assert --started` and `solr zk wait`; `start-local-solr` and `solr-create` rely on `solr
  start` and `solr create` for their checks
- `solr.port` stays `SOLR_PORT` (the instance the CLI operates on); the JVM system property
  `solr.port.bind` is derived from it when starting Solr
- The config file accepts camelCase keys and normalizes them to kebab-case
- `SOLR_TOOL_OPTS` and `JAVA_OPTS` go to the JVM of the CLI; `SOLR_OPTS` only to the nodes
- An item of a list in the config file stays one value, spaces and all; in an environment variable a
  list is separated by whitespace
- The CLI's HTTPS client trusts the certificates of `SOLR_SSL_CLIENT_TRUST_STORE`, else those of
  `SOLR_SSL_TRUST_STORE`, and presents the certificate of `SOLR_SSL_CLIENT_KEY_STORE`, else of
  `SOLR_SSL_KEY_STORE`, with the passwords and types of the store it uses, as `bin/solr` did
- A setting with an invalid value and a config file that is not valid YAML are reported as
  `Error: ...` with exit code 1, without a stack trace

## `start` and `restart`

- `-D<name>=<value>` passes a system property to Solr, as `bin/solr` did (an exception to the
  reserved short flags)
- Solr gets the environment of the CLI, so variables such as `SOLR_MODULES` reach the node
- `start` refuses a port that anything listens on, not only another Solr
- `restart` stops the node on the port and starts it again with the options of `start`
- `stop -p` without a node to stop exits with 1, as `bin/solr` did; `stop --all` without any exits
  with 0
- `stop -p` stops a node whose process it cannot see (no PID file, and the arguments of processes
  hidden, as on Windows) through its stop port when the port answers as Solr; the stop key goes
  nowhere else
- `start` in the foreground stops the node when the CLI is ended by a signal (`SIGTERM`, Ctrl+C)
- Discovery only takes a process for a Solr node if it names its port with `-Dsolr.port.listen`, so
  `stop --all` leaves other Jetty applications alone
- On Linux the command line of a process is read from `/proc/<pid>/cmdline`, so a node whose command
  line is longer than the 4096 bytes the JDK reads is still found (the fix of #5466 for the Java tools)

## `start example`

- `bin/solr start -e <name>` is now `bin/solr start example <name>`; the options of `start` (`-p`, `-m`,
  `--jvm-opts`, `--solr-home`, `-z`, `--user-managed`, ...) follow the example name
- `-y` is no longer a short form of `--no-prompt` (short flags are reserved for `-c -p -z -s -h`)
- `--url-scheme` is gone: the scheme follows `solr.ssl.enabled`
- `--script` is gone: nodes are started by the CLI itself, not through `bin/solr`
- Each node of the cloud example logs to `<node>/logs`, also when `SOLR_LOGS_DIR` is set, so that
  nodes on one machine never share a `solr.log`
- The examples do not check user limits (ulimit), as before
- The `secure` example sets its nodes up in their final configuration at once: HTTPS, basic
  authentication and ZooKeeper digest ACLs from the first start, instead of replaying the tutorial
  with restarts, `curl` and `openssl`. It runs on Windows too, writes its settings to
  `<solr-home>/tls/solr.yaml` (use it with `SOLR_CONFIG` or `--config`) instead of `solr.in.sh`,
  keeps the passwords off every command line, and stops only its own earlier nodes, not every Solr
  of the machine. It refuses to reset a `--solr-home` that holds anything it did not create
- The techproducts documents are posted as their bytes, so `gb18030-example.xml` keeps its encoding

## `status`, `assert`, `config`, `api`, `version`

- `assert --exitcode` is now `assert --exit-code`
- `status --max-wait-secs` waits for the Solr at `--solr-url` as before, and also for each local node
  that `status` or `status -p` finds
- URLs with or without the `/solr` context root are accepted everywhere, without the legacy
  deprecation warning
- Local URLs, as printed by `status --short` or assumed by `config`, use `127.0.0.1`
- `config -a` is only `config --action` (short flags are reserved for `-c -p -z -s -h`)
- Errors start with `Error:` instead of `ERROR:`
- `status` reports a node that wants credentials, refuses the user or fails the TLS handshake as
  such, instead of as not running

## `create` and `delete`

- `create -sh`, `-rf`, `-d` and `-n` are only `--shards`, `--replication-factor`, `--conf-dir` and
  `--conf-name` (short flags are reserved for `-c -p -z -s -h`)
- `create` refuses names that Solr would refuse (anything but letters, digits, `.`, `_`, `-`, or a
  leading `-`) before it copies any configuration
- `create` checks that a collection does not exist before it uploads the configset, so a failed
  `create` no longer overwrites the configset of an existing collection
- `delete -f`/`--force`, a no-op since 11.0, is gone
- `delete` of a core says `Deleted core '<name>'` when done
- At a terminal, `delete` asks before it deletes, as do `snapshot delete`, `zk rm --recursive` and
  `auth disable`; `--yes` skips the question, and nothing is asked when input or output is no terminal

## `healthcheck`

- The report has the same fields as before; it is indented with a space after each colon
- Without `--solr-url` the local Solr is assumed, and said so on stderr as for `create` and `config`

## `zk` and the connection options

- `zk upconfig` and `zk downconfig` are now `zk upload` and `zk download`; their `-n` and `-d` are
  only `--conf-name` and `--conf-dir` (short flags are reserved for `-c -p -z -s -h`)
- `zk updateacls` takes the znode to update, as `zk updateacls /configs`
- `cluster` is now `zk cluster`, and like the other `zk` commands it finds ZooKeeper through
  `--solr-url` or the local Solr when `--zk-host` is not given
- `create`, `delete`, `config`, `healthcheck` and every `zk` command take the same connection
  options: `-z`/`--zk-host`, `-s`/`--solr-url` or `--solr-connection` (a Solr URL or a ZooKeeper
  connection string); giving more than one is a usage error
- Without connection options, `solr.zk.host` (`SOLR_ZK_HOST`) is used, then `solr.url`
  (`SOLR_URL`), then the local Solr; given a ZooKeeper, the HTTP commands talk to a live node of it
- An unreachable ZooKeeper ends the command with an error after `--timeout` instead of retrying
- `SOLR_ZK_CREDS_AND_ACLS` (`solr.zk.creds-and-acls`) goes to the CLI's ZooKeeper client, as
  before, and now to SolrCloud nodes too, which needed it added to `SOLR_OPTS`; the CLI reads the
  providers and digest accounts (`zkDigestUsername`, `zkDigestCredentialsFile`, ...) from its value,
  not from system properties. Digest accounts given as options reach a node in an owner-only
  `zk-digest-credentials.properties` in its Solr home, not on its command line

## `snapshot`

- The `snapshot` commands use the v2 snapshots and backups APIs
- A failed `snapshot` command ends with exit code 1 and an `Error:` line, where the Java tools
  printed the failure and exited with 0
- `snapshot describe` of an unknown snapshot is an error instead of printing nothing
- `snapshot delete` of a snapshot the collection does not have prints that there is nothing to
  delete and exits 0, as the Java tool does since SOLR-17731
- `snapshot describe` prints the time of creation in the RFC 1123 format, such as
  `Sun, 7 Dec 2025 10:00:00 GMT`, in English rather than the default locale
- `snapshot export --snapshot-name` is still refused, as since 11.0, and is no longer listed in the help

## `post`

- `post -o`, `-d`, `-t` and `-ft` are only `--optimize`, `--delay`, `--type` and `--file-types`
  (short flags are reserved for `-c -p -z -s -h`); `-r` stays for `--recursive`
- `post --filetypes` is now `post --file-types`
- `post` takes the shared connection options, `-z` and `--solr-connection` included
- `post` ends with exit code 1 when Solr refused any of the posts; the refused files are still
  reported one by one, and the others are posted
- A dry run no longer commits
- Files and directories whose names start with `.` are hidden on every platform; the Windows hidden
  attribute is not looked at
- `post --mode web` follows only links to the same host, as its help always said; the Java tool
  followed the links to other hosts. It reads `robots.txt` from the host and port of the page, and
  no longer asks for compressed pages
- `post --mode web` finds the links of a page in the JSON answer of Solr's extracting handler
  (`extractOnly=true&wt=json`)
- `post --mode web` follows a redirect only to the same host, never from https to http, at most 5
  in a row, and checks its target against `robots.txt`; requests time out after `solr.http.timeout`,
  and pages over 50 MiB are skipped
- `post --mode web` reads `robots.txt` as RFC 9309 does: it follows redirects on the same host, a
  missing file allows everything, and a server error or an unreachable host disallows everything

## `postlogs`

- `postlogs --rootdir` is now `postlogs --root-dir`
- `postlogs` takes the shared connection options, `-z` and `--solr-connection` included
- `postlogs` ends with exit code 1 when Solr refused a batch or the commit; the other batches are
  still sent
- A record with fields that cannot be read is still indexed with the fields that can, where the Java
  tool skipped it with "Error reading log record"
- Log files are read as UTF-8, not in the platform's default charset
- Files below the root directory are read in name order
- Collection, shard, replica and core are read only from a line's MDC block, and the record type
  no longer matches text inside the logged request parameters
- The lines of `stack_t` are HTML-escaped, as the field is rendered as HTML
- A parameter with a malformed `%` escape keeps its raw value instead of stopping the run

## `export`

- `export` takes the shared connection options, `-z` and `--solr-connection` included
- `export` ends with exit code 1 when a shard cannot be read, and removes the partial file; the Java
  tool removed it but exited 0
- `export --limit` stops reading the shards once enough documents are written; `0` and values below
  `-1` are refused
- The JSON formats leave out `_root_` as well as `_version_`, as JavaBin always did
- JavaBin holds JSON integers as longs and other numbers as doubles, and dates as strings; Solr
  converts them to the types of their fields when the file is posted back
- A replica whose `base_url` is not on its node is not asked, as the request carries the credentials
- The output file has a format's ending only when its name ends with one, optionally before `.gz`,
  rather than when the ending occurs anywhere in it

## `stream`

- `stream` takes the shared connection options; remote execution posts the expression to the
  collection's `/stream` handler and reads the whole answer before printing it
- Expression files are read as UTF-8, not in the platform's default charset
- `stream --execution local` stops when Solr refuses the credentials, instead of going on without
  ZooKeeper; without SolrCloud, or without a reachable Solr, it runs against the Solr URL
- Local `cat()` and `stdin()` are the CLI's own; `cat()` reads `.gz` files decompressed and skips
  symbolic links, as Solr's does

## `package`

- Each `package` subcommand takes the shared connection options (`-s`, `-z`, `--solr-connection`)
- `-y` is no longer a short form of `--no-prompt` (short flags are reserved for `-c -p -z -s -h`);
  without `--no-prompt` only `y` or `yes` runs a setup command, and no answer (end of input) skips it
- `deploy`, `undeploy`, `install` and `uninstall` exit with 1 when they fail, also when nothing was
  deployed or undeployed (the Java tool printed the error and exited with 0)
- `list-installed` and `list-deployed` print `name:version` instead of each package's JSON
- Repositories are read over HTTP(S) only (no `ftp`), without the cluster's credentials; redirects
  from https to http are not followed; a repository file over 100 MiB is refused
- `add-repo` refuses a repository name that is taken or is not a plain file name (it becomes the key
  file `<name>.der`); `add-key` refuses such key file names too
- Package names and versions are letters, digits, `.`, `_` and `-`; plugin setup, uninstall and
  verify paths must start with `/`, so they stay on the Solr node
- Deploying keeps the other packages' versions in the collection's `PKG_VERSIONS` paramset, and
  undeploying sets only this package's to `null` (the Java tool replaced the whole paramset)
- The `version-constraint` of a manifest is checked against the version of the Solr connected to,
  as npm-style ranges (`>=9.0.0`, `9.x`, `~`, `^`, `1.0 - 2.0`, `||`)
- Verify conditions are JSON paths of names and indexes (`$['config'].['requestHandler']...`,
  `$.a.b[0]`); filters and deep scans are refused

## `auth`

- `auth enable --type basicAuth` is now `--type basic`, the default; `--prompt` is a flag instead of
  taking `true` or `false`, and `--block-unknown` must be `true` or `false`; it is `true` by default,
  so requests without credentials are refused, where `bin/solr` left it `false`
- `auth enable --update-include-file-only` and `auth disable --update-include-file-only` are now
  `--config-only`; `--solr-include-file` is gone: the CLI's config file (`--config`, `SOLR_CONFIG`)
  takes the place of `solr.in.sh`/`solr.in.cmd`, and gets `solr.auth.type` and
  `solr.auth.client-config`, with earlier auth values, `solr.credentials` included, commented out.
  Without a config file, `auth enable` prints what to set
- `solr.auth.client-config` (`SOLR_AUTH_CLIENT_CONFIG`) names the file with the credentials, which
  the nodes get as `-Dsolr.httpclient.config`, whatever spaces its path has
- As `bin/solr` did with `SOLR_AUTHENTICATION_OPTS`, the CLI sends the credentials of the
  `solr.auth.client-config` file, else of the file `-Dsolr.httpclient.config` names in
  `solr.auth.options`, when none are given with `--credentials`, `SOLR_CREDENTIALS` or
  `solr.credentials`; the password stays in that owner-only file
- `basicAuth.conf` is written next to the config file, or into `--auth-conf-dir`, readable and
  writable by its owner only
- Auth settings nested in the config file (`solr:` / `  credentials: ...`) cannot be commented out,
  so `auth enable` and `auth disable` refuse such a file before they change anything
- The credentials and the password are never printed, also not with `--verbose`; when security is
  already enabled, the existing `security.json` is not shown
- `auth enable` refuses an empty username or password, and a username equal to the password unless
  `solr.auth.basic.user-as-password.enabled` (`SOLR_AUTH_BASIC_USER_AS_PASSWORD_ENABLED`) is true,
  which `start` passes to the node as `solr.security.auth.basicauth.allowuseraspassword`; a failed
  `auth enable` or `auth disable` exits with 1
- At a terminal, `-u <user>`/`--credentials <user>` without a password asks for the password, and a
  password on the command line is warned about, as other users can see it in the process list
- `auth disable --prompt` asks for the credentials of an admin, which reach Solr when the command
  finds ZooKeeper through `--solr-url` or the local Solr; a refused request says how to give them

## `service`

- `install_solr_service.sh <archive> [options]` is now `solr service install <archive>`, offered on
  Linux hosts with systemd only; `-d`, `-i`, `-s`, `-u`, `-f` and `-n` are `--var-dir`,
  `--extract-dir`, `--service-name`, `--user`, `--upgrade` and `--no-start` (short flags are reserved
  for `-c -p -z -s -h`); `-p` stays, with `--port`
- The service reads `/etc/default/<service-name>.yaml` (`SOLR_CONFIG` in the unit) instead of
  `/etc/default/<service-name>.in.sh`; the installer writes `solr.pid.dir`, `solr.home`,
  `solr.log4j.props`, `solr.logs.dir` and `solr.port` into it. An existing `<var-dir>/solr.in.sh` is
  not moved there, and `bin/solr.in.sh`/`bin/solr.in.cmd` are not renamed to `.orig`
- The user is created with `useradd --system --user-group` on every distribution, instead of an
  `adduser` variant chosen by detecting the distribution
- Service and user names, `--var-dir` and `--extract-dir` are checked, so that nothing else reaches
  the unit file; `--var-dir /` is refused
- The CLI extracts the archive itself; entries that would land outside `--extract-dir`, links and
  special files are refused
- New `solr service uninstall [--service-name <name>]` stops and disables the service and removes its
  unit and symlink; the installation, its config file and its data stay

## `config`

- `solr config` (the Config API) is now `solr config collection`; `solr config -c ...` still works, with
  a deprecation warning

- New `solr config migrate <solr.in.sh|solr.in.cmd> [--output <file>]` writes the YAML config file
  for an include script of earlier versions, with renamed variables under their keys
- Profiles: the config file's `profiles` map holds named sets of settings; the one chosen with
  `--profile`, `SOLR_PROFILE` or `solr.profile` wins over the file's top-level settings
- A config file key that is no setting of the CLI and starts with `solr.` reaches the nodes as a system
  property, before `solr.opts` and `-D` options so that those still win; other unknown keys are
  reported
- New `solr config schema` prints a JSON Schema of the config file for editors
- `--output json` on `status`, `version`, `zk ls` and `package list-installed`/`list-available`
- New `solr logs [-p port] [-n count] [--level level] [-f]` prints and follows `solr.log`
- New `solr doctor [--bundle file.zip]` checks Java, settings, limits, directories, the port, the
  node, ZooKeeper and auth, and writes a support bundle
- New `solr auth user add|list|passwd|remove` and `solr auth role grant|revoke` manage users and
  roles through the security APIs; passwords are asked for or read with `--password-stdin`
- New `solr tls create|import-ca|info`: self-signed key stores for given hosts, CA import into the
  trust store, and certificate expiry; `start` and `doctor` warn 30 days before the node's
  certificate expires
- New `solr backup create|list|restore|delete` for incremental collection backups through the
  Collections API
- `service install` on macOS sets up a launchd agent of the current user (no root), started at
  login and restarted if it fails; `service uninstall` removes it
- New `solr zk wait`: waits until ZooKeeper has a leader or a standalone server
- New `solr upgrade --to <dir>`: checks the cluster and the versions, then moves the nodes of this
  host to the new installation one by one, keeping their homes, data, logs and options
- `restart --all` restarts the nodes of this host one by one, each with its own command line,
  waiting for its replicas to be active before the next
- `status --watch` and `healthcheck --watch` show nodes and replica states live, with heap and
  request rates; one JSON line per refresh without a terminal
- New `solr config show [--only-set]` prints every setting that has a value, where the value comes
  from (an environment variable, the config file or the default) and the config file keys passed to
  the nodes; passwords, credentials and secret `-D` assignments are masked
- New `solr config check` reports values of the wrong type, ports out of range, missing files, HTTPS
  without a key store, ignored config file keys, and config file keys and `SOLR_*` environment
  variables within two edits of a setting; it exits with 1 on errors

## `completion`

- New `solr completion bash|zsh|fish` prints a tab completion script for the command `solr`

## Tests

Every CATS suite of `solr/packaging/src/test/org/apache/solr/shell` (removed with this CLI) has an end-to-end test in
`cli/src/e2eTest` (`<Name>Test` → `<Name>E2ETest`), except:

- `ExtractionTest`: it needs a Tika server container, and the e2e tests run no containers yet; the
  file and web modes of `post` that it drives are covered by unit tests (`PostCommandTest`,
  `WebCrawlerTest`), without Solr's extracting handler
- `OpenNlpTest`: a nightly test of Solr's `analysis-extras` module that downloads a 160 MB model; of
  the CLI it uses only `start`, `assert` and `create`, which other e2e tests cover
