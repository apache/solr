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

The CLI module is a standalone application that allows the user to manage Solr via CLI commands.

## Getting Started

[TODO]

## Development

When developing the CLI module the simplest way to test a command execution, without rebuilding the
the application with `gradlew :solr:cli installDist`, is to run the `Main.kt` with the program
arguments you want.

The only difference with the distribution is that you are not executing it from inside a CLI and you
may need to provide the correct path to the server installation via `--install-dir` (or the
according system / environment variable), since the fallback path is based on the current script
location.
