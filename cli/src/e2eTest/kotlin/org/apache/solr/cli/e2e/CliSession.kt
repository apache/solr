/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.cli.e2e

import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.platformServices
import org.apache.solr.cli.runCli

/**
 * Runs CLI commands in-process, the same way on every operating system. Command lines are split
 * like a shell would (quotes and backslashes) without involving one, and `${VARIABLE}`s are
 * expanded in the arguments afterwards; an unknown variable fails at once.
 *
 * @param env the environment the CLI sees
 * @param variables values for `${NAME}` in command lines and expected text
 */
class CliSession(
    private val env: Map<String, String>,
    private val variables: Map<String, String>,
) {

    /** A session with the same variables and [extra] environment variables on top. */
    fun withEnv(vararg extra: Pair<String, String>): CliSession = CliSession(env + extra, variables)

    /** Runs [line] and fails unless it exits with 0. */
    fun run(line: String): CliResult = run(tokenize(line))

    fun run(args: List<String>): CliResult = tryRun(args).also {
        check(it.exitCode == 0) { "'${args.joinToString(" ")}' failed with $it" }
    }

    /** Runs [line] and fails if it exits with 0. */
    fun runFail(line: String): CliResult = runFail(tokenize(line))

    fun runFail(args: List<String>): CliResult = tryRun(args).also {
        check(it.exitCode != 0) { "'${args.joinToString(" ")}' was expected to fail but succeeded with $it" }
    }

    /** Runs [line] and returns the result whatever the exit code is. */
    fun tryRun(line: String): CliResult = tryRun(tokenize(line))

    fun tryRun(args: List<String>): CliResult = tryRun(args, platformServices())

    /** Runs [line] with [stdin] as its standard input and fails unless it exits with 0. */
    fun runWithStdin(stdin: String, line: String): CliResult {
        val platform = object : PlatformServices by platformServices() {
            override suspend fun readStdin(): ByteArray = stdin.encodeToByteArray()
        }
        return tryRun(tokenize(line), platform).also { check(it.exitCode == 0) { "'$line' failed with $it" } }
    }

    private fun tryRun(args: List<String>, platform: PlatformServices): CliResult {
        val expanded = args.map(::expand)
        val output = StringBuilder()
        val write = { text: String -> synchronized(output) { output.append(text); Unit } }
        val code = runBlocking { runCli(expanded, env, out = write, err = write, platform = platform) }
        return CliResult(code, stripAnsi(output.toString()), ::expand)
    }

    /** Replaces every `${NAME}` by its value. */
    fun expand(text: String): String = VARIABLE.replace(text) { match ->
        variables[match.groupValues[1]] ?: throw IllegalArgumentException("Unknown variable ${match.groupValues[1]} in '$text'")
    }

    companion object {
        private val ANSI = Regex("\u001B\\[[0-9;]*m")

        /** Removes terminal color codes, so that tests compare plain text. */
        fun stripAnsi(text: String): String = ANSI.replace(text, "")

        private val VARIABLE = Regex("""\$\{([A-Za-z0-9_]+)}""")

        /** Splits like a POSIX shell: whitespace separates, '...' is literal, "..." and \ escape. */
        fun tokenize(line: String): List<String> {
            val tokens = mutableListOf<String>()
            val current = StringBuilder()
            var inToken = false
            var i = 0
            while (i < line.length) {
                val c = line[i]
                when {
                    c == '\'' -> {
                        val end = line.indexOf('\'', i + 1)
                        require(end >= 0) { "Unbalanced quote in: $line" }
                        current.append(line, i + 1, end)
                        inToken = true
                        i = end
                    }
                    c == '"' -> {
                        i++
                        while (i < line.length && line[i] != '"') {
                            if (line[i] == '\\' && i + 1 < line.length && line[i + 1] in "\"\\") i++
                            current.append(line[i])
                            i++
                        }
                        require(i < line.length) { "Unbalanced quote in: $line" }
                        inToken = true
                    }
                    c == '\\' && i + 1 < line.length -> {
                        current.append(line[++i])
                        inToken = true
                    }
                    c.isWhitespace() -> {
                        if (inToken) tokens += current.toString()
                        current.clear()
                        inToken = false
                    }
                    else -> {
                        current.append(c)
                        inToken = true
                    }
                }
                i++
            }
            if (inToken) tokens += current.toString()
            return tokens
        }
    }
}
