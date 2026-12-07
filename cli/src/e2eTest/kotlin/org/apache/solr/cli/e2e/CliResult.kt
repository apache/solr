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

/** What a CLI run printed (output and errors in the order they appeared) and its exit code. */
class CliResult(
    val exitCode: Int,
    val output: String,
    private val expand: (String) -> String = { it },
) {

    /** Fails unless the output contains [text]; `${VARIABLES}` in it are expanded. */
    fun assertContains(text: String): CliResult {
        val expected = expand(text)
        check(expected in output) { "Expected the output to contain '$expected' but it was:\n$output" }
        return this
    }

    fun assertNotContains(text: String): CliResult {
        val unexpected = expand(text)
        check(unexpected !in output) { "Expected the output not to contain '$unexpected' but it was:\n$output" }
        return this
    }

    /** Fails unless [pattern] (with `${VARIABLES}` expanded) matches somewhere in the output. */
    fun assertMatches(pattern: String): CliResult {
        val regex = Regex(expand(pattern))
        check(regex.containsMatchIn(output)) { "Expected the output to match '$regex' but it was:\n$output" }
        return this
    }

    fun assertExitCode(expected: Int): CliResult {
        check(exitCode == expected) { "Expected exit code $expected but got $this" }
        return this
    }

    override fun toString() = "exit code $exitCode, output:\n$output"
}
