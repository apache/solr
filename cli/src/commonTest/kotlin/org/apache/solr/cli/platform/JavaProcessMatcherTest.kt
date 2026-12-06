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

package org.apache.solr.cli.platform

import kotlin.test.Test
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class JavaProcessMatcherTest {

    private fun info(command: String?, vararg arguments: String) =
        ProcessInfo(1, command, arguments.toList(), null)

    @Test
    fun matchesJavaProcessWithEveryRequiredArgumentExactly() {
        val solr = info("/usr/bin/java", "-Djetty.port=8983", "-jar", "start.jar")
        assertTrue(solr.isJavaProcessWith("start.jar", "-Djetty.port=8983"))
    }

    @Test
    fun doesNotMatchPortThatOnlyStartsWithTheRequestedPort() {
        val solr = info("/usr/bin/java", "-Djetty.port=89831", "-jar", "start.jar")
        assertFalse(solr.isJavaProcessWith("start.jar", "-Djetty.port=8983"))
    }

    @Test
    fun doesNotMatchArgumentThatMerelyContainsTheRequestedOne() {
        val editor = info("/usr/bin/java", "-jar", "/tmp/not-start.jar.bak")
        assertFalse(editor.isJavaProcessWith("start.jar"))
    }

    @Test
    fun doesNotMatchNonJavaProcessWithTheSameArguments() {
        assertFalse(info("/usr/bin/vim", "start.jar").isJavaProcessWith("start.jar"))
        assertFalse(info("/usr/bin/javascript-lint", "start.jar").isJavaProcessWith("start.jar"))
    }

    @Test
    fun recognisesWindowsExecutableNames() {
        assertTrue(info("C:\\Program Files\\Java\\bin\\java.exe", "start.jar").isJavaProcessWith("start.jar"))
        assertTrue(info("C:\\jdk\\bin\\JAVAW.EXE", "start.jar").isJavaProcessWith("start.jar"))
    }

    @Test
    fun doesNotMatchWhenArgumentsAreUnknown() {
        assertFalse(ProcessInfo(1, "/usr/bin/java", null, null).isJavaProcessWith("start.jar"))
    }
}
