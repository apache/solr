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

package org.apache.solr.cli

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import org.apache.solr.cli.start.NodeLauncher

/** The launcher's main class, compiled for Java 8 apart from the rest; reached by reflection. */
class LauncherTest {

    private val launcher = Class.forName("org.apache.solr.cli.Launcher")

    private fun featureVersion(spec: String) =
        launcher.getDeclaredMethod("featureVersion", String::class.java).apply { isAccessible = true }.invoke(null, spec) as Int

    private fun problem(spec: String) =
        launcher.getDeclaredMethod("problem", String::class.java, String::class.java).apply { isAccessible = true }.invoke(null, spec, "/opt/java") as String?

    @Test
    fun specificationVersionsOfOldAndNewJava() {
        assertEquals(8, featureVersion("1.8"))
        assertEquals(17, featureVersion("17"))
        assertEquals(25, featureVersion("25"))
    }

    @Test
    fun anOldJavaGetsAMessage() {
        assertEquals(
            "Error: bin/solr needs Java 21 or newer, but runs on Java 17 at /opt/java. " +
                "Set JAVA_HOME to a Java 21 or newer installation, or put its java on the PATH.",
            problem("17"),
        )
        assertNull(problem("21"))
        assertNull(problem("25"))
    }

    @Test
    fun theCliNeedsTheJavaOfTheNodes() {
        val field = launcher.getDeclaredField("MIN_JAVA_VERSION").apply { isAccessible = true }
        assertEquals(NodeLauncher.MIN_JAVA_VERSION, field.getInt(null))
    }
}
