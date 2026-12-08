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

package org.apache.solr.cli.services

import com.github.ajalt.clikt.core.parse
import kotlin.io.path.Path
import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlinx.coroutines.test.runTest
import kotlinx.io.files.FileNotFoundException
import org.apache.solr.cli.TestCliCommand
import org.apache.solr.cli.services.JavaVersionChecker.getJavaMajorVersion

class JavaVersionCheckerTest {

    /**
     * The current java version from the runtime. We can assume that tests are run on JDK 17+
     * and therefore the first value is always the actual version.
     */
    private val currentJavaVersion = System.getProperty("java.version")
        .split('.')
        .first()
        .toInt()

    @Test
    fun getDefaultJavaMajorVersionReturnsSameAsSystemProperty() = runTest {
        val result = getJavaMajorVersion()

        assertTrue(result.isSuccess)
        assertEquals(currentJavaVersion, result.getOrNull())
    }

    @Test
    fun getJavaMajorVersionFailsWithMessage() = runTest {
        // Note that the path separator may change the slashes depending on the OS
        val invalidPath = Path("invalid/path/to/java").toString()
        val result = getJavaMajorVersion(invalidPath)

        assertTrue(result.isFailure)
        val exception = assertIs<FileNotFoundException>(result.exceptionOrNull())
        val message = assertNotNull(exception.message)
        assertContains(
            charSequence = message,
            other = "Could not find java executable",
        )
        assertContains(
            charSequence = message,
            other = invalidPath,
        )
    }
}
