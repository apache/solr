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

package org.apache.solr.cli.settings

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class IncludeFileMigrationTest {

    private fun settingsOf(yaml: String) = Settings(listOf(YamlSource(yaml)))

    @Test
    fun everyRenamedVariableHasASetting() {
        val envNames = SettingKeys.all.map { it.envName }.toSet()
        RENAMED_VARIABLES.forEach { (old, new) -> assertTrue(new in envNames, "$old -> $new") }
    }

    @Test
    fun aSolrInShBecomesAConfigFile() {
        val migration = migrateIncludeFile(
            """
            #!/usr/bin/env bash
            # SOLR_HEAP="1g"
            SOLR_HEAP="2g"
            ZK_HOST=zk1:2181,zk2:2181/solr
            export SOLR_PORT=8984
            SOLR_JAVA_STACK_SIZE="-Xss512k"
            SOLR_OPTS="${'$'}SOLR_OPTS -Dsolr.autoSoftCommit.maxTime=3000"
            SOLR_OPTS="${'$'}SOLR_OPTS -Dfoo=bar"
            SOLR_MODULES=extraction,ltr
            SOLR_ADMIN_UI_DISABLED=true
            SOLR_INCLUDE=/etc/default/solr.in.sh
            SOLR_LOGS_DIR=${'$'}SOLR_TIP/logs
            MY_OWN=1
            """.trimIndent(),
            "solr.in.sh",
        )
        val settings = settingsOf(migration.yaml)
        assertEquals("2g", settings[SettingKeys.HEAP])
        assertEquals("zk1:2181,zk2:2181/solr", settings[SettingKeys.ZK_HOST])
        assertEquals(8984, settings[SettingKeys.PORT])
        assertEquals("512k", settings[SettingKeys.JAVA_STACK_SIZE])
        assertEquals(listOf("-Dsolr.autoSoftCommit.maxTime=3000", "-Dfoo=bar"), settings[SettingKeys.OPTS])
        assertEquals(listOf("extraction", "ltr"), settings[SettingKeys.MODULES])
        assertEquals(false, settings[SettingKeys.ADMIN_ENABLED])
        assertEquals("\$SOLR_TIP/logs", settings[SettingKeys.LOGS_DIR])
        val notes = migration.notes.joinToString("\n")
        assertContains(notes, "SOLR_INCLUDE: no setting any more")
        assertContains(notes, "SOLR_LOGS_DIR: refers to \$SOLR_TIP")
        assertContains(notes, "MY_OWN: no setting of bin/solr")
        assertContains(migration.yaml, "# MY_OWN: no setting of bin/solr")
    }

    @Test
    fun aSolrInCmdBecomesAConfigFile() {
        val migration = migrateIncludeFile(
            """
            @echo off
            REM set SOLR_HEAP=1g
            set SOLR_HEAP=3g
            set "SOLR_JAVA_MEM=-Xms1g -Xmx1g"
            set SOLR_OPTS=%SOLR_OPTS% -Da=b
            set SOLR_SSL_NEED_CLIENT_AUTH=true
            """.trimIndent(),
            "solr.in.cmd",
        )
        val settings = settingsOf(migration.yaml)
        assertEquals("3g", settings[SettingKeys.HEAP])
        assertEquals("-Xms1g -Xmx1g", settings[SettingKeys.JAVA_MEMORY])
        assertEquals(listOf("-Da=b"), settings[SettingKeys.OPTS])
        assertEquals(true, settings[SettingKeys.SSL_CLIENT_NEED_AUTH_ENABLED])
        assertEquals(emptyList(), migration.notes)
    }
}
