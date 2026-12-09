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

/** A place settings can be read from, addressed by canonical key. */
interface SettingsSource {

    /** Returns the raw value of [key], or `null` if this source does not define it. */
    fun get(key: String): String?

    /** Entries that are not settings of the CLI, by their key as written: Java system properties for the node. */
    fun unknownEntries(): Map<String, String> = emptyMap()

    /** Where the value of [key] comes from, for display, such as `env SOLR_PORT`. */
    fun origin(key: String): String
}

/** Values keyed by canonical key, for example the command line flags that were given. */
class MapSource(private val values: Map<String, String>, private val origin: String = "flag") : SettingsSource {
    override fun get(key: String): String? = values[key]
    override fun origin(key: String) = origin
}

/**
 * Environment variables. Looks up the derived name ([envNameOf]) of a key; empty values count
 * as unset, which is how containers usually pass "no value".
 */
class EnvSource(private val env: Map<String, String>) : SettingsSource {
    override fun get(key: String): String? = env[envNameOf(key)]?.takeIf { it.isNotEmpty() }
    override fun origin(key: String) = "env ${envNameOf(key)}"
}
