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

/** What a secret is shown as. */
internal const val MASK = "********"

private val SECRET_WORDS = listOf("password", "credentials", "secret")

/** `-Dname=value` and `name=value` items whose name holds a secret word, in a list or an options value. */
private val SECRET_ASSIGNMENT = Regex("""(?i)([\w.-]*(?:password|credentials|secret|basicauth)[\w.-]*=)[^\s,]+""")

/** Whether the value of the key [key] is a secret, such as `solr.ssl.key-store-password`. */
internal fun isSecretKey(key: String): Boolean = key.lowercase().let { lower -> SECRET_WORDS.any { it in lower } }

/**
 * The raw value [raw] of the key [key] for display: a list's items separated by spaces, a secret
 * [MASK]ed, and so are the secret assignments inside options, such as `-Dbasicauth=user:password`.
 */
internal fun displayValue(key: String, raw: String): String = when {
    isSecretKey(key) -> MASK
    else -> listItemsForDisplay(raw).replace(SECRET_ASSIGNMENT) { it.groupValues[1] + MASK }
}

private fun listItemsForDisplay(raw: String): String =
    if (LIST_SEPARATOR in raw) raw.split(LIST_SEPARATOR).filter { it.isNotBlank() }.joinToString(" ") else raw
