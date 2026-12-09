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

package org.apache.solr.cli.instance

import org.apache.solr.cli.domain.UrlScheme
import org.apache.solr.cli.settings.SettingKeys

/** Reads what the Jetty start command line of a running Solr says about its endpoint. */
internal object SolrArguments {

    private const val PORT_PROPERTY = "-Dsolr.port.listen="

    /** The argument that makes Solr listen on [port]. */
    fun portArgument(port: Int): String = "$PORT_PROPERTY$port"

    /** The value of `-Dsolr.port.listen`, or the default port if the arguments do not set it. */
    fun port(arguments: List<String>?): Int = listenPort(arguments) ?: SettingKeys.PORT.default!!

    /** The value of `-Dsolr.port.listen`, `null` if the arguments do not set it. */
    fun listenPort(arguments: List<String>?): Int? =
        arguments.orEmpty().firstNotNullOfOrNull { argument ->
            argument.removePrefixOrNull(PORT_PROPERTY)?.toIntOrNull()
        }

    /** HTTPS if the `--module` argument lists the `https` module, else HTTP. */
    fun scheme(arguments: List<String>?): UrlScheme {
        val modules = arguments.orEmpty()
            .firstNotNullOfOrNull { it.removePrefixOrNull("--module=") }
            ?.split(',').orEmpty()
        return if ("https" in modules) UrlScheme.https else UrlScheme.http
    }

    /** The value of `-Dsolr.logs.dir`, `null` if the arguments do not set it. */
    fun logsDir(arguments: List<String>?): String? =
        arguments.orEmpty().firstNotNullOfOrNull { it.removePrefixOrNull("-Dsolr.logs.dir=") }

    private fun String.removePrefixOrNull(prefix: String): String? =
        if (startsWith(prefix)) removePrefix(prefix) else null
}
