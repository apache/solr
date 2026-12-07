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

package org.apache.solr.cli.commands

import com.github.ajalt.clikt.core.BaseCliktCommand
import org.apache.solr.cli.instance.InstanceResolver
import org.apache.solr.cli.settings.Settings

/** The URL of the local Solr on `solr.port`, for commands given no URL; says so on stderr. */
internal fun BaseCliktCommand<*>.assumeLocalSolrUrl(settings: Settings): String {
    val url = InstanceResolver(settings, null).local().solrUrl
    echo("Neither --solr-url nor SOLR_URL given, so assuming solr url is ${url.removeSuffix("/solr")}.", err = true)
    return url
}
