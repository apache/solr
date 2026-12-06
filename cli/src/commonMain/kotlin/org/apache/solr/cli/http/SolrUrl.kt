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

package org.apache.solr.cli.http

/** Turns what a user typed as a Solr address into `scheme://host:port/solr`. */
fun normalizeSolrUrl(raw: String): String {
    var url = raw.trim().trimEnd('/')
    if ("://" !in url) url = "http://$url"
    val pathStart = url.indexOf('/', url.indexOf("://") + 3)
    return if (pathStart < 0) "$url/solr" else url
}
