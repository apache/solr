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

import com.github.ajalt.clikt.core.CliktError

/** What can go wrong talking to Solr, in terms a user can act on. */
sealed interface SolrApiError {

    /** Message shown to the user; never contains credentials. */
    val message: String

    data class Unauthorized(val url: String) : SolrApiError {
        override val message: String
            get() = "Solr rejected the request to $url as unauthorized (HTTP 401). " +
                "Provide credentials with --credentials user:password, or set SOLR_CREDENTIALS."
    }

    data class Forbidden(val url: String, val user: String?) : SolrApiError {
        override val message: String
            get() = "Solr refused the request to $url (HTTP 403): " +
                (user?.let { "user '$it'" } ?: "the anonymous user") + " is not authorized for it."
    }

    data class Unreachable(val url: String, val hostPort: String, val reason: String?) : SolrApiError {
        override val message: String
            get() = "Cannot connect to Solr at $hostPort" + (reason?.let { ": $it" } ?: "") +
                ". Is Solr running, and is the URL right?"
    }

    data class Tls(val url: String, val hostPort: String, val reason: String?) : SolrApiError {
        override val message: String
            get() = "Cannot establish a secure connection to $hostPort" + (reason?.let { ": $it" } ?: "") +
                ". Check that the server certificate is valid and that its issuer is in the trust store."
    }

    data class Http(val url: String, val code: Int, val body: String) : SolrApiError {
        override val message: String
            get() = "Solr returned HTTP $code for $url" + body.trim().takeIf { it.isNotEmpty() }?.let { ": $it" }.orEmpty()
    }
}

/** A failed request to Solr; prints as `Error: <message>` without a stack trace. */
class SolrApiException(val error: SolrApiError, cause: Exception? = null) : CliktError(error.message, cause)
