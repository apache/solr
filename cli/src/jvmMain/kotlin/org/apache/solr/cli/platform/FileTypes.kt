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

import com.j256.simplemagic.ContentInfoUtil
import com.j256.simplemagic.ContentType
import java.nio.file.Path

/**
 * Guesses file types by their first bytes with the rules of Solr's `FileTypeMagicUtil`
 * (`/magic/executables`, a copy of Solr's), so a configset upload refuses what Solr refuses.
 */
internal object FileTypes {
    private val util by lazy {
        ContentInfoUtil("/magic/executables") { line, details, e -> throw IllegalStateException("$line: $details", e) }
    }

    fun guessMimeType(file: Path): String =
        util.findMatch(file.toFile())?.contentType?.mimeType ?: ContentType.OTHER.mimeType
}
