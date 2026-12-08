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

package org.apache.solr.cli.utils

import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.Path as NioPath
import java.nio.file.attribute.BasicFileAttributes
import kotlinx.io.files.Path

internal actual fun isLink(path: Path): Boolean = try {
    val attributes = Files.readAttributes(NioPath.of(path.toString()), BasicFileAttributes::class.java, LinkOption.NOFOLLOW_LINKS)
    // a Windows junction is no symbolic link to Java, but a reparse point it reports as "other"
    attributes.isSymbolicLink || attributes.isOther
} catch (_: IOException) {
    false
}
