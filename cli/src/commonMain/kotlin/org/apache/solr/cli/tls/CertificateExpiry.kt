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

package org.apache.solr.cli.tls

import kotlin.time.Clock
import kotlin.time.Duration.Companion.days
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Instant
import kotlinx.coroutines.CancellationException
import org.apache.solr.cli.platform.CertificateInfo
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.settings.SettingKeys
import org.apache.solr.cli.settings.Settings

/** How long before the end of its validity a node's certificate is warned about. */
internal val EXPIRY_WARNING = 30.days

/**
 * Warnings for the certificates of the node's key store that expired or expire within
 * [EXPIRY_WARNING]; none when TLS is off or the key store cannot be read, which other checks report.
 */
internal suspend fun certificateExpiryWarnings(settings: Settings, platform: PlatformServices, now: Instant = Clock.System.now()): List<String> {
    if (!settings[SettingKeys.SSL_ENABLED]) return emptyList()
    val path = settings.getOrNull(SettingKeys.SSL_KEY_STORE) ?: return emptyList()
    val certificates = try {
        platform.certificates(path, settings[SettingKeys.SSL_KEY_STORE_TYPE], settings.getOrNull(SettingKeys.SSL_KEY_STORE_PASSWORD))
    } catch (e: Exception) {
        if (e is CancellationException) throw e
        return emptyList()
    }
    return certificates.filter { it.hasKey }.mapNotNull { expiryWarning(path, it, now) }
}

internal fun expiryWarning(store: String, certificate: CertificateInfo, now: Instant): String? {
    val notAfter = Instant.fromEpochMilliseconds(certificate.notAfterMillis)
    val left = notAfter - now
    return when {
        left <= 0.milliseconds -> "The certificate ${certificate.subject} of $store expired on ${notAfter.toString().substringBefore('T')}; clients will refuse the node."
        left < EXPIRY_WARNING -> "The certificate ${certificate.subject} of $store expires in ${(left.inWholeHours + HOURS_PER_DAY - 1) / HOURS_PER_DAY} day(s), on ${notAfter.toString().substringBefore('T')}."
        else -> null
    }
}

private const val HOURS_PER_DAY = 24
