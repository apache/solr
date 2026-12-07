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

package org.apache.solr.cli.packages

import com.github.ajalt.clikt.core.CliktError

/**
 * Semantic versions (semver.org 2.0) and npm-style ranges, as package versions and their
 * `version-constraint` use them: comparators (`<`, `<=`, `>`, `>=`, `=`), X-ranges (`9`, `9.x`,
 * `*`), `~`, `^`, hyphen ranges (`1.2 - 2.3.4`), space for "and", `||` for "or".
 */
internal object SemVer {

    /** Negative, zero or positive as [a] precedes, equals or follows [b]; both need three numbers. */
    fun compare(a: String, b: String): Int = Version.parse(a).compareTo(Version.parse(b))

    /** Whether [version], without its prerelease part, is in [range]. */
    fun satisfies(version: String, range: String): Boolean {
        val tested = Version.parse(version).copy(prerelease = emptyList())
        return parseRange(range).any { set -> set.all { it.matches(tested) } }
    }

    private data class Version(val major: Long, val minor: Long, val patch: Long, val prerelease: List<String> = emptyList()) : Comparable<Version> {

        override fun compareTo(other: Version): Int {
            compareValuesBy(this, other, { it.major }, { it.minor }, { it.patch }).let { if (it != 0) return it }
            if (prerelease.isEmpty() || other.prerelease.isEmpty()) return other.prerelease.size.coerceAtMost(1) - prerelease.size.coerceAtMost(1)
            for ((x, y) in prerelease.zip(other.prerelease)) {
                val xn = x.toLongOrNull()
                val yn = y.toLongOrNull()
                val order = when {
                    xn != null && yn != null -> xn.compareTo(yn)
                    xn != null -> -1
                    yn != null -> 1
                    else -> x.compareTo(y)
                }
                if (order != 0) return order
            }
            return prerelease.size.compareTo(other.prerelease.size)
        }

        companion object {
            private val FULL = Regex("""v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?""")

            fun parse(text: String): Version {
                val match = FULL.matchEntire(text.trim()) ?: throw CliktError("Not a semantic version (major.minor.patch): $text")
                val (major, minor, patch, pre) = match.destructured
                return Version(major.toLong(), minor.toLong(), patch.toLong(), if (pre.isEmpty()) emptyList() else pre.split('.'))
            }
        }
    }

    /** A version with possibly missing or wildcard parts, as ranges write them: `9`, `9.x`, `*`. */
    private class Partial(val major: Long?, val minor: Long?, val patch: Long?, val prerelease: List<String>) {
        val floor get() = Version(major ?: 0, minor ?: 0, patch ?: 0, prerelease)

        /** The first version past this partial one: `9` → `10.0.0`, `9.1` → `9.2.0`; `null` for `*`. */
        val ceiling: Version?
            get() = when {
                major == null -> null
                minor == null -> Version(major + 1, 0, 0)
                patch == null -> Version(major, minor + 1, 0)
                else -> null
            }

        val isFull get() = patch != null

        companion object {
            private val PARTIAL = Regex("""v?(\d+|[xX*])(?:\.(\d+|[xX*]))?(?:\.(\d+|[xX*]))?(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?""")

            fun parse(text: String, range: String): Partial {
                if (text.isEmpty()) return Partial(null, null, null, emptyList())
                val match = PARTIAL.matchEntire(text) ?: throw CliktError("Not a version range: $range")
                val parts = match.groupValues.subList(1, 4).map { it.toLongOrNull() }
                // a wildcard or missing part makes every later part a wildcard too
                val major = parts[0]
                val minor = major?.let { parts[1] }
                val patch = minor?.let { parts[2] }
                val pre = match.groupValues[4]
                return Partial(major, minor, patch, if (pre.isEmpty()) emptyList() else pre.split('.'))
            }
        }
    }

    private class Comparator(val op: String, val version: Version) {
        fun matches(v: Version): Boolean {
            val order = v.compareTo(version)
            return when (op) {
                "<" -> order < 0
                "<=" -> order <= 0
                ">" -> order > 0
                ">=" -> order >= 0
                else -> order == 0
            }
        }
    }

    private val OPERATOR_SPACE = Regex("""(<=|>=|<|>|=|~|\^)\s+""")
    private val HYPHEN = Regex("""^(\S+)\s+-\s+(\S+)$""")
    private val PRIMITIVE = Regex("""^(<=|>=|<|>|=|~|\^)?(.*)$""")

    private fun parseRange(range: String): List<List<Comparator>> = range.split("||").map { alternative ->
        val text = OPERATOR_SPACE.replace(alternative.trim(), "$1")
        HYPHEN.matchEntire(text)?.let { hyphen ->
            val from = Partial.parse(hyphen.groupValues[1], range)
            val to = Partial.parse(hyphen.groupValues[2], range)
            return@map listOfNotNull(
                Comparator(">=", from.floor),
                if (to.isFull) Comparator("<=", to.floor) else to.ceiling?.let { Comparator("<", it) },
            )
        }
        text.split(Regex("""\s+""")).filter { it.isNotEmpty() }.flatMap { primitive(it, range) }
    }

    private fun primitive(text: String, range: String): List<Comparator> {
        val match = PRIMITIVE.matchEntire(text)!!
        val op = match.groupValues[1]
        val partial = Partial.parse(match.groupValues[2], range)
        if (partial.major == null) {
            return if (op == "<" || op == ">") listOf(Comparator("<", Version(0, 0, 0))) else emptyList()
        }
        val floor = partial.floor
        val ceiling = partial.ceiling
        return when (op) {
            "", "=" -> if (ceiling == null) listOf(Comparator("=", floor)) else listOf(Comparator(">=", floor), Comparator("<", ceiling))
            ">=" -> listOf(Comparator(">=", floor))
            ">" -> listOf(if (ceiling == null) Comparator(">", floor) else Comparator(">=", ceiling))
            "<" -> listOf(Comparator("<", floor))
            "<=" -> listOf(if (ceiling == null) Comparator("<=", floor) else Comparator("<", ceiling))
            "~" -> listOf(Comparator(">=", floor), Comparator("<", if (partial.minor == null) Version(floor.major + 1, 0, 0) else Version(floor.major, floor.minor + 1, 0)))
            else -> listOf(Comparator(">=", floor), Comparator("<", caretCeiling(partial)))
        }
    }

    /** `^`: changes that do not modify the left-most non-zero part. */
    private fun caretCeiling(p: Partial): Version {
        val major = p.major!!
        return when {
            major > 0 || p.minor == null -> Version(major + 1, 0, 0)
            p.minor > 0 || p.patch == null -> Version(0, p.minor + 1, 0)
            else -> Version(0, 0, p.patch + 1)
        }
    }
}
