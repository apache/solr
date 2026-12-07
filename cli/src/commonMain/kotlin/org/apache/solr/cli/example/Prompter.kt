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

package org.apache.solr.cli.example

/**
 * Asks the questions of the interactive examples. Answers come from [answers] when the user gave
 * them up front (`--script-inputs`), otherwise from [readLine]. An empty answer takes the default.
 */
internal class Prompter(
    private val echo: (String) -> Unit,
    private val answers: List<String>?,
    private val readLine: () -> String?,
) {

    private var next = 0

    /** Shows [question] and returns the answer, or [default] if there is none. */
    fun ask(question: String, default: String?): String? {
        echo(question)
        val raw = if (answers != null) {
            answers.getOrNull(next++)?.also { echo(it) }
        } else {
            readLine()
        }
        val answer = raw?.trim()?.removeSurrounding("\"")?.takeIf { it.isNotEmpty() }
        return answer ?: default
    }

    /**
     * Asks for a number between [min] and [max], asking again a few times if the answer is not
     * one; then gives up and takes [default].
     */
    fun askInt(question: String, label: String, default: Int, min: Int? = null, max: Int? = null): Int {
        var prompt = question
        repeat(MAX_ATTEMPTS) {
            val answer = ask(prompt, null) ?: return default
            val number = answer.toIntOrNull()
            prompt = when {
                number == null -> if (min != null && max != null) {
                    "Please enter $label between $min and $max [$default]: "
                } else {
                    "Please enter $label [$default]: "
                }
                min != null && number < min -> "$number is too small! Please enter $label between $min and $max [$default]: "
                max != null && number > max -> "$number is too large! Please enter $label between $min and $max [$default]: "
                else -> return number
            }
        }
        echo("Too many failed attempts! Going with default value $default")
        return default
    }

    private companion object {
        const val MAX_ATTEMPTS = 3
    }
}
