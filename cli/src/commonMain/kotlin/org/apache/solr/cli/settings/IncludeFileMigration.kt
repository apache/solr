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

/** The YAML config file made from an include script, and what could not be carried over. */
data class IncludeFileMigration(val yaml: String, val notes: List<String>)

/** Variables of `solr.in.sh` and `solr.in.cmd` whose setting has another environment variable now. */
internal val RENAMED_VARIABLES: Map<String, String> = mapOf(
  "ZK_HOST" to "SOLR_ZK_HOST",
  "ZK_CLIENT_TIMEOUT" to "SOLR_ZK_CLIENT_TIMEOUT",
  "ZK_CREATE_CHROOT" to "SOLR_ZK_CREATE_CHROOT_ENABLED",
  "SOLR_ZK_CREATE_CHROOT" to "SOLR_ZK_CREATE_CHROOT_ENABLED",
  "SOLR_DELETE_UNKNOWN_CORES" to "SOLR_CORES_DELETE_UNKNOWN_ENABLED",
  "SOLR_SOLRXML_REQUIRED" to "SOLR_SOLR_XML_REQUIRED_ENABLED",
  "SOLR_JETTY_HOST" to "SOLR_BIND_HOST",
  "SOLR_HOST_BIND" to "SOLR_BIND_HOST",
  "SOLR_PORT_ADVERTISE" to "SOLR_ADVERTISE_PORT",
  "SOLR_HOST_ADVERTISE" to "SOLR_ADVERTISE_HOST",
  "SOLR_SSL_RELOAD" to "SOLR_SSL_RELOAD_ENABLED",
  "SOLR_SSL_CHECK_PEER_NAME" to "SOLR_SSL_CHECK_PEER_NAME_ENABLED",
  "SOLR_SSL_NEED_CLIENT_AUTH" to "SOLR_SSL_CLIENT_NEED_AUTH_ENABLED",
  "SOLR_SSL_CLIENT_NEED_AUTH" to "SOLR_SSL_CLIENT_NEED_AUTH_ENABLED",
  "SOLR_SSL_WANT_CLIENT_AUTH" to "SOLR_SSL_CLIENT_WANT_AUTH_ENABLED",
  "SOLR_SSL_CLIENT_WANT_AUTH" to "SOLR_SSL_CLIENT_WANT_AUTH_ENABLED",
  "SOLR_SSL_CLIENT_HOSTNAME_VERIFICATION" to "SOLR_SSL_CLIENT_HOSTNAME_VERIFICATION_ENABLED",
  "SOLR_ACL_ALLOW_LIST" to "SOLR_SECURITY_ACLS_ALLOW",
  "SOLR_ACL_DENY_LIST" to "SOLR_SECURITY_ACLS_DENY",
  "SOLR_IP_ALLOWLIST" to "SOLR_SECURITY_ACLS_ALLOW",
  "SOLR_IP_DENYLIST" to "SOLR_SECURITY_ACLS_DENY",
  "SOLR_JAVA_MEM" to "SOLR_JAVA_MEMORY",
  "LOG4J_PROPS" to "SOLR_LOG4J_PROPS",
  "SOLR_ZOOKEEPER_EMBEDDED_HOST" to "SOLR_ZK_EMBEDDED_HOST",
  "SOLR_TIP" to "SOLR_INSTALL_DIR",
  "STOP_KEY" to "SOLR_STOP_KEY",
  "STOP_PORT" to "SOLR_STOP_PORT",
  "ENABLE_REMOTE_JMX_OPTS" to "SOLR_JMX_ENABLED",
  "RMI_PORT" to "SOLR_JMX_RMI_PORT",
  "GC_TUNE" to "SOLR_JAVA_GC_OPTIONS",
  "GC_LOG_OPTS" to "SOLR_JAVA_GC_LOG_OPTIONS",
  "SOLR_AUTHENTICATION_OPTS" to "SOLR_AUTH_OPTIONS",
  "SOLR_AUTHENTICATION_CLIENT_BUILDER" to "SOLR_AUTH_CLIENT_BUILDER",
  "SOLR_ULIMIT_CHECKS" to "SOLR_ULIMIT_CHECKS_ENABLED",
  "SOLR_RECOMMENDED_OPEN_FILES" to "SOLR_ULIMIT_RECOMMENDED_OPEN_FILES",
  "SOLR_RECOMMENDED_MAX_USER_PROCESSES" to "SOLR_ULIMIT_RECOMMENDED_MAX_PROCESSES",
  "SOLR_HEAP_DUMP" to "SOLR_HEAP_DUMP_ENABLED",
  "SOLR_ENABLE_REMOTE_STREAMING" to "SOLR_FEATURES_REMOTE_STREAMING_ENABLED",
  "SOLR_ENABLE_STREAM_BODY" to "SOLR_FEATURES_STREAM_BODY_ENABLED",
  "SOLR_PLUGIN_PLACEMENT_ENABLED" to "SOLR_PLUGINS_PLACEMENT_ENABLED",
  "JAVA_HOME" to "SOLR_JAVA_HOME",
  "SOLR_ADMIN_UI_DISABLED" to "SOLR_ADMIN_ENABLED",
)

/** Variables that have no setting any more, with the reason. */
private val GONE_VARIABLES: Map<String, String> = mapOf(
  "SOLR_INCLUDE" to "the config file takes the place of the include script; name it with --config or SOLR_CONFIG",
  "SOLR_WAIT_FOR_ZK" to "a node waits solr.zk.client-timeout for ZooKeeper",
  "SOLR_CLOUD_WAIT_FOR_ZK_SECONDS" to "a node waits solr.zk.client-timeout for ZooKeeper",
  "SOLR_SERVER_DIR" to "set solr.server.dir only if the server directory is not the installation's",
)

private val ASSIGNMENT = Regex("""^(?:export\s+|set\s+)?"?([A-Za-z_][A-Za-z0-9_]*)=(.*?)"?$""", RegexOption.IGNORE_CASE)

private val REFERENCE = Regex("""\$\{?([A-Za-z_][A-Za-z0-9_]*)}?|%([A-Za-z_][A-Za-z0-9_]*)%""")

/**
 * Turns the variables an include script ([source]: `solr.in.sh`, or `solr.in.cmd`) sets into
 * a YAML config file: renamed variables get their setting's key, values follow the new formats,
 * and appending forms such as `SOLR_OPTS="$SOLR_OPTS -Dx=y"` add up. Variables without a setting,
 * and values that refer to other variables, are listed in the notes and as comments.
 */
fun migrateIncludeFile(text: String, source: String): IncludeFileMigration {
  val migration = Migration()
  text.lineSequence().map { it.trim() }.forEachIndexed { index, line ->
    if (!isComment(line)) migration.add(index + 1, line)
  }
  return IncludeFileMigration(migration.yaml(source), migration.notes)
}

/** Whether [line] of an include file is empty or a comment, in shell or Windows syntax. */
private fun isComment(line: String) = line.isEmpty() || line.startsWith("#") || line.startsWith("::") || line.startsWith("@") ||
  line.startsWith("REM ", ignoreCase = true) || line.equals("REM", ignoreCase = true)

/** The settings and notes of an include file, as its lines are added. */
private class Migration {
  private val byEnv = SettingKeys.all.associateBy { it.envName }
  private val values = linkedMapOf<SettingKey<*>, MutableList<String>>()
  val notes = mutableListOf<String>()

  fun add(number: Int, line: String) {
    val match = ASSIGNMENT.matchEntire(line.substringBefore(" #").trim())
    if (match == null) {
      notes += "line $number: not an assignment, left out: $line"
      return
    }
    val name = match.groupValues[1].uppercase()
    var value = unquote(match.groupValues[2])
    val key = keyOf(name) ?: return
    // SOLR_OPTS="$SOLR_OPTS -Dx=y" adds to the value so far
    val selfReference = REFERENCE.find(value)?.takeIf { it.range.first == 0 && (it.groupValues[1].ifEmpty { it.groupValues[2] }).uppercase() == name }
    if (selfReference != null) value = value.substring(selfReference.range.last + 1).trim()
    REFERENCE.find(value)?.let { notes += "$name: refers to ${it.value}, which was copied as it is; replace it with its value." }
    val items = items(key, converted(name, value))
    if (selfReference != null && key.isList) values.getOrPut(key) { mutableListOf() } += items else values[key] = items.toMutableList()
  }

  /** The setting of the variable [name], or null with a note why there is none. */
  private fun keyOf(name: String): SettingKey<*>? {
    GONE_VARIABLES[name]?.let {
      notes += "$name: no setting any more; $it."
      return null
    }
    return byEnv[RENAMED_VARIABLES[name] ?: name] ?: run {
      notes += "$name: no setting of bin/solr; the nodes still see it if it is in their environment."
      null
    }
  }

  fun yaml(source: String) = buildString {
    append("# Migrated from $source by 'bin/solr config migrate'.\n")
    notes.forEach { append("# ").append(it).append('\n') }
    if (values.isNotEmpty()) append('\n')
    values.forEach { (key, items) ->
      if (key.isList) {
        append(key.key).append(":\n")
        items.forEach { append("  - ").append(yamlString(it)).append('\n') }
      } else {
        append(key.key).append(": ").append(yamlString(items.firstOrNull().orEmpty())).append('\n')
      }
    }
  }
}

/** [value] of the variable [name] as its setting takes it. */
private fun converted(name: String, value: String) = when (name) {
  "SOLR_JAVA_STACK_SIZE" -> value.removePrefix("-Xss")
  "SOLR_HEAP_DUMP", "ENABLE_REMOTE_JMX_OPTS" -> value.lowercase()
  "SOLR_ADMIN_UI_DISABLED" -> (!value.equals("true", ignoreCase = true)).toString()
  else -> value
}

/** The items of [value]: one, or the words of a list setting (the modules also split at commas). */
private fun items(key: SettingKey<*>, value: String) =
  if (key.isList) value.split(if (key == SettingKeys.MODULES) Regex("""[\s,]+""") else Regex("""\s+""")).filter { it.isNotEmpty() } else listOf(value)

private fun unquote(value: String): String {
  val trimmed = value.trim()
  return if (trimmed.length >= 2 && (trimmed.first() == '"' || trimmed.first() == '\'') && trimmed.last() == trimmed.first()) {
    trimmed.substring(1, trimmed.length - 1)
  } else {
    trimmed.removePrefix("\"").removePrefix("'")
  }
}

/** [value] as a double-quoted YAML scalar. */
private fun yamlString(value: String): String = buildString {
  append('"')
  value.forEach { c ->
    when (c) {
      '\\' -> append("\\\\")
      '"' -> append("\\\"")
      else -> append(c)
    }
  }
  append('"')
}
