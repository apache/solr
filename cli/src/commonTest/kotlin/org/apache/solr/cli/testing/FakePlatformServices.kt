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

package org.apache.solr.cli.testing

import com.github.ajalt.clikt.core.CliktError
import io.ktor.client.engine.HttpClientEngine
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.engine.mock.respondError
import io.ktor.client.engine.mock.toByteArray
import io.ktor.http.HttpHeaders
import io.ktor.http.HttpStatusCode
import io.ktor.http.headersOf
import kotlinx.io.IOException
import kotlinx.io.files.Path
import org.apache.solr.cli.domain.UserLimits
import org.apache.solr.cli.platform.CertificateInfo
import org.apache.solr.cli.platform.ExecutableFinder
import org.apache.solr.cli.platform.PlatformServices
import org.apache.solr.cli.platform.Privileges
import org.apache.solr.cli.platform.UserLimitsReader
import org.apache.solr.cli.service.LaunchdHost
import org.apache.solr.cli.service.ServiceHost
import org.apache.solr.cli.stream.StreamEngine
import org.apache.solr.cli.zk.ZkClient

/** A configurable [PlatformServices] for command tests. */
class FakePlatformServices(
  override val processes: FakeProcessManager = FakeProcessManager(),
) : PlatformServices {

  var elevated = false
  var userLimits: UserLimits? = null
  var javaVersion: Int? = 21

  /** MIME types by file name, for [guessMimeType]; other files are `application/octet-stream`. */
  var mimeTypes: Map<String, String> = emptyMap()

  /** Status code of `/admin/info/system`; 200 means Solr is up. */
  var solrStatus: HttpStatusCode = HttpStatusCode.OK

  /** Requested URLs of the HTTP client. */
  val requests = mutableListOf<String>()

  /** One request of the HTTP client. */
  class Call(val method: String, val url: String, val body: String, val authorization: String? = null, val bytes: ByteArray = body.encodeToByteArray())

  /** Every request of the HTTP client, with method and body. */
  val calls = mutableListOf<Call>()

  /** The body of the answer to a request; `null` gives the default answer. */
  var answer: (Call) -> String? = { null }

  /** Status code to fail a request with; `null` answers as usual. */
  var failWith: (Call) -> HttpStatusCode? = { null }

  /** Content type of the answer to a call; none if `null`. */
  var contentTypeOf: (Call) -> String? = { null }

  /** What [readStdin] returns. */
  var stdin: ByteArray = ByteArray(0)

  /** Requests for which the host does not answer at all, as if nothing listened there. */
  var unreachable: (Call) -> Boolean = { false }

  /** Owners of files by path; the CLI runs as `solr`. */
  val owners = mutableMapOf<String, String>()

  /** Ports that [isPortInUse] reports as taken. */
  val portsInUse = mutableSetOf<Int>()

  override val limits = object : UserLimitsReader {
    override fun read(): UserLimits? = userLimits
  }
  override val privileges = object : Privileges {
    override fun isElevated() = elevated
    override fun currentUser() = "solr"
    override fun ownerOf(path: String) = owners[path]
  }

  /** Executables [executables] does not find. */
  val missingExecutables = mutableSetOf<String>()

  /** The systemd host of `service`; `null` means the platform has no systemd. */
  override var serviceHost: ServiceHost? = null

  override var launchdHost: LaunchdHost? = null

  /** What [resolveAll] returns for a host; the host itself if absent. */
  val addresses = mutableMapOf<String, List<String>>()

  override fun resolveAll(host: String): List<String> = addresses[host] ?: listOf(host)

  /** Answers to four-letter commands as (host, port, word) to answer; unreachable if `null`. */
  var zkAnswer: (host: String, port: Int, word: String) -> String? = { _, _, _ -> null }

  override suspend fun zkFourLetterWord(host: String, port: Int, word: String): String? = zkAnswer(host, port, word)

  override val executables = object : ExecutableFinder {
    override fun find(name: String): String? = "/usr/bin/$name".takeIf { name !in missingExecutables }
  }

  override fun httpEngine(): HttpClientEngine = MockEngine { request ->
    requests += request.url.toString()
    val bytes = request.body.toByteArray()
    val call = Call(request.method.value, request.url.toString(), bytes.decodeToString(), request.headers[HttpHeaders.Authorization], bytes)
    calls += call
    if (unreachable(call)) throw IOException("Connection refused: ${request.url.host}")
    failWith(call)?.let { return@MockEngine respondError(it) }
    val headers = contentTypeOf(call)?.let { headersOf(HttpHeaders.ContentType, it) } ?: headersOf()
    if (solrStatus.value < 300) respond(answer(call) ?: """{"mode":"solrcloud"}""", solrStatus, headers) else respondError(solrStatus)
  }

  override suspend fun isPortInUse(port: Int): Boolean = port in portsInUse

  /** The ZooKeeper every [zkClient] call returns. */
  val zk = FakeZkClient()

  /** Connection strings [zkClient] was called with. */
  val zkConnections = mutableListOf<String>()

  /** The ZooKeeper credentials and ACL options [zkClient] was called with. */
  val zkCredsAndAcls = mutableListOf<List<String>>()

  override suspend fun zkClient(connectionString: String, timeoutMs: Int, compressionMinBytes: Int, credsAndAcls: List<String>): ZkClient {
    zkConnections += connectionString
    zkCredsAndAcls += credsAndAcls
    return zk
  }

  /** Directories [createSelfSignedStores] was called for. */
  val selfSignedStores = mutableListOf<String>()

  /** The hosts of every [createSelfSignedStores] call. */
  val selfSignedHosts = mutableListOf<List<String>>()

  override suspend fun createSelfSignedStores(dir: String, password: String, hosts: List<String>, validityDays: Int): String {
    selfSignedStores += dir
    selfSignedHosts += hosts
    return "subject=CN=${hosts.first()}"
  }

  /** The certificates [certificates] returns, by store path. */
  val stores = mutableMapOf<String, List<CertificateInfo>>()

  override suspend fun certificates(path: String, type: String, password: String?) = stores[path] ?: throw CliktError("Cannot read the store $path")

  /** Every [importCertificates] call as store path, PEM file and alias. */
  val imports = mutableListOf<Triple<String, String, String>>()

  override suspend fun importCertificates(path: String, type: String, password: String, pemFile: String, alias: String): List<String> {
    imports += Triple(path, pemFile, alias)
    return listOf("CN=Example CA")
  }

  override val tempDir = "/tmp"
  override fun absolutePath(path: String) = path
  override fun guessMimeType(file: String) = mimeTypes[Path(file).name] ?: "application/octet-stream"
  override suspend fun readStdin(): ByteArray = stdin

  /** Lines the user types, in order; none left is the end of input. */
  override var interactive = false

  val lines = ArrayDeque<String>()

  override fun readLine(): String? = lines.removeFirstOrNull()

  /** Passwords the user types, in order. */
  val passwords = ArrayDeque<String>()

  override fun readPassword(prompt: String): String? = passwords.removeFirstOrNull()

  /** Tuples every expression run by [localStreams] emits. */
  var localTuples: List<Map<String, Any?>> = emptyList()

  /** Expression, connection and credentials of every local run. */
  val localRuns = mutableListOf<Triple<String, String, String?>>()

  override fun localStreams(connection: String, credentials: String?): StreamEngine = object : StreamEngine {
    override suspend fun run(expression: String, emit: (Map<String, Any?>) -> Unit) {
      localRuns += Triple(expression, connection, credentials)
      localTuples.forEach(emit)
    }
  }
  override suspend fun javaMajorVersion(javaExecutable: String): Int? = javaVersion

  /** Every [writeZip] call: file to its entries. */
  val zips = mutableMapOf<String, Map<String, String>>()

  override suspend fun writeZip(file: String, entries: List<Pair<String, ByteArray>>) {
    zips[file] = entries.associate { (name, content) -> name to content.decodeToString() }
  }
}
