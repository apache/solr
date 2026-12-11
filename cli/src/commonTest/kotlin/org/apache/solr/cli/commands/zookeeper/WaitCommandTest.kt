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

package org.apache.solr.cli.commands.zookeeper

import kotlin.test.Test
import kotlin.test.assertContains
import kotlin.test.assertEquals
import kotlinx.coroutines.runBlocking
import org.apache.solr.cli.runCli
import org.apache.solr.cli.testing.FakePlatformServices
import org.apache.solr.cli.zk.zkHostAndPort
import org.apache.solr.cli.zk.zkMode

class WaitCommandTest {

  private val platform = FakePlatformServices()

  private fun wait(vararg args: String): Pair<Int, String> = runBlocking {
    val out = StringBuilder()
    val code = runCli(listOf("zk", "wait") + args, env = emptyMap(), out = { out.append(it) }, err = { out.append(it) }, platform = platform)
    code to out.toString()
  }

  private fun srvr(mode: String) = "Zookeeper version: 3.9.4\nLatency min/avg/max: 0/0.0/0\nMode: $mode\nNode count: 5\n"

  @Test
  fun theLeaderBehindAHeadlessServiceIsFound() {
    platform.addresses["zk-headless"] = listOf("192.0.2.1", "192.0.2.2")
    platform.zkAnswer = { host, port, word ->
      check(word == "srvr" && port == 2181)
      if (host == "192.0.2.2") srvr("leader") else srvr("follower")
    }
    val (code, out) = wait("-z", "zk-headless:2181/solr", "--verbose")
    assertEquals(0, code, out)
    assertContains(out, "zk-headless:2181 (192.0.2.1:2181) is a follower.")
    assertContains(out, "ZooKeeper is ready: 192.0.2.2:2181 of zk-headless:2181 is the leader.")
  }

  @Test
  fun aStandaloneServerIsReady() {
    platform.zkAnswer = { _, port, _ -> if (port == 2182) srvr("standalone") else null }
    val (code, out) = wait("-z", "a:2181,b:2182")
    assertEquals(0, code, out)
    assertContains(out, "b:2182 is the standalone")
  }

  @Test
  fun itGivesUpAfterMaxWait() {
    var asked = 0
    platform.zkAnswer = { _, _, _ ->
      asked++
      "This ZooKeeper instance is not currently serving requests\n"
    }
    val (code, out) = wait("-z", "zk:2181", "--max-wait", "1", "--interval", "0.2")
    assertEquals(1, code, out)
    assertContains(out, "ZooKeeper at zk:2181 has no leader after 1 seconds; giving up.")
    check(asked > 1) { "asked only $asked times" }
  }

  @Test
  fun answersAndAddressesAreParsed() {
    assertEquals("leader", zkMode(srvr("leader")))
    assertEquals(null, zkMode("This ZooKeeper instance is not currently serving requests"))
    assertEquals(null, zkMode(""))
    assertEquals("zk" to 2181, zkHostAndPort("zk"))
    assertEquals("zk" to 2182, zkHostAndPort("zk:2182"))
    assertEquals("2001:DB8::1" to 2181, zkHostAndPort("[2001:DB8::1]"))
    assertEquals("2001:DB8::1" to 2190, zkHostAndPort("[2001:DB8::1]:2190"))
  }
}
