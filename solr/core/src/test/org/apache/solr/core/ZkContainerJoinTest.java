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
package org.apache.solr.core;

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.cloud.DefaultZkACLProvider;
import org.apache.solr.common.cloud.DigestZkACLProvider;
import org.junit.Test;

/** Tests how an embedded ZK quorum node finds itself in zkHost and joins the ensemble. */
public class ZkContainerJoinTest extends SolrTestCase {

  private static final String CONFIG =
      """
      server.1=localhost:29993:30003:participant;0.0.0.0:29983
      server.2=localhost:30093:30103:participant;0.0.0.0:30083
      version=10000001b
      """;

  @Test
  public void testFreeIdHasNoHolder() {
    assertNull(
        ZkContainer.joinIdHolder(CONFIG, "server.3=localhost:30193:30203:participant;30183"));
  }

  @Test
  public void testIdHeldByAnotherNode() {
    String joining = "server.2=otherhost:30093:30103:participant;30083";
    String holder = ZkContainer.joinIdHolder(CONFIG, joining);
    assertEquals("server.2=localhost:30093:30103:participant;0.0.0.0:30083", holder);
    assertFalse(ZkContainer.sameServer(holder, joining));
  }

  @Test
  public void testIdAlreadyHeldByThisNode() {
    String joining = "server.2=localhost:30093:30103:participant;30083";
    String holder = ZkContainer.joinIdHolder(CONFIG, joining);
    assertTrue(ZkContainer.sameServer(holder, joining));
  }

  @Test
  public void testIdPrefixDoesNotMatchLongerId() {
    String config = "server.12=localhost:30093:30103:participant;0.0.0.0:30083\n";
    assertNull(
        ZkContainer.joinIdHolder(config, "server.1=localhost:29993:30003:participant;29983"));
  }

  @Test
  public void testConfigVersion() {
    assertEquals(0x10000001bL, ZkContainer.configVersion(CONFIG));
    assertEquals(-1L, ZkContainer.configVersion("server.1=localhost:1:2:participant;3\n"));
  }

  @Test
  public void testFindsSelfByAdvertisedHost() {
    List<String> hosts = List.of("localhost", "myhost", "localhost");
    List<Integer> ports = List.of(9983, 10083, 10183);
    assertEquals(2, ZkContainer.findSelfInZkHost(hosts, ports, "myhost", 10083));
  }

  @Test
  public void testFindsSelfByLocalHostOnOwnPort() {
    // A node advertising its hostname still finds a "localhost" entry on its ZK port.
    List<String> hosts = List.of("localhost", "localhost", "localhost");
    List<Integer> ports = List.of(9983, 10083, 10183);
    assertEquals(2, ZkContainer.findSelfInZkHost(hosts, ports, "some-advertised-name", 10083));
  }

  @Test
  public void testNoSelfWhenOwnPortIsOnlyOnRemoteHosts() {
    List<String> hosts = List.of("remote-a.invalid", "remote-b.invalid");
    List<Integer> ports = List.of(9983, 9983);
    assertEquals(-1, ZkContainer.findSelfInZkHost(hosts, ports, "localhost", 9983));
  }

  @Test
  public void testNoSelfWhenSeveralLocalEntriesShareOwnPort() {
    List<String> hosts = List.of("localhost", "127.0.0.1");
    List<Integer> ports = List.of(9983, 9983);
    assertEquals(-1, ZkContainer.findSelfInZkHost(hosts, ports, "other", 9983));
  }

  @Test
  public void testLocalHostDetection() {
    assertTrue(ZkContainer.isLocalHost("localhost"));
    assertTrue(ZkContainer.isLocalHost("127.0.0.1"));
    assertFalse(ZkContainer.isLocalHost("no-such-host.invalid"));
  }

  @Test
  public void testLoopbackNames() {
    assertTrue(ZkContainer.isLoopbackName("localhost"));
    assertTrue(ZkContainer.isLoopbackName("127.0.0.1"));
    assertTrue(ZkContainer.isLoopbackName("::1"));
    // A hostname is never a loopback name, even where /etc/hosts maps it to 127.0.1.1.
    assertFalse(ZkContainer.isLoopbackName("solr1"));
    assertFalse(ZkContainer.isLoopbackName("10.0.0.5"));
  }

  @Test
  public void testLoopbackOrUnresolvableHostIsNotNonLoopbackLocal() {
    assertFalse(ZkContainer.resolvesOnlyToNonLoopbackLocal("localhost"));
    assertFalse(ZkContainer.resolvesOnlyToNonLoopbackLocal("127.0.0.1"));
    assertFalse(ZkContainer.resolvesOnlyToNonLoopbackLocal("no-such-host.invalid"));
  }

  @Test
  public void testDefaultAclProviderIsAllowed() {
    assertNull(ZkContainer.configuredZkAclProvider(cloudConfig(null)));
    assertNull(
        ZkContainer.configuredZkAclProvider(cloudConfig(DefaultZkACLProvider.class.getName())));
  }

  @Test
  public void testSecureAclProviderIsReported() {
    String provider = DigestZkACLProvider.class.getName();
    assertEquals(provider, ZkContainer.configuredZkAclProvider(cloudConfig(provider)));
  }

  private static CloudConfig cloudConfig(String aclProvider) {
    return new CloudConfig.CloudConfigBuilder("localhost", 8983)
        .setZkACLProviderClass(aclProvider)
        .build();
  }
}
