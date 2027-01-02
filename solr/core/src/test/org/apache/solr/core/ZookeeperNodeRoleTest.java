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

import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.junit.Before;
import org.junit.Test;

/** Tests the ZooKeeper node role alongside the existing node roles. */
public class ZookeeperNodeRoleTest extends SolrTestCase {
  @Before
  public void disableEmbeddedZooKeeper() {
    System.setProperty(ZkContainer.ZK_SERVER_ENABLED_PROP, "false");
  }

  @Test
  public void testZooKeeperRoleDefaultsToOff() {
    NodeRoles roles = new NodeRoles(null);
    assertEquals(NodeRoles.MODE_OFF, roles.getRoleMode(NodeRoles.Role.ZOOKEEPER));
    assertEquals(NodeRoles.MODE_ON, roles.getRoleMode(NodeRoles.Role.DATA));
    assertEquals(NodeRoles.MODE_ALLOWED, roles.getRoleMode(NodeRoles.Role.OVERSEER));
  }

  @Test
  public void testZooKeeperRolePreservesOtherRoles() {
    System.setProperty(ZkContainer.ZK_SERVER_ENABLED_PROP, "true");
    NodeRoles roles = new NodeRoles("data:off,overseer:preferred");
    assertEquals(NodeRoles.MODE_ON, roles.getRoleMode(NodeRoles.Role.ZOOKEEPER));
    assertEquals(NodeRoles.MODE_OFF, roles.getRoleMode(NodeRoles.Role.DATA));
    assertEquals(NodeRoles.MODE_PREFERRED, roles.getRoleMode(NodeRoles.Role.OVERSEER));
  }

  @Test
  public void testEmbeddedZooKeeperKeepsDefaultRoles() {
    System.setProperty(ZkContainer.ZK_SERVER_ENABLED_PROP, "true");
    NodeRoles roles = new NodeRoles(null);
    assertEquals(NodeRoles.MODE_ON, roles.getRoleMode(NodeRoles.Role.ZOOKEEPER));
    assertEquals(NodeRoles.MODE_ON, roles.getRoleMode(NodeRoles.Role.DATA));
    assertEquals(NodeRoles.MODE_ALLOWED, roles.getRoleMode(NodeRoles.Role.OVERSEER));
  }

  @Test
  public void testZooKeeperRoleCannotBeSetInRolesString() {
    for (String roles : new String[] {"data:on,zookeeper:on", "zookeeper:off", "zookeeper:x"}) {
      SolrException error = assertThrows(SolrException.class, () -> new NodeRoles(roles));
      assertTrue(
          error.getMessage(), error.getMessage().contains(ZkContainer.ZK_SERVER_ENABLED_PROP));
    }
  }
}
