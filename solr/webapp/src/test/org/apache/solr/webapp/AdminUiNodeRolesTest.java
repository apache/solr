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
package org.apache.solr.webapp;

import java.util.List;
import java.util.stream.Collectors;
import org.apache.solr.core.NodeRoles;
import org.apache.solr.embedded.JettySolrRunner;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.WebElement;

/** Browser coverage for the node-role badges on the Cloud → Nodes screen. */
public class AdminUiNodeRolesTest extends AdminUiTestBase {

  private static String coordinatorNode;

  @BeforeClass
  public static void startCoordinatorNode() throws Exception {
    ensureCloudCluster();
    // read once when the node's CoreContainer is created; restored after the class
    System.setProperty(NodeRoles.NODE_ROLES_PROP, "coordinator:on,data:off");
    JettySolrRunner jetty = cluster.startJettySolrRunner();
    System.clearProperty(NodeRoles.NODE_ROLES_PROP);
    cluster.waitForNode(jetty, 30);
    coordinatorNode = jetty.getNodeName();
  }

  @Test
  public void testBadgesShowOnlyNonDefaultRoles() throws InterruptedException {
    openPage("~cloud?view=nodes", By.id("nodes-table"));
    waitUntil(
        "the coordinator node shows its role badges", () -> !badgesFor(coordinatorNode).isEmpty());

    assertEquals(
        List.of("coordinator: on", "data: off", "overseer: disallowed"),
        badgesFor(coordinatorNode).stream().sorted().collect(Collectors.toList()));
    for (int i = 0; i < 2; i++) {
      String defaultNode = cluster.getJettySolrRunner(i).getNodeName();
      assertTrue(
          "a node started with default roles has no badges: " + defaultNode,
          badgesFor(defaultNode).isEmpty());
    }
    assertNoSevereConsoleErrors();
  }

  /** Texts of the visible role badges in the row of the given node. */
  private static List<String> badgesFor(String nodeName) {
    String port = nodeName.substring(nodeName.indexOf(':') + 1);
    for (WebElement row : driver.findElements(By.cssSelector("#nodes-table tbody tr"))) {
      List<WebElement> names = row.findElements(By.cssSelector(".node-name"));
      if (!names.isEmpty() && names.get(0).getText().equals(port)) {
        return row.findElements(By.cssSelector(".node-role")).stream()
            .filter(WebElement::isDisplayed)
            .map(WebElement::getText)
            .collect(Collectors.toList());
      }
    }
    return List.of();
  }
}
