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

import org.junit.Before;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;

/**
 * Browser coverage for the Admin UI live-node picker: selecting another node, verifying node-scoped
 * screens follow that target, restoring the selection from sessionStorage across reload, and
 * confirming the picker stays hidden in standalone mode (covered separately).
 */
public class AdminUiNodePickerTest extends AdminUiTestBase {

  private static final By DASHBOARD_NODE = By.cssSelector("#content #index .node dd");
  private static final String CORE_COLLECTION = "pickercore";

  @Before
  public void clearPersistedNodeSelection() {
    ensureCloudCluster();
    driver.get(baseUrl + "/index.html#/");
    waitFor(By.id("node-selector-item"));
    ((JavascriptExecutor) driver)
        .executeScript("sessionStorage.removeItem('adminui.selectedNode');");
  }

  private void selectNode(String nodeName) {
    chosenSelect("node_selector_select", nodeName);
  }

  @Test
  public void testCloudLandingShowsNodesAndEmptyNodeSelector() {
    driver.get(baseUrl + "/index.html#/");
    waitFor(By.id("node-selector-item"));
    ((JavascriptExecutor) driver)
        .executeScript("sessionStorage.removeItem('adminui.selectedNode');");
    driver.navigate().refresh();
    waitFor(By.id("nodes-table"));
    waitFor(By.id("node-selector-item"));
    String pickerText = waitFor(By.id("node_selector_select_chosen")).getText();
    assertTrue(
        "empty picker should show Node Selector placeholder, got: " + pickerText,
        pickerText.contains("Node Selector"));
    assertFalse(
        "node prompt stays off the cluster Nodes page",
        driver.findElement(By.id("select-node-prompt")).isDisplayed());

    click(By.cssSelector("#menu #index a"));
    waitFor(By.id("select-node-prompt"));
    assertTrue(driver.findElement(By.id("select-node-prompt")).isDisplayed());

    String remoteNode = cluster.getJettySolrRunner(1).getNodeName();
    selectNode(remoteNode);
    waitForTextContains(DASHBOARD_NODE, remoteNode);
    assertFalse(driver.findElement(By.id("select-node-prompt")).isDisplayed());
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testSelectRemoteNodeUpdatesDashboardAndPersistsAcrossReload() throws Exception {
    String localNode = cluster.getJettySolrRunner(0).getNodeName();
    String remoteNode = cluster.getJettySolrRunner(1).getNodeName();

    openPage("", By.id("index"));
    waitFor(By.id("node-selector-item"));
    waitForTextContains(DASHBOARD_NODE, localNode);
    waitFor(By.id("selected-node-badge"));

    selectNode(remoteNode);

    waitForTextContains(DASHBOARD_NODE, remoteNode);
    waitForTextContains(By.cssSelector("#selected-node-badge .badge-value"), remoteNode);
    assertTrue(
        "badge should mark remote targeting",
        waitFor(By.id("selected-node-badge")).getAttribute("class").contains("remote"));

    driver.navigate().refresh();
    waitFor(By.cssSelector("#content #index"));
    waitForTextContains(DASHBOARD_NODE, remoteNode);
    waitForTextContains(By.cssSelector("#selected-node-badge .badge-value"), remoteNode);
    assertTrue(waitFor(By.id("selected-node-badge")).getAttribute("class").contains("remote"));

    assertNoSevereConsoleErrors();
  }

  @Test
  public void testNodeSelectionSurvivesInAppNavigation() {
    String remoteNode = cluster.getJettySolrRunner(1).getNodeName();

    openPage("", By.id("index"));
    waitFor(By.id("node-selector-item"));
    selectNode(remoteNode);
    waitForTextContains(DASHBOARD_NODE, remoteNode);

    click(By.cssSelector("#menu #java-properties a"));
    waitFor(By.id("java-properties"));
    waitFor(By.cssSelector("#java-properties li"));
    waitForTextContains(By.cssSelector("#selected-node-badge .badge-value"), remoteNode);
    assertTrue(waitFor(By.id("selected-node-badge")).getAttribute("class").contains("remote"));
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCorePageWithoutNodeSelectionTargetsLocalNode() throws Exception {
    createFixtureCollection(CORE_COLLECTION, 1, 1);
    String coreName = coreNameOnNode0(CORE_COLLECTION);
    String localNode = cluster.getJettySolrRunner(0).getNodeName();

    // Boot the app directly on the core page with no node selected (cleared in @Before), as a
    // bookmark or a fresh login does; openPage() would pick the local node first. Leave the
    // page first: a hash-only change keeps the running app, whose remote node selection from
    // an earlier test redirects the core page to the dashboard.
    driver.get("about:blank");
    driver.get(baseUrl + "/index.html#/" + coreName + "/plugins");

    waitFor(By.cssSelector("#plugins #navigation a[rel]"));
    assertFalse(
        "a core page should not ask for a node",
        driver.findElement(By.id("select-node-prompt")).isDisplayed());
    waitForTextContains(By.id("node_selector_select_chosen"), localNode);
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testLoggingLevelsHidesNodeBadge() {
    String remoteNode = cluster.getJettySolrRunner(1).getNodeName();

    openPage("", By.id("index"));
    waitFor(By.id("node-selector-item"));
    selectNode(remoteNode);

    click(By.cssSelector("#menu #logging a"));
    waitFor(By.id("logging"));
    click(By.cssSelector("#menu #logging .level a"));
    waitFor(By.id("loggingtree"));

    assertFalse(
        "Node badge should stay hidden on logging levels",
        driver.findElement(By.id("selected-node-badge")).isDisplayed());
    assertNoSevereConsoleErrors();
  }
}
