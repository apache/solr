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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.common.SolrInputDocument;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.WebElement;

/**
 * Verifies the per-collection analysis/files/segments/plugins/overview screens against a fixture
 * collection with indexed documents. Screens with their own write actions have dedicated test
 * classes (query, documents, schema, paramsets).
 */
public class AdminUiCollectionScreensTest extends AdminUiTestBase {

  private static final String COLLECTION = "books";
  private static final int NUM_DOCS = 4;

  @BeforeClass
  public static void setupCollection() throws Exception {
    createFixtureCollection(COLLECTION, 1, 1);
    SolrClient client = cluster.getSolrClient(COLLECTION);
    for (int i = 1; i <= NUM_DOCS; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", Integer.toString(i));
      doc.addField("title_txt", "Book number " + i);
      client.add(doc);
    }
    client.commit();
  }

  @Test
  public void testAnalysisScreenAnalyzesText() {
    openPage(COLLECTION + "/analysis", By.id("analysis-holder"));
    chosenSelect("type_or_name", "text_general");
    WebElement indexText = waitFor(By.id("analysis_fieldvalue_index"));
    indexText.clear();
    indexText.sendKeys("Running QUICKLY");
    click(By.cssSelector("#field-analysis button[type=submit]"));
    // text_general tokenizes and lowercases
    waitForPageContains("running");
    waitForPageContains("quickly");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testAnalysisScreenListsSchemaFieldsAndTypes() throws Exception {
    openPage(COLLECTION + "/analysis", By.id("analysis-holder"));
    waitUntil(
        "the field/type picker should list the schema's fields, dynamic fields and types",
        () -> {
          List<String> options =
              driver.findElements(By.cssSelector("#type_or_name option")).stream()
                  .map(o -> o.getAttribute("textContent").trim())
                  .collect(Collectors.toList());
          return options.contains("id")
              && options.contains("*_txt")
              && options.contains("text_general");
        });
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testAnalysisScreenAnalyzesDynamicFieldFromUrl() {
    // analysis.dynamicfield is resolved to its field type from the loaded schema
    openPage(
        COLLECTION + "/analysis?analysis.dynamicfield=*_txt&analysis.fieldvalue=Running%20QUICKLY",
        By.id("analysis-holder"));
    waitForPageContains("running");
    waitForPageContains("quickly");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testFilesScreenShowsConfig() {
    openPage(COLLECTION + "/files", By.id("files"));
    waitForPageContains("solrconfig.xml");
    // open the file and check its content is rendered
    openPage(COLLECTION + "/files?file=solrconfig.xml", By.id("files"));
    waitForPageContains("luceneMatchVersion");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testSegmentsScreenShowsSegments() throws Exception {
    String coreName = coreNameOnNode0(COLLECTION);
    openPage(coreName + "/segments", By.id("segments"));
    waitUntil(
        "at least one segment should render after committing docs",
        () -> !driver.findElements(By.cssSelector("#segments #response li")).isEmpty());
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testPluginsScreenShowsStats() {
    String coreName = coreNameOnNode0(COLLECTION);
    openPage(coreName + "/plugins", By.id("plugins"));
    waitForPageContains("searcher");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCollectionOverviewShowsShard() {
    openPage(COLLECTION + "/collection-overview", By.id("dashboard"));
    waitForPageContains("shard1");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCollectionOverviewShowsSchemaMetadata() throws Exception {
    Map<?, ?> meta = schemaMeta(COLLECTION, params());
    String title = (String) meta.get("dc:title");
    String description = (String) meta.get("dc:description");
    assertNotNull("_default has a schema title", title);

    openPage(COLLECTION + "/collection-overview", By.id("dashboard"));
    String rows = "#collection .schema-meta .meta-table > tbody > tr:nth-child(%d) > td";
    waitForTextContains(By.cssSelector(String.format(Locale.ROOT, rows, 1)), title);
    waitForTextContains(By.cssSelector(String.format(Locale.ROOT, rows, 2)), description);
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCollectionOverviewHidesEmptySchemaMetadata() throws Exception {
    @SuppressWarnings("unchecked")
    Map<String, Object> original =
        new LinkedHashMap<>((Map<String, Object>) schemaMeta(COLLECTION, params()));
    try {
      new SchemaRequest.SetSchemaMeta(Map.of()).process(cluster.getSolrClient(), COLLECTION);
      assertTrue(schemaMeta(COLLECTION, params()).isEmpty());

      openPage(COLLECTION + "/collection-overview", By.id("dashboard"));
      // wait for the metadata response, which arrives separately from the collection details
      waitUntil(
          "the schema metadata should be loaded",
          () -> !driver.findElements(By.cssSelector("#collection .schema-meta.loaded")).isEmpty());
      assertFalse(driver.findElement(By.cssSelector("#collection .schema-meta")).isDisplayed());
      assertNoSevereConsoleErrors();
    } finally {
      new SchemaRequest.SetSchemaMeta(original).process(cluster.getSolrClient(), COLLECTION);
    }
  }

  @Test
  public void testCoreOverviewShowsStats() {
    String coreName = coreNameOnNode0(COLLECTION);
    openPage(coreName + "/core-overview", By.id("dashboard"));
    waitForPageContains("Num Docs");
    waitForTextContains(By.cssSelector("#statistics dd.index_max-doc"), Integer.toString(NUM_DOCS));
    waitForTextContains(By.cssSelector("#statistics dd.index_deleted-docs"), "0");
    assertFalse(driver.findElement(By.cssSelector("#statistics .message-container")).isDisplayed());
    waitForTextContains(By.cssSelector("#instance .content"), coreName);
    assertNoSevereConsoleErrors();
  }
}
