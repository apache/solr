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

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.apache.solr.client.solrj.request.SchemaDesignerApi;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;
import org.openqa.selenium.StaleElementReferenceException;
import org.openqa.selenium.WebElement;

/**
 * Happy-path test of the Schema Designer screen: create a new schema, paste a sample document and
 * let the designer analyze it, then add and delete a field.
 *
 * <p>The Analyze action remains disabled until creation of the mutable schema has completed, so a
 * fast user cannot race the prep and analyze requests.
 */
public class AdminUiSchemaDesignerTest extends AdminUiTestBase {

  @Test
  public void testDesignSchemaFromSampleDocument() throws Exception {
    openPage("~schema-designer", By.id("designer"));
    waitUntil(
        "the language choices have loaded",
        () ->
            !driver.findElements(By.cssSelector("#languages option[value='string:en']")).isEmpty());

    // create a new schema via the dialog
    click(By.cssSelector("#designer #add"));
    WebElement schemaName = waitFor(By.id("add_schema"));
    schemaName.clear();
    schemaName.sendKeys("uidesigned");
    click(By.xpath("//button[@ng-click='addSchema()']"));

    // paste a sample document and analyze it
    WebElement sampleDocs = waitFor(By.cssSelector("#sample-docs textarea#document"));
    sampleDocs.clear();
    sampleDocs.sendKeys(
        "[{\"id\":\"1\",\"designer_title\":\"Hello Designer\",\"designer_released\":\"2004-02-20\",\"designer_genre_s\":\"drama\"}]");
    click(By.cssSelector("#analyze:not([disabled])"));

    waitForPageContains("designer_title");
    assertNoSevereConsoleErrors();

    // a field the *_s dynamic field matches is listed with its pattern and can't be deleted
    By genreNode = By.id("field/designer_genre_s_anchor");
    assertTrue(waitFor(genreNode).getText().contains("designer_genre_s (*_s)"));
    click(genreNode);
    assertTrue(waitFor(By.id("dynamicFieldMatchNote")).isDisplayed());
    assertFalse(driver.findElement(By.id("deleteSelected")).isDisplayed());

    // configoverlay.json is listed under Files, but can't be edited
    ((JavascriptExecutor) driver)
        .executeScript("$('#schemaJsTree').jstree(true).open_node('files');");
    click(By.id("files/configoverlay.json_anchor"));
    assertTrue(waitFor(By.id("read-only-file-note")).isDisplayed());
    assertNotNull(driver.findElement(By.id("file-node-text")).getAttribute("readonly"));
    assertFalse(driver.findElement(By.id("save-file")).isDisplayed());

    // the date-only value needs a parse processor, which Show Changes lists
    click(By.cssSelector("button.diff-button"));
    String configChanges =
        waitForTextContains(By.id("config-diff"), "updateProcessor/schema-designer-parse-date");
    assertTrue(configChanges.contains("Field guessing (update.autoCreateFields)"));
    // the sample has no child documents, so nested documents are off
    assertTrue(
        waitForTextContains(By.id("fields-removed"), "_root_")
            .contains("_root_: string (removed because nested documents are off)"));
    click(By.xpath("//div[@id='show-diff-dialog']//button[@ng-click='toggleDiff()']"));
    waitUntil(
        "the Show Changes dialog is closed",
        () -> !driver.findElement(By.id("show-diff-dialog")).isDisplayed());

    click(By.cssSelector("#schemaJsTree > ul > li > .jstree-anchor"));
    var languages = waitFor(By.id("languages"));
    for (var option : languages.findElements(By.tagName("option"))) {
      if (option.isSelected() != "French".equals(option.getText())) {
        option.click();
      }
    }
    click(By.cssSelector("#analyze:not([disabled])"));
    waitUntil(
        "the selected language is saved",
        () -> {
          try {
            var info = new SchemaDesignerApi.GetInfo("uidesigned").process(cluster.getSolrClient());
            return List.of("fr").equals(info.languages);
          } catch (Exception e) {
            throw new RuntimeException(e);
          }
        });
    // The server saves the language before it finishes analyzing; wait for the UI to load the
    // response (and the new schema version) or the add below is rejected as out-of-date.
    waitFor(By.cssSelector("#analyze:not([disabled])"));

    // add a field through the UI
    click(By.cssSelector("#addField"));
    setText(By.id("add_name"), "extra_test_field");
    click(By.xpath("//button[@ng-click='addField()']"));

    waitForPageContains("extra_test_field");
    // After an add, the designer reloads the schema and then selects the new field, which
    // resets any pending delete confirmation; wait for that before deleting.
    waitUntil(
        "the added field is selected",
        () ->
            Boolean.TRUE.equals(
                ((JavascriptExecutor) driver)
                    .executeScript(
                        "var s = angular.element(document.getElementById('deleteSelected'))"
                            + ".scope(); return !!s.selectedNode"
                            + " && s.selectedNode.name === 'extra_test_field';")));
    assertNoSevereConsoleErrors();

    // delete it again; the delete needs a confirmation
    By fieldNode = By.id("field/extra_test_field_anchor");
    click(fieldNode);
    click(By.id("deleteSelected"));
    click(By.id("confirmDeleteButton"));

    waitForPageContains("Deleted field extra_test_field.");
    waitUntil(
        "extra_test_field is gone from the tree", () -> driver.findElements(fieldNode).isEmpty());
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testLanguageChoicesFollowMultilingualSchema() throws Exception {
    ensureCloudCluster();
    var service = cluster.getJettySolrRunner(0).getCoreContainer().getConfigSetService();
    // listing the designer configs uploads _multilingual on first use
    new SchemaDesignerApi.ListDesignerConfigs().process(cluster.getSolrClient());
    byte[] original = service.downloadFileFromConfig("_multilingual", "managed-schema.xml");
    String schema =
        new String(original, StandardCharsets.UTF_8)
            .replace(
                "</schema>",
                "<fieldType name=\"text_uk\" class=\"solr.TextField\">"
                    + "<analyzer><tokenizer name=\"standard\"/></analyzer></fieldType></schema>");
    try {
      service.uploadFileToConfig(
          "_multilingual", "managed-schema.xml", schema.getBytes(StandardCharsets.UTF_8), true);
      var choices = new SchemaDesignerApi.ListDesignerConfigs().process(cluster.getSolrClient());
      String label =
          choices.availableLanguages.stream()
              .filter(language -> "uk".equals(language.code))
              .findFirst()
              .orElseThrow()
              .name;

      openPage("~schema-designer", By.id("designer"));
      waitUntil(
          "the new schema language appears in the selector",
          () -> {
            try {
              return driver.findElements(By.cssSelector("#languages option")).stream()
                  .anyMatch(option -> label.equals(option.getDomProperty("textContent")));
            } catch (StaleElementReferenceException e) {
              return false; // the options were re-rendered; look again
            }
          });
      assertNoSevereConsoleErrors();
    } finally {
      service.uploadFileToConfig("_multilingual", "managed-schema.xml", original, true);
    }
  }

  @Test
  public void testLanguageSelectionDisabledWithoutMultilingual() throws Exception {
    ensureCloudCluster();
    // simulate the slim distribution: no _multilingual in ZooKeeper nor bundled on disk
    var service = cluster.getJettySolrRunner(0).getCoreContainer().getConfigSetService();
    if (service.checkConfigExists("_multilingual")) {
      service.deleteConfig("_multilingual");
    }
    String installDir = System.getProperty("solr.install.dir");
    System.setProperty("solr.install.dir", createTempDir().toString());
    try {
      openPage("~schema-designer", By.id("designer"));
      waitUntil(
          "the configset list has loaded",
          () ->
              driver.findElements(By.cssSelector("#copy_schema option")).stream()
                  .anyMatch(option -> "_default".equals(option.getDomProperty("textContent"))));
      waitUntil(
          "language selection is disabled",
          () -> !driver.findElements(By.cssSelector("#languages[disabled]")).isEmpty());
      assertNoSevereConsoleErrors();
    } finally {
      System.setProperty("solr.install.dir", installDir);
    }
  }
}
