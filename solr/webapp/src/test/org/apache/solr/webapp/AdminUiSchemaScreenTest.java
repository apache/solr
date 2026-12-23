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
import java.util.Map;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.request.schema.AnalyzerDefinition;
import org.apache.solr.client.solrj.request.schema.FieldTypeDefinition;
import org.apache.solr.client.solrj.request.schema.SchemaRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;
import org.openqa.selenium.WebElement;

/**
 * Tests the Schema Browser screen: browsing fields and their flags, term info, adding/deleting
 * fields and copy-field rules through the UI dialogs, and showing and editing schema metadata (the
 * fixture uses a mutable managed schema).
 */
public class AdminUiSchemaScreenTest extends AdminUiTestBase {

  private static final String COLLECTION = "schemacoll";
  private static final String COPY_SOURCE = "ui_copy_source";
  private static final String COPY_DEST_ONE = "ui_copy_dest_one";
  private static final String COPY_DEST_TWO = "ui_copy_dest_two";

  /** A field that exists only as an instance of the {@code *_s} dynamic field. */
  private static final String DYNAMIC_INSTANCE = "ui_meta_s";

  /** The value in the first row of the selected item's metadata table: its description. */
  private static final String META_DESCRIPTION =
      "#schema .meta .meta-table > tbody > tr:first-child > td";

  /** The value in the given row of the schema's metadata table. */
  private static String schemaMetaRow(int row) {
    return "#related .schema-meta .meta-table > tbody > tr:nth-child(" + row + ") > td";
  }

  @BeforeClass
  public static void setupCollection() throws Exception {
    createFixtureCollection(COLLECTION, 1, 1);
    SolrClient client = cluster.getSolrClient(COLLECTION);
    for (int i = 1; i <= 3; i++) {
      SolrInputDocument doc = new SolrInputDocument();
      doc.addField("id", "doc" + i);
      doc.addField(DYNAMIC_INSTANCE, "value" + i);
      client.add(doc);
    }
    client.commit();
    for (String field : List.of(COPY_SOURCE, COPY_DEST_ONE, COPY_DEST_TWO)) {
      new SchemaRequest.AddField(Map.of("name", field, "type", "string", "multiValued", true))
          .process(cluster.getSolrClient(), COLLECTION);
    }
  }

  @Test
  public void testSchemaBrowserShowsFields() {
    openPage(COLLECTION + "/schema", By.id("schema"));
    // managed schema is editable, so the action buttons are shown
    waitFor(By.id("addField"));
    // known fields from the _default configset are browsable
    waitForPageContains("_version_");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testFieldDetailShowsFlagsAndTermInfo() throws Exception {
    // the id field of _default is indexed, stored and required per the schema API
    NamedList<Object> response = adminApi("/" + COLLECTION + "/schema/fields/id", params());
    Map<?, ?> field = (Map<?, ?>) response.get("field");
    assertEquals(Boolean.TRUE, field.get("indexed"));
    assertEquals(Boolean.TRUE, field.get("stored"));

    openPage(COLLECTION + "/schema?field=id", By.id("schema"));
    // the detail header shows the selected field name
    waitForTextContains(By.cssSelector("#schema span.name"), "id");
    // the flags matrix lists these properties for the field
    waitForPageContains("Indexed");
    waitForPageContains("Stored");

    // term info for the populated id field shows the indexed terms
    click(By.xpath("//button[@ng-click='toggleTerms()']"));
    waitForPageContains("doc1");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testAddAndDeleteFieldViaUi() throws Exception {
    String fieldName = "ui_added_field";
    openPage(COLLECTION + "/schema", By.id("schema"));

    click(By.id("addField"));
    WebElement nameInput = waitFor(By.id("add_name"));
    nameInput.clear();
    nameInput.sendKeys(fieldName);
    chosenSelect("add_type", "string");
    click(By.xpath("//button[@ng-click='addField()']"));

    waitUntil("field " + fieldName + " should exist in schema", () -> fieldExists(fieldName));

    // delete it again from the field detail view
    openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
    waitForTextContains(By.cssSelector("#schema span.name"), fieldName);
    click(By.xpath("//dd[contains(@class,'delete-field')]/button"));
    click(By.xpath("//div[contains(@class,'delete')]//button[@ng-click='delete()']"));

    waitUntil("field " + fieldName + " should be gone", () -> !fieldExists(fieldName));
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCopyFieldsUseDedicatedEndpoints() throws Exception {
    new SchemaRequest.AddCopyField(COPY_SOURCE, List.of(COPY_DEST_ONE), 100)
        .process(cluster.getSolrClient(), COLLECTION);
    try {
      openPage(COLLECTION + "/schema", By.id("schema"));
      openAddCopyFieldDialog();
      waitFor(By.id("add_source")).sendKeys(COPY_SOURCE);
      waitFor(By.id("add_dest")).sendKeys(COPY_DEST_TWO);
      waitFor(By.id("add_max_chars")).sendKeys("20");
      ((JavascriptExecutor) driver).executeScript("performance.clearResourceTimings();");
      click(By.xpath("//button[@ng-click='addCopyField()']"));

      waitUntil(
          "adding a copy rule should retain the source's existing destinations",
          () -> copyFieldDestinations().equals(List.of(COPY_DEST_ONE, COPY_DEST_TWO)));
      String copyFieldPath = "/api/collections/" + COLLECTION + "/schema/copyfields/" + COPY_SOURCE;
      assertBrowserRequested(copyFieldPath);
      var copyFields =
          new SchemaRequest.CopyFields(params("source.fl", COPY_SOURCE))
              .process(cluster.getSolrClient(), COLLECTION)
              .getCopyFields();
      assertEquals(
          List.of(
              Map.of("source", COPY_SOURCE, "dest", COPY_DEST_ONE, "maxChars", 100),
              Map.of("source", COPY_SOURCE, "dest", COPY_DEST_TWO, "maxChars", 20)),
          copyFields);

      openPage(COLLECTION + "/schema?field=" + COPY_SOURCE, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema span.name"), COPY_SOURCE);
      String destinationRow =
          "//dd[contains(@class,'copyfield')][.//a[normalize-space()='" + COPY_DEST_TWO + "']]";
      click(By.xpath(destinationRow + "//span[@ng-click='toggleDeleteCopyField(field)']"));
      ((JavascriptExecutor) driver).executeScript("performance.clearResourceTimings();");
      click(
          By.xpath(
              destinationRow + "//button[@ng-click='deleteCopyField(field, name, field.name)']"));

      waitUntil(
          "deleting a copy rule should retain the source's other destinations",
          () -> copyFieldDestinations().equals(List.of(COPY_DEST_ONE)));
      assertBrowserRequested(copyFieldPath + "/" + COPY_DEST_TWO);
      assertNoSevereConsoleErrors();
    } finally {
      List<String> destinations = copyFieldDestinations();
      if (!destinations.isEmpty()) {
        new SchemaRequest.DeleteCopyField(COPY_SOURCE, destinations)
            .process(cluster.getSolrClient(), COLLECTION);
      }
    }
  }

  @Test
  public void testDeleteWildcardCopyFieldFromDestination() throws Exception {
    assertDeleteWildcardCopyField("ui_copy_*", COPY_DEST_TWO, COPY_DEST_TWO, COPY_DEST_TWO);
  }

  @Test
  public void testDeleteWildcardCopyFieldFromSource() throws Exception {
    assertDeleteWildcardCopyField("ui_copy_*", COPY_DEST_TWO, COPY_SOURCE, COPY_DEST_TWO);
  }

  @Test
  public void testDeleteCopyFieldToDynamicFieldReference() throws Exception {
    String destination = "ui_copy_target_s";
    new SchemaRequest.AddCopyField(COPY_SOURCE, List.of(destination))
        .process(cluster.getSolrClient(), COLLECTION);
    try {
      openPage(COLLECTION + "/schema?field=" + COPY_SOURCE, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema span.name"), COPY_SOURCE);
      String row =
          "//dd[contains(@class,'copyfield')][.//a[normalize-space()='" + destination + "']]";
      waitFor(By.xpath(row));
      assertEquals(
          "an exact rule to a dynamic-field reference remains deletable",
          1,
          driver
              .findElements(By.xpath(row + "//span[@ng-click='toggleDeleteCopyField(field)']"))
              .size());
      click(By.xpath(row + "//span[@ng-click='toggleDeleteCopyField(field)']"));
      click(By.xpath(row + "//button[starts-with(@ng-click,'deleteCopyField(')]"));
      waitUntil("the exact rule should be deleted", () -> copyFieldDestinations().isEmpty());
      assertNoSevereConsoleErrors();
    } finally {
      if (!copyFieldDestinations().isEmpty()) {
        new SchemaRequest.DeleteCopyField(COPY_SOURCE, List.of(destination))
            .process(cluster.getSolrClient(), COLLECTION);
      }
    }
  }

  private void assertDeleteWildcardCopyField(
      String source, String destination, String selectedField, String displayedDestination)
      throws Exception {
    openPage(COLLECTION + "/schema", By.id("schema"));
    openAddCopyFieldDialog();
    waitFor(By.id("add_source")).sendKeys(source);
    waitFor(By.id("add_dest")).sendKeys(destination);
    click(By.xpath("//button[@ng-click='addCopyField()']"));
    waitUntil(
        "the wildcard rule should exist",
        () -> copyFieldDestinations(source).contains(destination));
    try {
      openPage(COLLECTION + "/schema?field=" + selectedField, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema span.name"), selectedField);
      String destinationRow =
          "//dd[contains(@class,'copyfield')][.//a[normalize-space()='"
              + displayedDestination
              + "']]";
      waitFor(By.xpath(destinationRow));
      assertTrue(
          "expanded wildcard matches must be read-only",
          driver
              .findElements(
                  By.xpath(destinationRow + "//span[@ng-click='toggleDeleteCopyField(field)']"))
              .isEmpty());
      openPage(COLLECTION + "/schema?field=" + destination, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema span.name"), destination);
      String sourceRow =
          "//dd[contains(@class,'copyfield')][.//a[normalize-space()='" + source + "']]";
      click(By.xpath(sourceRow + "//span[@ng-click='toggleDeleteCopyField(field)']"));
      ((JavascriptExecutor) driver).executeScript("performance.clearResourceTimings();");
      click(By.xpath(sourceRow + "//button[starts-with(@ng-click,'deleteCopyField(')]"));
      waitUntil(
          "the wildcard rule should be deleted", () -> copyFieldDestinations(source).isEmpty());
      assertBrowserRequested(
          "/api/collections/" + COLLECTION + "/schema/copyfields/" + source + "/" + destination);
      assertNoSevereConsoleErrors();
    } finally {
      if (!copyFieldDestinations(source).isEmpty()) {
        new SchemaRequest.DeleteCopyField(source, List.of(destination))
            .process(cluster.getSolrClient(), COLLECTION);
      }
    }
  }

  private void assertBrowserRequested(String path) throws Exception {
    waitUntil(
        "the browser should request " + path,
        () ->
            ((List<?>)
                    ((JavascriptExecutor) driver)
                        .executeScript(
                            "return performance.getEntriesByType('resource')"
                                + ".map(entry => new URL(entry.name).pathname);"))
                .contains(path));
  }

  @Test
  public void testCopyFieldRequiresSource() throws Exception {
    openPage(COLLECTION + "/schema", By.id("schema"));
    openAddCopyFieldDialog();
    waitFor(By.id("add_dest")).sendKeys(COPY_DEST_TWO);
    click(By.xpath("//button[@ng-click='addCopyField()']"));

    waitForTextContains(By.cssSelector("div[ng-repeat='error in addCopyFieldErrors']"), "source");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testCopyFieldRequiresDestination() throws Exception {
    openPage(COLLECTION + "/schema", By.id("schema"));
    openAddCopyFieldDialog();
    waitFor(By.id("add_source")).sendKeys(COPY_SOURCE);
    click(By.xpath("//button[@ng-click='addCopyField()']"));

    waitForTextContains(
        By.cssSelector("div[ng-repeat='error in addCopyFieldErrors']"), "destination");
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testFieldShowsDescriptionAndDerivedMetadata() throws Exception {
    Map<?, ?> meta =
        (Map<?, ?>)
            schemaItem("fields/id", "field", params("showSolrMetadata", "true")).get("meta");
    String description = (String) meta.get("dc:description");
    assertNotNull("_default describes the id field", description);
    assertNotNull("id is the uniqueKey, so Solr derives a role for it", meta.get("solr:role"));

    openPage(COLLECTION + "/schema?field=id", By.id("schema"));
    waitForTextContains(By.cssSelector(META_DESCRIPTION), description);
    waitForTextContains(
        By.cssSelector("#schema .meta .meta-table > tbody > tr.derived > th"), "solr:role");

    // the description is the tooltip of the left-bar link and of the picker option
    waitUntil(
        "the left-bar link of id has the description as its title",
        () ->
            description.equals(
                driver.findElement(By.cssSelector("#f-df-t dd.field a")).getAttribute("title")));
    waitUntil(
        "the picker option of id has the description as its title",
        () ->
            description.equals(
                driver
                    .findElement(By.cssSelector("#type_or_name option[value='string:field=id']"))
                    .getAttribute("title")));

    // the derived keys are read-only rows in the editor, and not part of the JSON
    click(By.cssSelector("#schema .meta button.meta-edit"));
    waitForTextContains(By.cssSelector(".meta-editor tr.derived > th"), "solr:role");
    String json = waitFor(By.id("meta_editor_json")).getAttribute("value");
    assertTrue(json, json.contains("dc:description"));
    assertFalse(json, json.contains("solr:"));
    click(By.cssSelector(".meta-editor button.reset"));

    // after Cancel, the editor opens again with the current metadata, not an empty box
    click(By.cssSelector("#schema .meta button.meta-edit"));
    assertEquals(json, waitFor(By.id("meta_editor_json")).getAttribute("value"));
    click(By.cssSelector(".meta-editor button.reset"));
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testUnprefixedDescriptionIsShown() throws Exception {
    String fieldName = "ui_meta_unprefixed";
    new SchemaRequest.AddField(
            Map.of(
                "name",
                fieldName,
                "type",
                "string",
                "meta",
                Map.of("description", "described without a prefix")))
        .process(cluster.getSolrClient(), COLLECTION);

    try {
      openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
      waitForTextContains(By.cssSelector(META_DESCRIPTION), "described without a prefix");
      assertNoSevereConsoleErrors();
    } finally {
      deleteFieldIfExists(fieldName);
    }
  }

  @Test
  public void testSchemaBlockShowsSchemaMetadata() throws Exception {
    Map<?, ?> meta = schemaMeta(COLLECTION, params());
    String title = (String) meta.get("dc:title");
    String description = (String) meta.get("dc:description");
    assertNotNull("_default has a schema title", title);

    openPage(COLLECTION + "/schema", By.id("schema"));
    waitForTextContains(By.cssSelector(schemaMetaRow(1)), title);
    waitForTextContains(By.cssSelector(schemaMetaRow(2)), description);

    // a map value, such as the derived solr:prefix, is a nested table with a row per key
    Map<?, ?> prefixes =
        (Map<?, ?>) schemaMeta(COLLECTION, params("showSolrMetadata", "true")).get("solr:prefix");
    assertFalse("Solr derives solr:prefix for the schema", prefixes.isEmpty());
    int row = 1;
    for (Map.Entry<?, ?> prefix : prefixes.entrySet()) {
      String cell = "#related .schema-meta .meta-subtable tr:nth-child(" + row++ + ") > ";
      waitForTextContains(By.cssSelector(cell + "th"), (String) prefix.getKey());
      waitForTextContains(By.cssSelector(cell + "td"), (String) prefix.getValue());
    }
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testDynamicFieldInstanceShowsInheritedMetadata() throws Exception {
    Map<?, ?> meta = (Map<?, ?>) schemaItem("dynamicfields/*_s", "dynamicField").get("meta");
    String description = (String) meta.get("dc:description");

    openPage(COLLECTION + "/schema?field=" + DYNAMIC_INSTANCE, By.id("schema"));
    waitForTextContains(By.cssSelector("#schema .meta .meta-inherited"), "*_s");
    waitForTextContains(By.cssSelector(META_DESCRIPTION), description);
    waitForTextContains(By.cssSelector("#schema .meta .meta-edit-hint"), "*_s");
    assertFalse(driver.findElement(By.cssSelector("#schema .meta button.meta-edit")).isDisplayed());
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testAddFieldWithMetadata() throws Exception {
    String fieldName = "ui_meta_added";
    try {
      openPage(COLLECTION + "/schema", By.id("schema"));
      click(By.id("addField"));
      setText(By.id("add_name"), fieldName);
      chosenSelect("add_type", "string");
      click(By.xpath("//a[@ng-click='showMeta=!showMeta']"));
      setText(By.id("add_meta_description"), "added from the UI");
      setText(By.id("add_meta_json"), "{\"dc:source\": \"ui test\"}");
      click(By.xpath("//button[@ng-click='addField()']"));

      waitUntil("field " + fieldName + " should exist in schema", () -> fieldExists(fieldName));
      Map<?, ?> meta = (Map<?, ?>) schemaItem("fields/" + fieldName, "field").get("meta");
      assertEquals("added from the UI", meta.get("dc:description"));
      assertEquals("ui test", meta.get("dc:source"));
      assertNoSevereConsoleErrors();
    } finally {
      deleteFieldIfExists(fieldName);
    }
  }

  @Test
  public void testAddFieldRejectsBadMetadata() throws Exception {
    String fieldName = "ui_meta_rejected";
    Map<String, String> jsonToError =
        Map.of(
            "{not json", "not valid JSON",
            "[1, 2]", "must be a JSON object",
            "{\"solr:role\": \"x\"}", "set by Solr",
            "{\"title\": \"a\", \"DC:title\": \"b\"}", "are the same key",
            "{\"description\": \"in the JSON\"}", "Description set twice");
    openPage(COLLECTION + "/schema", By.id("schema"));
    click(By.id("addField"));
    setText(By.id("add_name"), fieldName);
    chosenSelect("add_type", "string");
    click(By.xpath("//a[@ng-click='showMeta=!showMeta']"));
    setText(By.id("add_meta_description"), "in the input");
    for (Map.Entry<String, String> entry : jsonToError.entrySet()) {
      setText(By.id("add_meta_json"), entry.getKey());
      click(By.xpath("//button[@ng-click='addField()']"));
      waitForTextContains(By.cssSelector("div[ng-repeat='error in addErrors']"), entry.getValue());
    }
    assertFalse("no request was sent", fieldExists(fieldName));
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testEditFieldMetadataKeepsOtherProperties() throws Exception {
    String fieldName = "ui_meta_edited";
    new SchemaRequest.AddField(
            Map.of(
                "name",
                fieldName,
                "type",
                "string",
                "stored",
                false,
                "default",
                "fallback",
                "meta",
                Map.of("dc:description", "before")))
        .process(cluster.getSolrClient(), COLLECTION);
    try {
      Map<String, Object> before = withoutMeta(schemaItem("fields/" + fieldName, "field"));

      openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
      waitForTextContains(By.cssSelector(META_DESCRIPTION), "before");
      saveMetaInEditor(
          By.cssSelector("#schema .meta button.meta-edit"),
          "{\"dc:description\": \"after\", \"ext:rank\": 1}");
      waitForTextContains(By.cssSelector(".meta-editor .note.saved"), "No reindex needed");

      waitUntil(
          "the metadata of " + fieldName + " should change",
          () -> "after".equals(fieldMetaValue(fieldName, "dc:description")));
      Map<?, ?> field = schemaItem("fields/" + fieldName, "field");
      assertEquals(1L, ((Number) ((Map<?, ?>) field.get("meta")).get("ext:rank")).longValue());
      assertEquals(before, withoutMeta(field));

      // an empty object removes the metadata
      openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
      waitForTextContains(By.cssSelector(META_DESCRIPTION), "after");
      saveMetaInEditor(By.cssSelector("#schema .meta button.meta-edit"), "{}");
      waitUntil(
          "the metadata of " + fieldName + " should be removed",
          () -> schemaItemUnchecked("fields/" + fieldName, "field").get("meta") == null);
      assertNoSevereConsoleErrors();
    } finally {
      deleteFieldIfExists(fieldName);
    }
  }

  @Test
  public void testEditorWarnsWhenMetadataChangedSinceOpened() throws Exception {
    String fieldName = "ui_meta_concurrent";
    setFieldDescription(fieldName, "loaded", true);
    try {
      openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
      waitForTextContains(By.cssSelector(META_DESCRIPTION), "loaded");
      click(By.cssSelector("#schema .meta button.meta-edit"));
      setText(By.id("meta_editor_json"), "{\"dc:description\": \"mine\"}");

      // another client changes the metadata while the editor is open
      setFieldDescription(fieldName, "theirs", false);
      click(By.id("meta_editor_save"));
      waitForTextContains(By.cssSelector(".meta-editor .meta-changed"), "theirs");
      assertEquals("theirs", fieldMetaValue(fieldName, "dc:description"));
      assertFalse(driver.findElement(By.cssSelector(".meta-editor .note.saved")).isDisplayed());

      // "Load current metadata" replaces the edits with the current metadata
      click(By.id("meta_editor_reload"));
      waitUntil(
          "the editor should hold the current metadata",
          () -> {
            String json = driver.findElement(By.id("meta_editor_json")).getAttribute("value");
            return json.contains("theirs") && !json.contains("mine");
          });
      assertFalse(driver.findElement(By.cssSelector(".meta-editor .meta-changed")).isDisplayed());

      // after another change, "Save mine anyway" saves the edits over it
      setText(By.id("meta_editor_json"), "{\"dc:description\": \"mine\"}");
      setFieldDescription(fieldName, "theirs again", false);
      click(By.id("meta_editor_save"));
      waitForTextContains(By.cssSelector(".meta-editor .meta-changed"), "theirs again");
      click(By.id("meta_editor_overwrite"));
      waitForTextContains(By.cssSelector(".meta-editor .note.saved"), "Saved");
      // Save is ignored until the editor closes, so a second click can't warn about this save
      assertFalse(driver.findElement(By.id("meta_editor_save")).isEnabled());
      waitUntil(
          "the metadata of " + fieldName + " should be saved",
          () -> "mine".equals(fieldMetaValue(fieldName, "dc:description")));
      assertNoSevereConsoleErrors();
    } finally {
      deleteFieldIfExists(fieldName);
    }
  }

  /** Adds the field, or replaces it, with the given description as its only metadata. */
  private static void setFieldDescription(String fieldName, String description, boolean add)
      throws Exception {
    Map<String, Object> field =
        Map.of("name", fieldName, "type", "string", "meta", Map.of("dc:description", description));
    if (add) {
      new SchemaRequest.AddField(field).process(cluster.getSolrClient(), COLLECTION);
    } else {
      new SchemaRequest.ReplaceField(field).process(cluster.getSolrClient(), COLLECTION);
    }
  }

  @Test
  public void testEditFieldTypeMetadataKeepsAnalyzer() throws Exception {
    String typeName = "ui_meta_text";
    FieldTypeDefinition definition = new FieldTypeDefinition();
    definition.setAttributes(Map.of("name", typeName, "class", "solr.TextField"));
    AnalyzerDefinition analyzer = new AnalyzerDefinition();
    analyzer.setTokenizer(Map.of("class", "solr.StandardTokenizerFactory"));
    analyzer.setFilters(List.of(Map.of("class", "solr.LowerCaseFilterFactory")));
    definition.setAnalyzer(analyzer);
    new SchemaRequest.AddFieldType(definition).process(cluster.getSolrClient(), COLLECTION);
    try {
      Map<String, Object> before = withoutMeta(schemaItem("fieldtypes/" + typeName, "fieldType"));

      openPage(COLLECTION + "/schema?type=" + typeName, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema .meta .meta-none"), "No metadata");
      saveMetaInEditor(
          By.cssSelector("#schema .meta button.meta-edit"),
          "{\"dc:description\": \"lowercased words\"}");

      waitUntil(
          "the metadata of " + typeName + " should change",
          () -> {
            Object meta = schemaItemUnchecked("fieldtypes/" + typeName, "fieldType").get("meta");
            return meta != null
                && "lowercased words".equals(((Map<?, ?>) meta).get("dc:description"));
          });
      assertEquals(before, withoutMeta(schemaItem("fieldtypes/" + typeName, "fieldType")));
      assertNoSevereConsoleErrors();
    } finally {
      new SchemaRequest.DeleteFieldType(typeName).process(cluster.getSolrClient(), COLLECTION);
    }
  }

  @Test
  public void testEditSchemaMetadata() throws Exception {
    @SuppressWarnings("unchecked")
    Map<String, Object> original =
        new LinkedHashMap<>((Map<String, Object>) schemaMeta(COLLECTION, params()));
    try {
      openPage(COLLECTION + "/schema", By.id("schema"));
      waitFor(By.cssSelector("#related .schema-meta"));
      saveMetaInEditor(
          By.id("schema_meta_edit"), "{\"dc:title\": \"Edited title\", \"dc:creator\": \"ui\"}");
      waitUntil(
          "the schema metadata should change",
          () -> {
            try {
              return "Edited title".equals(schemaMeta(COLLECTION, params()).get("dc:title"));
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
          });
      assertEquals("ui", schemaMeta(COLLECTION, params()).get("dc:creator"));
      waitForTextContains(By.cssSelector(schemaMetaRow(1)), "Edited title");
    } finally {
      new SchemaRequest.SetSchemaMeta(original).process(cluster.getSolrClient(), COLLECTION);
    }
    assertNoSevereConsoleErrors();
  }

  @Test
  public void testServerValidationErrorIsShownInEditor() throws Exception {
    String fieldName = "ui_meta_invalid";
    new SchemaRequest.AddField(Map.of("name", fieldName, "type", "string"))
        .process(cluster.getSolrClient(), COLLECTION);

    try {
      openPage(COLLECTION + "/schema?field=" + fieldName, By.id("schema"));
      waitForTextContains(By.cssSelector("#schema .meta .meta-none"), "No metadata");
      saveMetaInEditor(
          By.cssSelector("#schema .meta button.meta-edit"), "{\"dc:notATerm\": \"x\"}");
      waitForTextContains(
          By.cssSelector("div[ng-repeat='error in metaEditor.errors']"), "dc:notATerm");
      assertNull(schemaItem("fields/" + fieldName, "field").get("meta"));
      assertNoSevereConsoleErrors("400");
    } finally {
      deleteFieldIfExists(fieldName);
    }
  }

  private void saveMetaInEditor(By editButton, String json) {
    click(editButton);
    setText(By.id("meta_editor_json"), json);
    click(By.id("meta_editor_save"));
  }

  /** One schema item read through the v1 Schema API with metadata, e.g. {@code fields/id}. */
  private static Map<?, ?> schemaItem(String path, String key, SolrParams extra) throws Exception {
    ModifiableSolrParams params = new ModifiableSolrParams(extra);
    params.set("includeMetadata", true);
    NamedList<Object> response = adminApi("/" + COLLECTION + "/schema/" + path, params);
    return (Map<?, ?>) response.get(key);
  }

  private static Map<?, ?> schemaItem(String path, String key) throws Exception {
    return schemaItem(path, key, params());
  }

  private static Map<?, ?> schemaItemUnchecked(String path, String key) {
    try {
      return schemaItem(path, key);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private static Object fieldMetaValue(String fieldName, String key) {
    Object meta = schemaItemUnchecked("fields/" + fieldName, "field").get("meta");
    return meta == null ? null : ((Map<?, ?>) meta).get(key);
  }

  private static Map<String, Object> withoutMeta(Map<?, ?> item) {
    Map<String, Object> copy = new LinkedHashMap<>();
    item.forEach((k, v) -> copy.put((String) k, v));
    copy.remove("meta");
    return copy;
  }

  private void openAddCopyFieldDialog() throws InterruptedException {
    click(By.id("addCopyField"));
    WebElement source = waitFor(By.id("add_source"));
    waitUntil(
        "the copy-field dialog should focus the source input",
        () -> source.equals(driver.switchTo().activeElement()));
  }

  private List<String> copyFieldDestinations() {
    return copyFieldDestinations(COPY_SOURCE);
  }

  @SuppressWarnings("unchecked")
  private List<String> copyFieldDestinations(String source) {
    try {
      NamedList<Object> response =
          adminApi("/" + COLLECTION + "/schema/copyfields", params("source.fl", source));
      List<Map<?, ?>> rules = (List<Map<?, ?>>) response.get("copyFields");
      return rules.stream().map(rule -> (String) rule.get("dest")).sorted().toList();
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private void deleteFieldIfExists(String fieldName) throws Exception {
    if (fieldExists(fieldName)) {
      new SchemaRequest.DeleteField(fieldName).process(cluster.getSolrClient(), COLLECTION);
    }
  }

  @SuppressWarnings("unchecked")
  private boolean fieldExists(String fieldName) {
    try {
      NamedList<Object> response = adminApi("/" + COLLECTION + "/schema/fields", params());
      List<Map<?, ?>> fields = (List<Map<?, ?>>) response.get("fields");
      return fields.stream().anyMatch(f -> fieldName.equals(f.get("name")));
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
