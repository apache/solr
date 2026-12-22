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
package org.apache.solr.schema;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.api.model.SchemaChange;
import org.apache.solr.client.api.model.SetSchemaMetaOperation;
import org.apache.solr.client.api.model.UpsertFieldOperation;
import org.apache.solr.client.api.model.UpsertFieldTypeOperation;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

/**
 * A Schema API change with a value that XML cannot store is rejected, and leaves the schema as it
 * was. A value that XML would normalize survives saving the schema and loading it again.
 */
public class TestSchemaXmlCharacters extends SolrTestCase {

  private static final String META = SchemaMetadata.META;
  private static final String CORE = "collection1";
  private static final String DESCRIPTION = "dc:description";

  /** One string for each kind of character that XML 1.0 cannot store. */
  private static final List<String> INVALID = List.of("a\u0001b", "a\uFFFFb", "a\uD800b");

  @Rule public final EmbeddedSolrServerTestRule solrRule = new EmbeddedSolrServerTestRule();

  @Before
  public void startCore() throws Exception {
    Path tmpSolrHome = createTempDir();
    PathUtils.copyDirectory(SolrTestCaseJ4.TEST_HOME(), tmpSolrHome);
    System.setProperty("managed.schema.mutable", "true");
    System.setProperty("solr.index.updatelog.enabled", "false");
    SolrTestCaseJ4.newRandomConfig();
    solrRule.startSolr(tmpSolrHome);
    solrRule
        .newCollection(CORE)
        .withConfigSet(tmpSolrHome.resolve(CORE).resolve("conf"))
        .withConfigFile("solrconfig-managed-schema.xml")
        .withSchemaFile("schema-rest.xml")
        .create();
    runOk(
        field("add-field", "existing_field", Map.of("default", "fine")),
        type("add-field-type", "existingType", Map.of("postingsFormat", "Direct")));
  }

  private static UpsertFieldOperation field(
      String operation, String name, Map<String, Object> props) {
    UpsertFieldOperation op = new UpsertFieldOperation();
    op.operationType = operation;
    op.name = name;
    op.type = "string";
    props.forEach(op::setAdditionalProperty);
    return op;
  }

  private static UpsertFieldTypeOperation type(
      String operation, String name, Map<String, Object> props) {
    UpsertFieldTypeOperation op = new UpsertFieldTypeOperation();
    op.operationType = operation;
    op.name = name;
    op.propertyClass = "solr.StrField";
    props.forEach(op::setAdditionalProperty);
    return op;
  }

  private static SetSchemaMetaOperation schemaMeta(Map<String, Object> meta) {
    SetSchemaMetaOperation op = new SetSchemaMetaOperation();
    op.operationType = "set-schema-meta";
    op.meta = meta;
    return op;
  }

  private List<Map<String, Object>> run(SchemaChange... operations) throws Exception {
    try (SolrCore core = solrRule.getCoreContainer().getCore(CORE);
        SolrQueryRequest req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      return new SchemaManager(req).performOperations(List.of(operations));
    }
  }

  private void runOk(SchemaChange... operations) throws Exception {
    List<Map<String, Object>> errors = run(operations);
    assertTrue(errors.toString(), errors.isEmpty());
  }

  private IndexSchema schema() {
    try (SolrCore core = solrRule.getCoreContainer().getCore(CORE)) {
      return core.getLatestSchema();
    }
  }

  private String schemaFile() throws IOException {
    try (SolrCore core = solrRule.getCoreContainer().getCore(CORE)) {
      Path file =
          core.getResourceLoader()
              .getConfigPath()
              .resolve(core.getLatestSchema().getResourceName());
      return Files.readString(file, StandardCharsets.UTF_8);
    }
  }

  private void reload() {
    solrRule.getCoreContainer().reload(CORE);
  }

  /**
   * Runs operations that must fail, and checks that the error says what is wrong and that the
   * stored schema is as it was.
   */
  private void assertRejected(String invalid, SchemaChange... operations) throws Exception {
    String before = schemaFile();
    Object schemaBefore = schema();
    List<Map<String, Object>> errors = run(operations);
    String message = errors.toString();
    assertFalse(message, errors.isEmpty());
    assertTrue(message, message.contains("cannot be stored in the schema"));
    String codePoint = String.format(Locale.ROOT, "U+%04X", (int) invalid.charAt(1));
    assertTrue(message, message.contains(codePoint));
    assertEquals("the stored schema changed", before, schemaFile());
    assertSame("the schema in use changed", schemaBefore, schema());
  }

  @Test
  public void testFieldDefaultIsRejected() throws Exception {
    for (String invalid : INVALID) {
      // an addition is applied without a reload, a replacement is not
      assertRejected(invalid, field("add-field", "new_field", Map.of("default", invalid)));
      assertNull(schema().getFieldOrNull("new_field"));
      assertRejected(invalid, field("replace-field", "existing_field", Map.of("default", invalid)));
      assertEquals("fine", schema().getField("existing_field").getDefaultValue());
    }
  }

  @Test
  public void testFieldTypeArgumentIsRejected() throws Exception {
    for (String invalid : INVALID) {
      assertRejected(invalid, type("add-field-type", "newType", Map.of("postingsFormat", invalid)));
      assertNull(schema().getFieldTypes().get("newType"));
      assertRejected(
          invalid, type("replace-field-type", "existingType", Map.of("postingsFormat", invalid)));
    }
  }

  @Test
  public void testMetadataIsRejected() throws Exception {
    for (String invalid : INVALID) {
      Map<String, Object> meta = Map.of(DESCRIPTION, invalid);
      assertRejected(invalid, field("add-field", "new_field", Map.of(META, meta)));
      assertRejected(invalid, field("replace-field", "existing_field", Map.of(META, meta)));
      assertRejected(invalid, type("replace-field-type", "existingType", Map.of(META, meta)));
      assertRejected(invalid, schemaMeta(meta));
    }
  }

  @Test
  public void testOneBadValueRejectsTheWholeBatch() throws Exception {
    assertRejected(
        "a\uFFFFb",
        field("add-field", "good_field", Map.of("default", "fine")),
        field("add-field", "bad_field", Map.of("default", "a\uFFFFb")));
    assertNull(schema().getFieldOrNull("good_field"));
  }

  @Test
  public void testRejectedChangeDoesNotBlockLaterOnes() throws Exception {
    assertRejected("a\uFFFFb", field("add-field", "bad_field", Map.of("default", "a\uFFFFb")));
    runOk(field("add-field", "good_field", Map.of("default", "fine")));
    assertEquals("fine", schema().getField("good_field").getDefaultValue());
  }

  @Test
  public void testWhitespaceSurvivesSaveAndReload() throws Exception {
    List<String> values =
        List.of("line1\nline2", "a\tb", "a\rb", "a\r\nb", "\r", " \n\t ", "<a & \"b\" > 'c'");
    List<SchemaChange> operations = new ArrayList<>();
    for (int i = 0; i < values.size(); i++) {
      operations.add(
          field(
              "add-field",
              "ws_field_" + i,
              Map.of("default", values.get(i), META, Map.of(DESCRIPTION, values.get(i)))));
    }
    // a replacement makes the batch reload the core
    operations.add(
        type(
            "replace-field-type",
            "existingType",
            Map.of(META, Map.of(DESCRIPTION, values.get(0)))));
    operations.add(schemaMeta(Map.of(DESCRIPTION, values.get(0))));
    runOk(operations.toArray(SchemaChange[]::new));
    reload();

    IndexSchema schema = schema();
    for (int i = 0; i < values.size(); i++) {
      SchemaField field = schema.getField("ws_field_" + i);
      assertEquals(values.get(i), field.getDefaultValue());
      assertEquals(values.get(i), field.getMetadata().get(DESCRIPTION));
    }
    assertEquals(
        values.get(0), schema.getFieldTypeByName("existingType").getMetadata().get(DESCRIPTION));
    assertEquals(values.get(0), schema.getMetadata().get(DESCRIPTION));
  }
}
