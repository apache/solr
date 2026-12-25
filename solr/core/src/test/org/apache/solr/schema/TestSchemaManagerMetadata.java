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

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.apache.commons.io.file.PathUtils;
import org.apache.solr.SolrTestCase;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.client.api.model.SchemaChange;
import org.apache.solr.client.api.model.SetSchemaMetaOperation;
import org.apache.solr.client.api.model.UpsertDynamicFieldOperation;
import org.apache.solr.client.api.model.UpsertFieldOperation;
import org.apache.solr.client.api.model.UpsertFieldTypeOperation;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.schema.SchemaMetadataValidator;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.core.SolrCore;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.util.EmbeddedSolrServerTestRule;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;

/**
 * What {@link SchemaManager} does with metadata on replace operations: it keeps the existing
 * metadata unless the request carries some, and it reports when a batch changes nothing else.
 */
public class TestSchemaManagerMetadata extends SolrTestCase {

  private static final String META = SchemaMetadata.META;
  private static final String CORE = "collection1";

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

    // a type, a field and a dynamic field, each with metadata
    List<Map<String, Object>> errors =
        run(
            type("add-field-type", "mdType", Map.of("class", "solr.StrField"), meta("type")),
            field("add-field", "md_field", Map.of("stored", true), meta("field")),
            dynamicField("add-dynamic-field", "*_md", Map.of("stored", true), meta("dynamic")));
    assertTrue(errors.toString(), errors.isEmpty());
  }

  private static Map<String, Object> meta(String description) {
    return Map.of("dc:description", description);
  }

  private static UpsertFieldOperation field(
      String operation, String name, Map<String, Object> props, Map<String, Object> meta) {
    UpsertFieldOperation op = new UpsertFieldOperation();
    op.operationType = operation;
    op.name = name;
    op.type = "string";
    props.forEach(op::setAdditionalProperty);
    if (meta != null) {
      op.setAdditionalProperty(META, meta);
    }
    return op;
  }

  private static UpsertDynamicFieldOperation dynamicField(
      String operation, String name, Map<String, Object> props, Map<String, Object> meta) {
    UpsertDynamicFieldOperation op = new UpsertDynamicFieldOperation();
    op.operationType = operation;
    op.name = name;
    op.type = "string";
    props.forEach(op::setAdditionalProperty);
    if (meta != null) {
      op.setAdditionalProperty(META, meta);
    }
    return op;
  }

  private static UpsertFieldTypeOperation type(
      String operation, String name, Map<String, Object> props, Map<String, Object> meta) {
    UpsertFieldTypeOperation op = new UpsertFieldTypeOperation();
    op.operationType = operation;
    op.name = name;
    op.propertyClass = (String) props.get("class");
    props.forEach(
        (k, v) -> {
          if (!"class".equals(k)) op.setAdditionalProperty(k, v);
        });
    if (meta != null) {
      op.setAdditionalProperty(META, meta);
    }
    return op;
  }

  private static SetSchemaMetaOperation schemaMeta(Map<String, Object> meta) {
    SetSchemaMetaOperation op = new SetSchemaMetaOperation();
    op.operationType = "set-schema-meta";
    op.meta = meta;
    return op;
  }

  private Boolean reindexRequired;

  private List<Map<String, Object>> run(SchemaChange... operations) throws Exception {
    try (SolrCore core = solrRule.getCoreContainer().getCore(CORE);
        SolrQueryRequest req = new SolrQueryRequestBase(core, new ModifiableSolrParams())) {
      SchemaManager manager = new SchemaManager(req);
      List<Map<String, Object>> errors = manager.performOperations(List.of(operations));
      reindexRequired = manager.getReindexRequired();
      return errors;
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

  private Object fieldMeta() {
    return schema().getField("md_field").getMetadata().get("dc:description");
  }

  @Test
  public void testAdditionsAreNotMetadataOnly() throws Exception {
    runOk(field("add-field", "another_field", Map.of("stored", true), meta("x")));
    assertNull(reindexRequired);
  }

  @Test
  public void testReplaceKeepsMetadataWhenAbsent() throws Exception {
    runOk(field("replace-field", "md_field", Map.of("stored", false), null));
    assertEquals("field", fieldMeta());
    assertFalse(schema().getField("md_field").stored());
    assertNull("stored changed", reindexRequired);

    runOk(
        dynamicField("replace-dynamic-field", "*_md", Map.of("stored", false), null),
        type(
            "replace-field-type",
            "mdType",
            Map.of("class", "solr.StrField", "omitNorms", true),
            null));
    assertEquals("dynamic", schema().getField("x_md").getMetadata().get("dc:description"));
    assertEquals("type", schema().getFieldTypeByName("mdType").getMetadata().get("dc:description"));
    assertNull(reindexRequired);
  }

  @Test
  public void testReplaceKeepsMetadataWhenNull() throws Exception {
    UpsertFieldOperation replace = field("replace-field", "md_field", Map.of("stored", true), null);
    replace.setAdditionalProperty(META, null);
    runOk(replace);
    assertEquals("field", fieldMeta());
    assertEquals(
        "only metadata could have changed, and it did not", Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testEmptyMetadataClears() throws Exception {
    runOk(field("replace-field", "md_field", Map.of("stored", true), Map.of()));
    assertTrue(schema().getField("md_field").getMetadata().isEmpty());
    assertEquals(Boolean.FALSE, reindexRequired);

    runOk(
        dynamicField("replace-dynamic-field", "*_md", Map.of("stored", true), Map.of()),
        type("replace-field-type", "mdType", Map.of("class", "solr.StrField"), Map.of()));
    assertTrue(schema().getField("x_md").getMetadata().isEmpty());
    assertTrue(schema().getFieldTypeByName("mdType").getMetadata().isEmpty());
    assertEquals(Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testNewMetadataReplacesOld() throws Exception {
    runOk(
        field("replace-field", "md_field", Map.of("stored", true), Map.of("ext:tag", "t")),
        dynamicField("replace-dynamic-field", "*_md", Map.of("stored", true), meta("dynamic 2")),
        type("replace-field-type", "mdType", Map.of("class", "solr.StrField"), meta("type 2")));
    assertEquals(Map.of("ext:tag", "t"), schema().getField("md_field").getMetadata().getEntries());
    assertEquals(
        Map.of("dc:description", "dynamic 2"),
        schema().getField("x_md").getMetadata().getEntries());
    assertEquals(
        Map.of("dc:description", "type 2"),
        schema().getFieldTypeByName("mdType").getMetadata().getEntries());
    assertEquals("three metadata-only replaces", Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testMetadataOnlyReplaceOfEachKind() throws Exception {
    runOk(field("replace-field", "md_field", Map.of("stored", true), meta("a")));
    assertEquals(Boolean.FALSE, reindexRequired);
    runOk(dynamicField("replace-dynamic-field", "*_md", Map.of("stored", true), meta("b")));
    assertEquals(Boolean.FALSE, reindexRequired);
    runOk(type("replace-field-type", "mdType", Map.of("class", "solr.StrField"), meta("c")));
    assertEquals(Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testUpsertOfExistingFieldIsAReplace() throws Exception {
    runOk(field("upsert-field", "md_field", Map.of("stored", true), meta("upserted")));
    assertEquals("upserted", fieldMeta());
    assertEquals(Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testDefinitionChangeIsNotMetadataOnly() throws Exception {
    runOk(field("replace-field", "md_field", Map.of("stored", false), meta("changed")));
    assertNull(reindexRequired);
    runOk(field("replace-field", "md_field", Map.of("stored", true, "indexed", false), meta("x")));
    assertNull(reindexRequired);
    runOk(
        type(
            "replace-field-type",
            "mdType",
            Map.of("class", "solr.StrField", "sortMissingLast", true),
            meta("changed")));
    assertNull(reindexRequired);
  }

  @Test
  public void testBatchesNeedEveryOperationToBeMetadataOnly() throws Exception {
    // two metadata-only replaces
    runOk(
        field("replace-field", "md_field", Map.of("stored", true), meta("a")),
        dynamicField("replace-dynamic-field", "*_md", Map.of("stored", true), meta("b")));
    assertEquals(Boolean.FALSE, reindexRequired);

    // one of them also adds a field
    runOk(
        field("replace-field", "md_field", Map.of("stored", true), meta("c")),
        field("add-field", "batched_field", Map.of("stored", true), null));
    assertNull(reindexRequired);

    // one of them changes the definition
    runOk(
        field("replace-field", "md_field", Map.of("stored", true), meta("d")),
        dynamicField("replace-dynamic-field", "*_md", Map.of("stored", false), meta("e")));
    assertNull(reindexRequired);
    assertEquals("d", fieldMeta());
  }

  @Test
  public void testNetEffectOfTheBatchDecides() throws Exception {
    // the definition changes and changes back: only metadata differs in the end
    runOk(
        field("replace-field", "md_field", Map.of("stored", false), meta("a")),
        field("replace-field", "md_field", Map.of("stored", true), meta("b")));
    assertEquals(Boolean.FALSE, reindexRequired);
    assertEquals("b", fieldMeta());

    // an unrelated change in a batch that also changes metadata
    runOk(
        field("replace-field", "md_field", Map.of("stored", true), meta("c")),
        type(
            "replace-field-type",
            "mdType",
            Map.of("class", "solr.StrField", "omitNorms", true),
            meta("d")));
    assertNull(reindexRequired);

    // no change at all
    runOk(field("replace-field", "md_field", Map.of("stored", true), meta("c")));
    assertEquals(Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testInvalidMetadataFailsWithoutChange() throws Exception {
    List<Map<String, Object>> errors =
        run(field("replace-field", "md_field", Map.of("stored", true), Map.of("bogus", "x")));
    assertFalse(errors.isEmpty());
    assertTrue(errors.toString(), errors.toString().contains("bogus"));
    assertEquals("field", fieldMeta());
  }

  @Test
  public void testSetSchemaMetadata() throws Exception {
    assertTrue(schema().getMetadata().isEmpty());

    runOk(schemaMeta(meta("whole schema")));
    assertEquals(Map.of("dc:description", "whole schema"), schema().getMetadata().getEntries());
    assertEquals("only metadata changed", Boolean.FALSE, reindexRequired);

    // replaces, does not merge
    runOk(schemaMeta(Map.of("ext:owner", "search")));
    assertEquals(Map.of("ext:owner", "search"), schema().getMetadata().getEntries());

    runOk(schemaMeta(Map.of()));
    assertTrue(schema().getMetadata().isEmpty());
    assertEquals(Boolean.FALSE, reindexRequired);
  }

  @Test
  public void testSchemaMetadataSurvivesOtherChanges() throws Exception {
    runOk(schemaMeta(meta("whole schema")));

    runOk(field("add-field", "later_field", Map.of("stored", true), null));
    assertEquals("whole schema", schema().getMetadata().get("dc:description"));

    runOk(field("replace-field", "md_field", Map.of("stored", false), null));
    assertEquals("whole schema", schema().getMetadata().get("dc:description"));
    assertEquals("field", fieldMeta());
  }

  @Test
  public void testSetSchemaMetadataNeedsMeta() throws Exception {
    runOk(schemaMeta(meta("whole schema")));

    List<Map<String, Object>> errors = run(schemaMeta(null));
    assertFalse(errors.isEmpty());
    assertTrue(errors.toString(), errors.toString().contains("meta"));
    assertEquals("whole schema", schema().getMetadata().get("dc:description"));
  }

  @Test
  public void testInvalidSchemaMetadataFailsWithoutChange() throws Exception {
    runOk(schemaMeta(meta("whole schema")));

    List<Map<String, Object>> errors = run(schemaMeta(Map.of("bogus", "x")));
    assertFalse(errors.isEmpty());
    assertTrue(errors.toString(), errors.toString().contains("bogus"));
    assertEquals(Map.of("dc:description", "whole schema"), schema().getMetadata().getEntries());
  }

  @Test
  public void testSetSchemaMetadataInBatches() throws Exception {
    // with another metadata-only change
    runOk(
        schemaMeta(meta("a")),
        field("replace-field", "md_field", Map.of("stored", true), meta("b")));
    assertEquals(Boolean.FALSE, reindexRequired);

    // with a change that is not
    runOk(
        schemaMeta(meta("c")),
        field("replace-field", "md_field", Map.of("stored", false), meta("d")));
    assertNull(reindexRequired);
    assertEquals("c", schema().getMetadata().get("dc:description"));
  }

  @Test
  public void testValidationErrorsNameTheElementAndTheKey() throws Exception {
    Map<String, Object> derived = Map.of("solr:role", "v");
    Map<String, Object> unprefixed = Map.of("bogus", "v");
    Map<String, Object> badName = Map.of("ext:has space", "v");
    Map<String, String> keys =
        Map.of("solr:role", "solr:role", "bogus", "bogus", "ext:has space", "has space");
    for (Map<String, Object> invalid : List.of(derived, unprefixed, badName)) {
      String key = keys.get(invalid.keySet().iterator().next());
      assertErrorNames(
          key, "new_field", field("add-field", "new_field", Map.of("stored", true), invalid));
      assertErrorNames(
          key, "md_field", field("replace-field", "md_field", Map.of("stored", true), invalid));
      assertErrorNames(
          key,
          "*_new",
          dynamicField("add-dynamic-field", "*_new", Map.of("stored", true), invalid));
      assertErrorNames(
          key,
          "*_md",
          dynamicField("replace-dynamic-field", "*_md", Map.of("stored", true), invalid));
      assertErrorNames(
          key,
          "newType",
          type("add-field-type", "newType", Map.of("class", "solr.StrField"), invalid));
      assertErrorNames(
          key,
          "mdType",
          type("replace-field-type", "mdType", Map.of("class", "solr.StrField"), invalid));
      assertErrorNames(key, "schema", schemaMeta(invalid));
    }
  }

  @Test
  public void testLimitErrorsNameTheElementAndTheProperty() throws Exception {
    System.setProperty(SchemaMetadataValidator.PROP_STRING_LENGTH_MAX, "5");
    Map<String, Object> tooLong = Map.of("dc:description", "much too long a string");
    for (SchemaChange operation :
        List.<SchemaChange>of(
            field("replace-field", "md_field", Map.of("stored", true), tooLong),
            dynamicField("add-dynamic-field", "*_new", Map.of("stored", true), tooLong),
            type("replace-field-type", "mdType", Map.of("class", "solr.StrField"), tooLong),
            schemaMeta(tooLong))) {
      List<Map<String, Object>> errors = run(operation);
      assertEquals(operation.operationType + ": " + errors, 1, errors.size());
      String messages = String.valueOf(errors.get(0).get(CommandOperation.ERR_MSGS));
      assertTrue(messages, messages.contains("dc:description"));
      assertTrue(messages, messages.contains(SchemaMetadataValidator.PROP_STRING_LENGTH_MAX));
    }
  }

  @Test
  public void testTotalSizeLimitIsReportedAsAnError() throws Exception {
    long current = SchemaMetadata.totalSize(schema());
    System.setProperty(SchemaMetadataValidator.PROP_TOTAL_SIZE_MAX, String.valueOf(current + 10));
    List<Map<String, Object>> errors =
        run(
            field(
                "add-field",
                "big_meta_field",
                Map.of("stored", true),
                Map.of("dc:description", "x".repeat(100))));
    assertEquals(errors.toString(), 1, errors.size());
    String messages = String.valueOf(errors.get(0).get(CommandOperation.ERR_MSGS));
    assertTrue(messages, messages.contains(SchemaMetadataValidator.PROP_TOTAL_SIZE_MAX));
    assertNull(schema().getFieldOrNull("big_meta_field"));
  }

  /** The error messages alone, not the echoed command, must say what is wrong and where. */
  private void assertErrorNames(String key, String element, SchemaChange operation)
      throws Exception {
    List<Map<String, Object>> errors = run(operation);
    assertEquals(operation.operationType + ": " + errors, 1, errors.size());
    String messages = String.valueOf(errors.get(0).get(CommandOperation.ERR_MSGS));
    assertTrue(
        operation.operationType + " names '" + key + "': " + messages, messages.contains(key));
    assertTrue(
        operation.operationType + " names '" + element + "': " + messages,
        messages.contains(element));
  }
}
