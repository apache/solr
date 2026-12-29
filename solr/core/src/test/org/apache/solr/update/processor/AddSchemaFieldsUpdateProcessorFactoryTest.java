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
package org.apache.solr.update.processor;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.apache.commons.io.file.PathUtils;
import org.apache.lucene.tests.mockfile.FilterPath;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.schema.SchemaMetadataValidator;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.schema.IndexSchema;
import org.junit.After;
import org.junit.Before;

/**
 * Tests for the field mutating update processors that parse Dates, Longs, Doubles, and Booleans.
 */
public class AddSchemaFieldsUpdateProcessorFactoryTest extends UpdateProcessorTestBase {
  private static final String SOLRCONFIG_XML =
      "solrconfig-add-schema-fields-update-processor-chains.xml";
  private static final String SCHEMA_XML = "schema-add-schema-fields-update-processor.xml";

  private static final String collection = "collection1";
  private static final String confDir = collection + "/conf";

  @Before
  public void initManagedSchemaCore() throws Exception {
    Path tmpSolrHome = createTempDir();
    Path tmpConfDir = FilterPath.unwrap(tmpSolrHome.resolve(confDir));
    Path testHomeConfDir = TEST_HOME().resolve(confDir);
    Files.createDirectories(tmpConfDir);
    PathUtils.copyFileToDirectory(testHomeConfDir.resolve(SOLRCONFIG_XML), tmpConfDir);
    PathUtils.copyFileToDirectory(testHomeConfDir.resolve(SCHEMA_XML), tmpConfDir);

    // initCore will trigger an upgrade to managed schema, since the solrconfig*.xml has
    // <schemaFactory class="ManagedIndexSchemaFactory" ... />
    initCore(SOLRCONFIG_XML, SCHEMA_XML, tmpSolrHome);
  }

  public void testEmptyValue() {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newFieldABC";
    assertNull(schema.getFieldOrNull(fieldName));
    // UpdateProcessorTestBase#doc doesn't deal with nulls
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    doc.addField(fieldName, null);

    expectThrows(AssertionError.class, () -> processAdd("add-fields-no-run-processor", doc));

    expectThrows(
        AssertionError.class,
        () -> processAdd("add-fields-no-run-processor", new SolrInputDocument(null, null)));
  }

  public void testSingleField() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newfield1";
    assertNull(schema.getFieldOrNull(fieldName));
    Date date = Date.from(Instant.now());
    SolrInputDocument d =
        processAdd("add-fields-no-run-processor", doc(f("id", "1"), f(fieldName, date)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertEquals("pdates", schema.getFieldType(fieldName).getTypeName());
  }

  public void testUnknownFieldsInChildDocuments() throws Exception {
    SolrInputDocument labeledChild = doc(f("id", "3-1"), f("labeledChildField", "Jane"));
    SolrInputDocument anonymousChild = doc(f("id", "3-2"), f("anonymousChildField", "Joe"));
    SolrInputDocument parent = doc(f("id", "3"), f("childLabel", labeledChild));
    parent.addChildDocument(anonymousChild);

    assertNotNull(processAdd("add-fields-no-run-processor", parent));
    IndexSchema schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull("labeledChildField"));
    assertNotNull(schema.getFieldOrNull("anonymousChildField"));
    assertNull(schema.getFieldOrNull("childLabel"));
  }

  public void testSingleFieldRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newfield2";
    assertNull(schema.getFieldOrNull(fieldName));
    Float floatValue = -13258.992f;
    SolrInputDocument d = processAdd("add-fields", doc(f("id", "2"), f(fieldName, floatValue)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertEquals("pfloats", schema.getFieldType(fieldName).getTypeName());
    assertU(commit());
    assertQ(req("id:2"), "//arr[@name='" + fieldName + "']/float[.='" + floatValue + "']");
  }

  public void testSingleFieldMixedFieldTypesRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newfield3";
    assertNull(schema.getFieldOrNull(fieldName));
    Float fieldValue1 = -13258.0f;
    Double fieldValue2 = 8.4828800808E10;
    SolrInputDocument d =
        processAdd("add-fields", doc(f("id", "3"), f(fieldName, fieldValue1, fieldValue2)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertEquals("pdoubles", schema.getFieldType(fieldName).getTypeName());
    assertU(commit());
    assertQ(
        req("id:3"),
        "//arr[@name='" + fieldName + "']/double[.='" + fieldValue1 + "']",
        "//arr[@name='" + fieldName + "']/double[.='" + fieldValue2 + "']");
  }

  public void testSingleFieldDefaultFieldTypeRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newfield4";
    assertNull(schema.getFieldOrNull(fieldName));
    Float fieldValue1 = -13258.0f;
    Double fieldValue2 = 8.4828800808E10;
    String fieldValue3 = "blah blah";
    SolrInputDocument d =
        processAdd(
            "add-fields", doc(f("id", "4"), f(fieldName, fieldValue1, fieldValue2, fieldValue3)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertEquals("text", schema.getFieldType(fieldName).getTypeName());
    assertEquals(0, schema.getCopyFieldProperties(true, Set.of(fieldName), null).size());
    assertU(commit());
    assertQ(
        req("id:4"),
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue1 + "']",
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue2 + "']",
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue3 + "']");
  }

  public void testSingleFieldDefaultTypeMappingRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "newfield4";
    assertNull(schema.getFieldOrNull(fieldName));
    Float fieldValue1 = -13258.0f;
    Double fieldValue2 = 8.4828800808E10;
    String fieldValue3 = "blah blah";
    SolrInputDocument d =
        processAdd(
            "add-fields-default-mapping",
            doc(f("id", "4"), f(fieldName, fieldValue1, fieldValue2, fieldValue3)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertEquals("text", schema.getFieldType(fieldName).getTypeName());
    assertEquals(1, schema.getCopyFieldProperties(true, Set.of(fieldName), null).size());
    assertU(commit());
    assertQ(
        req("id:4"),
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue1 + "']",
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue2 + "']",
        "//arr[@name='" + fieldName + "']/str[.='" + fieldValue3 + "']");
  }

  public void testMultipleFieldsRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName1 = "newfield5";
    final String fieldName2 = "newfield6";
    assertNull(schema.getFieldOrNull(fieldName1));
    assertNull(schema.getFieldOrNull(fieldName2));
    Float field1Value1 = -13258.0f;
    Double field1Value2 = 8.4828800808E10;
    Long field1Value3 = 999L;
    Integer field2Value1 = 55123;
    Long field2Value2 = 1234567890123456789L;
    SolrInputDocument d =
        processAdd(
            "add-fields",
            doc(
                f("id", "5"),
                f(fieldName1, field1Value1, field1Value2, field1Value3),
                f(fieldName2, field2Value1, field2Value2)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName1));
    assertNotNull(schema.getFieldOrNull(fieldName2));
    assertEquals("pdoubles", schema.getFieldType(fieldName1).getTypeName());
    assertEquals("plongs", schema.getFieldType(fieldName2).getTypeName());
    assertU(commit());
    assertQ(
        req("id:5"),
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value1 + "']",
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value2 + "']",
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value3.doubleValue() + "']",
        "//arr[@name='" + fieldName2 + "']/long[.='" + field2Value1 + "']",
        "//arr[@name='" + fieldName2 + "']/long[.='" + field2Value2 + "']");
  }

  public void testParseAndAddMultipleFieldsRoundTrip() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName1 = "newfield7";
    final String fieldName2 = "newfield8";
    final String fieldName3 = "newfield9";
    final String fieldName4 = "newfield10";
    assertNull(schema.getFieldOrNull(fieldName1));
    assertNull(schema.getFieldOrNull(fieldName2));
    assertNull(schema.getFieldOrNull(fieldName3));
    assertNull(schema.getFieldOrNull(fieldName4));
    String field1String1 = "-13,258.0";
    Float field1Value1 = -13258.0f;
    String field1String2 = "84,828,800,808.0";
    Double field1Value2 = 8.4828800808E10;
    String field1String3 = "999";
    Long field1Value3 = 999L;
    String field2String1 = "55,123";
    Integer field2Value1 = 55123;
    String field2String2 = "1,234,567,890,123,456,789";
    Long field2Value2 = 1234567890123456789L;
    String field3String1 = "blah-blah";
    String field3String2 = "-5.28E-3";
    String field4String1 = "1999-04-17 17:42";
    DateTimeFormatter dateTimeFormatter =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm", Locale.ROOT).withZone(ZoneOffset.UTC);
    LocalDateTime dateTime = LocalDateTime.parse(field4String1, dateTimeFormatter);
    DateTimeFormatter dateTimeFormatter2 =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss", Locale.ROOT).withZone(ZoneOffset.UTC);
    String field4Value1String = dateTime.format(dateTimeFormatter2) + "Z";

    SolrInputDocument d =
        processAdd(
            "parse-and-add-fields",
            doc(
                f("id", "6"),
                f(fieldName1, field1String1, field1String2, field1String3),
                f(fieldName2, field2String1, field2String2),
                f(fieldName3, field3String1, field3String2),
                f(fieldName4, field4String1)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName1));
    assertNotNull(schema.getFieldOrNull(fieldName2));
    assertNotNull(schema.getFieldOrNull(fieldName3));
    assertNotNull(schema.getFieldOrNull(fieldName4));
    assertEquals("pdoubles", schema.getFieldType(fieldName1).getTypeName());
    assertEquals("plongs", schema.getFieldType(fieldName2).getTypeName());
    assertEquals("text", schema.getFieldType(fieldName3).getTypeName());
    assertEquals("pdates", schema.getFieldType(fieldName4).getTypeName());
    assertU(commit());
    assertQ(
        req("id:6"),
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value1 + "']",
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value2 + "']",
        "//arr[@name='" + fieldName1 + "']/double[.='" + field1Value3.doubleValue() + "']",
        "//arr[@name='" + fieldName2 + "']/long[.='" + field2Value1 + "']",
        "//arr[@name='" + fieldName2 + "']/long[.='" + field2Value2 + "']",
        "//arr[@name='" + fieldName3 + "']/str[.='" + field3String1 + "']",
        "//arr[@name='" + fieldName3 + "']/str[.='" + field3String2 + "']",
        "//arr[@name='" + fieldName4 + "']/date[.='" + field4Value1String + "']");
  }

  public void testStringWithCopyField() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "stringField";
    final String strFieldName = fieldName + "_str";
    assertNull(schema.getFieldOrNull(fieldName));
    String content = "This is a text that should be copied to a string field but not be cutoff";
    SolrInputDocument d = processAdd("add-fields", doc(f("id", "1"), f(fieldName, content)));
    assertNotNull(d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertNotNull(schema.getFieldOrNull(strFieldName));
    assertEquals("text", schema.getFieldType(fieldName).getTypeName());
    assertEquals(
        1, schema.getCopyFieldProperties(true, Set.of(fieldName), Set.of(strFieldName)).size());
  }

  public void testStringWithCopyFieldAndMaxChars() throws Exception {
    IndexSchema schema = h.getCore().getLatestSchema();
    final String fieldName = "stringField";
    final String strFieldName = fieldName + "_str";
    assertNull(schema.getFieldOrNull(fieldName));
    String content =
        "This is a text that should be copied to a string field and cutoff at 10 characters";
    SolrInputDocument d =
        processAdd("add-fields-maxchars", doc(f("id", "1"), f(fieldName, content)));
    assertNotNull(d);
    System.out.println("Document is " + d);
    schema = h.getCore().getLatestSchema();
    assertNotNull(schema.getFieldOrNull(fieldName));
    assertNotNull(schema.getFieldOrNull(strFieldName));
    assertEquals("text", schema.getFieldType(fieldName).getTypeName());
    // We have three copyFields, one with maxChars 10 and two with maxChars 20
    assertEquals(3, schema.getCopyFieldProperties(true, Set.of(fieldName), null).size());
    assertEquals(
        "The configured maxChars cutoff does not exist on the copyField",
        10,
        schema
            .getCopyFieldProperties(true, Set.of(fieldName), Set.of(strFieldName))
            .get(0)
            .get("maxChars"));
    assertEquals(
        "The configured maxChars cutoff does not exist on the copyField",
        20,
        schema
            .getCopyFieldProperties(true, Set.of(fieldName), Set.of(fieldName + "_t"))
            .get(0)
            .get("maxChars"));
    assertEquals(
        "The configured maxChars cutoff does not exist on the copyField",
        20,
        schema
            .getCopyFieldProperties(true, Set.of(fieldName), Set.of(fieldName + "2_t"))
            .get(0)
            .get("maxChars"));
  }

  public void testCopyFieldByIndexing() throws Exception {
    String content =
        "This is a text that should be copied to a string field and cutoff at 10 characters";
    SolrInputDocument d =
        processAdd("add-fields-default-mapping", doc(f("id", "1"), f("mynewfield", content)));
    assertU(commit());

    ModifiableSolrParams params = new ModifiableSolrParams();
    params.add("q", "*:*").add("facet", "true").add("facet.field", "mynewfield_str");
    assertQ(
        req(params),
        "*[count(//doc)=1]",
        "//lst[@name='mynewfield_str']/int[@name='This is a '][.='1']");
  }

  public void testConfiguredMetadata() throws Exception {
    SolrInputDocument child = doc(f("id", "1-1"), f("childField", "Jane"));
    SolrInputDocument parent = doc(f("id", "1"), f("textField", "Joe"), f("intField", 7));
    parent.addChildDocument(child);
    assertNotNull(processAdd("add-fields-meta", parent));

    Map<String, Object> expected =
        Map.of(
            "dc:provenance", "guessed",
            "dc:language", List.of("en", "pl"),
            "acme:review", Map.of("done", false),
            "acme:matrix", List.of(List.of(1, 2), List.of(3)));
    IndexSchema schema = h.getCore().getLatestSchema();
    assertEquals("pints", schema.getFieldType("intField").getTypeName());
    for (String fieldName : List.of("textField", "intField", "childField")) {
      assertEquals(fieldName, expected, schema.getField(fieldName).getMetadata().getEntries());
    }

    h.reload();
    schema = h.getCore().getLatestSchema();
    assertEquals(expected, schema.getField("intField").getMetadata().getEntries());
  }

  public void testNoMetadataByDefault() throws Exception {
    assertNotNull(processAdd("add-fields", doc(f("id", "1"), f("plainField", "Joe"))));
    assertTrue(h.getCore().getLatestSchema().getField("plainField").getMetadata().isEmpty());
  }

  public void testMetadataOverTotalSizeLimit() throws Exception {
    System.setProperty(SchemaMetadataValidator.PROP_TOTAL_SIZE_MAX, "10");
    assertNotNull(
        processAdd("add-fields-meta", doc(f("id", "1"), f("textField", "Joe"), f("intField", 7))));
    IndexSchema schema = h.getCore().getLatestSchema();
    assertTrue(schema.getField("textField").getMetadata().isEmpty());
    assertTrue(schema.getField("intField").getMetadata().isEmpty());
    assertEquals("pints", schema.getFieldType("intField").getTypeName());
    assertU(commit());
    assertQ(req("id:1"), "//arr[@name='intField']/int[.='7']");
  }

  public void testInvalidMetadata() {
    assertInitFails("expected an object", namedList("meta", "text"));
    assertInitFails("dc:nosuchterm", namedList("meta", namedList("dc:nosuchterm", "text")));
    assertInitFails("solr:role", namedList("meta", namedList("solr:role", "uniqueKey")));
    NamedList<Object> duplicate = namedList("dc:title", "one");
    duplicate.add("dc:title", "two");
    assertInitFails("duplicate key 'meta/dc:title'", namedList("meta", duplicate));

    NamedList<Object> twice = namedList("meta", namedList("dc:title", "one"));
    twice.add("meta", namedList("dc:title", "two"));
    assertInitFails("Only one 'meta'", twice);
  }

  private static NamedList<Object> namedList(String name, Object value) {
    NamedList<Object> result = new NamedList<>();
    result.add(name, value);
    return result;
  }

  private static void assertInitFails(String expectedMessage, NamedList<Object> args) {
    args.add("defaultFieldType", "text");
    SolrException e =
        expectThrows(
            SolrException.class, () -> new AddSchemaFieldsUpdateProcessorFactory().init(args));
    assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
  }

  @After
  public void deleteCoreAndTempSolrHomeDirectory() {
    deleteCore();
  }
}
