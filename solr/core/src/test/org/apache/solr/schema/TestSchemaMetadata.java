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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.IntStream;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.lucene.util.Version;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.schema.SchemaMetadataValidator;
import org.apache.solr.common.schema.SchemaMetadataValidator.Limits;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.SolrConfig;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.JSONResponseWriter;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.rest.schema.FieldTypeXmlAdapter;
import org.apache.solr.util.DOMConfigNode;
import org.junit.Before;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.NamedNodeMap;
import org.w3c.dom.Node;
import org.w3c.dom.NodeList;
import org.xml.sax.InputSource;

/** Field-level schema metadata: loading, validation and the managed schema round-trip. */
public class TestSchemaMetadata extends SolrTestCase {

  private static final String SCHEMA =
      """
      <schema name="example" version="1.7">
        <meta>
          <str name="dc:description">Product catalog</str>
        </meta>
        <fieldType name="string" class="solr.StrField"/>
        <fieldType name="price" class="solr.FloatPointField">
          <meta>
            <str name="ext:unit">EUR</str>
          </meta>
        </fieldType>
        <field name="id" type="string" indexed="true" stored="true" required="true"
               postingsFormat="Direct" docValuesFormat="Direct">
          <meta>
            <str name="dc:description">unique document identifier</str>
            <int name="ext:max_length">32</int>
            <long name="ext:big">5000000000</long>
            <float name="ext:ratio">1.5</float>
            <double name="ext:weight">2.25</double>
            <bool name="ext:internal">false</bool>
            <null name="ext:nothing"/>
            <arr name="dc:subject"><str>catalog</str><str>pk</str></arr>
            <lst name="ext:owner"><str name="team">catalog</str><int name="size">4</int><str name="class">not a similarity class</str></lst>
          </meta>
        </field>
        <field name="name" type="string" indexed="true" stored="true"/>
        <dynamicField name="*_price" type="price" indexed="true" stored="true">
          <meta>
            <str name="dc:description">Price in a regional currency; prefix is ISO region</str>
          </meta>
        </dynamicField>
        <uniqueKey>id</uniqueKey>
      </schema>
      """;

  private SolrResourceLoader loader;

  @Before
  public void setUpLoader() {
    loader = new SolrResourceLoader(createTempDir());
  }

  private IndexSchema load(String xml) {
    return new IndexSchema(
        "schema.xml",
        () ->
            IndexSchemaFactory.getParsedSchema(
                new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)),
                loader,
                "schema.xml"),
        Version.LATEST,
        loader,
        null);
  }

  private static String persist(IndexSchema schema) throws IOException {
    StringWriter writer = new StringWriter();
    schema.persist(writer);
    return writer.toString();
  }

  private static Map<String, Object> expectedIdMeta() {
    Map<String, Object> owner = new LinkedHashMap<>();
    owner.put("team", "catalog");
    owner.put("size", 4);
    owner.put("class", "not a similarity class");
    Map<String, Object> expected = new HashMap<>();
    expected.put("dc:description", "unique document identifier");
    expected.put("ext:max_length", 32);
    expected.put("ext:big", 5000000000L);
    expected.put("ext:ratio", 1.5f);
    expected.put("ext:weight", 2.25d);
    expected.put("ext:internal", false);
    expected.put("ext:nothing", null);
    expected.put("dc:subject", List.of("catalog", "pk"));
    expected.put("ext:owner", owner);
    return expected;
  }

  private static void assertExampleMetadata(IndexSchema schema) {
    assertEquals("Product catalog", schema.getMetadata().get("dc:description"));
    assertEquals("EUR", schema.getFieldTypeByName("price").getMetadata().get("ext:unit"));
    assertEquals(expectedIdMeta(), schema.getField("id").getMetadata().getEntries());
    assertTrue(schema.getField("name").getMetadata().isEmpty());
    assertTrue(schema.getFieldTypeByName("string").getMetadata().isEmpty());

    SchemaField dynamicInstance = schema.getField("eu_price");
    assertEquals(
        "Price in a regional currency; prefix is ISO region",
        dynamicInstance.getMetadata().get("dc:description"));
  }

  @Test
  public void testLoadAllLevels() {
    IndexSchema schema = load(SCHEMA);
    assertExampleMetadata(schema);

    SimpleOrderedMap<Object> props = schema.getField("id").getNamedPropertyValues(false);
    assertTrue(props.get(SchemaMetadata.META) instanceof SimpleOrderedMap);
    assertTrue(
        ((SimpleOrderedMap<?>) props.get(SchemaMetadata.META)).get("ext:owner")
            instanceof SimpleOrderedMap);
    assertTrue(
        schema.getField("id").getNamedPropertyValues(true).get(SchemaMetadata.META)
            instanceof SimpleOrderedMap);
    assertNull(schema.getField("name").getNamedPropertyValues(false).get(SchemaMetadata.META));
  }

  @Test
  public void testRoundTrip() throws IOException {
    IndexSchema schema = load(SCHEMA);
    String persisted = persist(schema);

    IndexSchema reloaded = load(persisted);
    assertExampleMetadata(reloaded);
    assertEquals(schema.getMetadata(), reloaded.getMetadata());
    assertEquals(persisted, persist(reloaded));
  }

  @Test
  public void testWhitespaceInValuesIsStableAcrossSaves() throws IOException {
    String whitespace = "a&#9;b&#10;c&#13;d&#13;&#10;e";
    String xml =
        """
        <schema name="ws" version="1.7">
          <meta>
            <str name="dc:description">@WS@</str>
          </meta>
          <fieldType name="string" class="solr.StrField"/>
          <field name="note" type="string" default="@WS@"/>
          <field name="id" type="string">
            <meta>
              <str name="dc:description">@WS@</str>
            </meta>
          </field>
          <dynamicField name="*_s" type="string">
            <meta>
              <str name="dc:description">@WS@</str>
            </meta>
          </dynamicField>
          <uniqueKey>id</uniqueKey>
        </schema>
        """
            .replace("@WS@", whitespace);
    String expected = "a\tb\nc\rd\r\ne";

    IndexSchema schema = load(xml);
    String first = persist(schema);
    IndexSchema reloaded = load(first);
    String second = persist(reloaded);
    assertEquals("a second save changed the file", first, second);

    for (IndexSchema s : List.of(schema, reloaded)) {
      assertEquals(expected, s.getField("note").getDefaultValue());
      assertEquals(expected, s.getField("id").getMetadata().get("dc:description"));
      assertEquals(expected, s.getField("x_s").getMetadata().get("dc:description"));
      assertEquals(expected, s.getMetadata().get("dc:description"));
    }
    assertFalse("raw tab in an attribute", first.contains("default=\"a\tb"));
    assertFalse("raw carriage return", first.contains("\r"));
  }

  @Test
  public void testFieldFormatsSurvivePersist() throws IOException {
    IndexSchema reloaded = load(persist(load(SCHEMA)));
    Map<String, ?> args = reloaded.getField("id").getArgs();
    assertEquals("Direct", args.get(FieldProperties.POSTINGS_FORMAT));
    assertEquals("Direct", args.get(FieldProperties.DOC_VALUES_FORMAT));
  }

  /**
   * Older nodes reject unknown field attributes but ignore child elements, so the persisted schema
   * must only carry metadata as child elements.
   */
  @Test
  public void testPersistedFieldsUseOnlyKnownAttributes() throws Exception {
    String persisted = persist(load(SCHEMA));
    Document doc =
        DocumentBuilderFactory.newInstance()
            .newDocumentBuilder()
            .parse(new InputSource(new StringReader(persisted)));

    Set<String> allowed =
        Set.of(
            "name",
            "type",
            "default",
            FieldProperties.POSTINGS_FORMAT,
            FieldProperties.DOC_VALUES_FORMAT);
    int fieldsWithMeta = 0;
    for (String tag : List.of(IndexSchema.FIELD, IndexSchema.DYNAMIC_FIELD)) {
      NodeList fields = doc.getElementsByTagName(tag);
      for (int i = 0; i < fields.getLength(); i++) {
        Element field = (Element) fields.item(i);
        NamedNodeMap attrs = field.getAttributes();
        for (int j = 0; j < attrs.getLength(); j++) {
          String attr = attrs.item(j).getNodeName();
          assertTrue(
              "unexpected attribute " + attr,
              allowed.contains(attr) || FieldProperties.propertyNameToInt(attr, false) != 0);
        }
        if (field.getElementsByTagName(SchemaMetadata.META).getLength() > 0) {
          fieldsWithMeta++;
        }
      }
    }
    assertEquals(2, fieldsWithMeta);
    Node first = doc.getDocumentElement().getFirstChild();
    while (first != null && first.getNodeType() != Node.ELEMENT_NODE) {
      first = first.getNextSibling();
    }
    assertNotNull(first);
    assertEquals(SchemaMetadata.META, first.getNodeName());
  }

  private void assertLoadFails(String xml, String expectedMessagePart) {
    Exception e = expectThrows(Exception.class, () -> load(xml));
    Throwable t = e;
    while (t != null && (t.getMessage() == null || !t.getMessage().contains(expectedMessagePart))) {
      t = t.getCause();
    }
    assertNotNull("expected a message containing '" + expectedMessagePart + "', got: " + e, t);
  }

  private static String withFieldMeta(String meta) {
    return "<schema name=\"bad\" version=\"1.7\">"
        + "<fieldType name=\"string\" class=\"solr.StrField\"/>"
        + "<field name=\"id\" type=\"string\"><meta>"
        + meta
        + "</meta></field></schema>";
  }

  @Test
  public void testInvalidMetaFailsLoad() {
    assertLoadFails(withFieldMeta("<string name=\"x\">a</string>"), "unknown tag <string>");
    assertLoadFails(withFieldMeta("<str>a</str>"), "has no 'name'");
    assertLoadFails(
        withFieldMeta("<str name=\"x\">a</str><int name=\"x\">1</int>"), "duplicate name 'meta/x'");
    assertLoadFails(
        withFieldMeta("<lst name=\"o\"><str name=\"y\">a</str><str name=\"y\">b</str></lst>"),
        "duplicate name 'meta/o/y'");
    assertLoadFails(withFieldMeta("<str name=\"1bad\">a</str>"), "invalid key 'meta/1bad'");
    assertLoadFails(
        withFieldMeta(
            "<lst name=\"ext:a\"><lst name=\"b\"><lst name=\"c\"><lst name=\"d\"/></lst></lst></lst>"),
        "nested deeper than");
    assertLoadFails(
        withFieldMeta("<str name=\"k\">a<typo>b</typo></str>"),
        "<str> at 'meta/k' contains element <typo>");
    assertLoadFails(
        withFieldMeta("<arr name=\"a\"><int><str>1</str></int></arr>"),
        "<int> at 'meta/a[0]' contains element <str>");
  }

  private ManagedIndexSchema loadManaged(String xml) throws IOException {
    Path instanceDir = loader.getInstancePath();
    Files.createDirectories(instanceDir.resolve("conf"));
    Files.writeString(
        instanceDir.resolve("conf").resolve("solrconfig.xml"),
        "<config><luceneMatchVersion>" + Version.LATEST + "</luceneMatchVersion></config>");
    SolrConfig solrConfig = new SolrConfig(instanceDir, "solrconfig.xml");
    return new ManagedIndexSchema(
        solrConfig,
        "managed-schema.xml",
        () ->
            IndexSchemaFactory.getParsedSchema(
                new ByteArrayInputStream(xml.getBytes(StandardCharsets.UTF_8)),
                solrConfig.getResourceLoader(),
                "managed-schema.xml"),
        true,
        "managed-schema.xml",
        0,
        new Object());
  }

  @Test
  public void testManagedSchemaChangesKeepMetadata() throws IOException {
    ManagedIndexSchema schema = loadManaged(SCHEMA);
    SchemaField added =
        schema.newField(
            "added_price",
            "price",
            Map.of(SchemaMetadata.META, Map.of("dc:description", "added field")));
    schema = schema.addFields(List.of(added), Map.of(), false);
    SchemaField addedDynamic =
        schema.newDynamicField(
            "*_cost", "price", Map.of(SchemaMetadata.META, Map.of("dc:description", "cost")));
    schema = schema.addDynamicFields(List.of(addedDynamic), Map.of(), false);

    Map<String, Object> replacement = new HashMap<>();
    replacement.put("name", "price");
    replacement.put("class", "solr.FloatPointField");
    replacement.put(SchemaMetadata.META, Map.of("ext:unit", "USD"));
    schema = schema.replaceFieldType("price", "solr.FloatPointField", replacement);

    for (IndexSchema s : List.of(schema, load(persist(schema)))) {
      assertEquals("Product catalog", s.getMetadata().get("dc:description"));
      assertEquals("USD", s.getFieldTypeByName("price").getMetadata().get("ext:unit"));
      assertEquals("added field", s.getField("added_price").getMetadata().get("dc:description"));
      assertEquals("cost", s.getField("x_cost").getMetadata().get("dc:description"));
      assertEquals(
          "Price in a regional currency; prefix is ISO region",
          s.getField("eu_price").getMetadata().get("dc:description"));
      assertEquals(expectedIdMeta(), s.getField("id").getMetadata().getEntries());
    }
  }

  @Test
  public void testMalformedTypedValue() {
    for (String meta : List.of("<int name=\"n\">abc</int>", "<bool name=\"b\">maybe</bool>")) {
      Exception e = expectThrows(Exception.class, () -> load(withFieldMeta(meta)));
      SolrException solrException = null;
      for (Throwable t = e; t != null; t = t.getCause()) {
        if (t instanceof SolrException se && se.getMessage().contains("field 'id'")) {
          solrException = se;
          break;
        }
      }
      assertNotNull("expected a SolrException naming the field, got: " + e, solrException);
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, solrException.code());
      assertTrue(solrException.getMessage(), solrException.getMessage().contains("invalid <"));
    }
  }

  @Test
  public void testParseDepthLimit() {
    StringBuilder xml = new StringBuilder();
    for (int i = 0; i <= SchemaMetadata.MAX_PARSE_DEPTH; i++) {
      xml.append("<lst name=\"l").append(i).append("\">");
    }
    for (int i = 0; i <= SchemaMetadata.MAX_PARSE_DEPTH; i++) {
      xml.append("</lst>");
    }
    assertLoadFails(
        withFieldMeta(xml.toString()),
        "nested deeper than " + SchemaMetadata.MAX_PARSE_DEPTH + " levels");

    Object nested = "leaf";
    for (int i = 0; i <= SchemaMetadata.MAX_PARSE_DEPTH + 1; i++) {
      nested = Map.of("k", nested);
    }
    Object json = nested;
    SolrException e =
        expectThrows(SolrException.class, () -> SchemaMetadata.fromObject(json, "test"));
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("nested deeper than " + SchemaMetadata.MAX_PARSE_DEPTH));
  }

  @Test
  public void testDollarSignsRoundTrip() throws IOException {
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("ext:template", "template ${name} and ${unclosed");
    meta.put("ext:price", "costs $$5 or $");
    meta.put("ext:nested", Map.of("inner", "${x}"));
    meta.put("ext:list", List.of("${y}", "$"));
    ManagedIndexSchema schema = loadManaged(SCHEMA);
    SchemaField field = schema.newField("dollars", "string", Map.of(SchemaMetadata.META, meta));
    schema = schema.addFields(List.of(field), Map.of(), false);

    IndexSchema reloaded = load(persist(schema));
    assertEquals(
        SchemaMetadata.fromObject(meta, "test"), reloaded.getField("dollars").getMetadata());
  }

  @Test
  public void testMoreThanOneMetaElementRejected() {
    String xml =
        "<schema name=\"bad\" version=\"1.7\">"
            + "<fieldType name=\"string\" class=\"solr.StrField\"/>"
            + "<field name=\"id\" type=\"string\">"
            + "<meta><str name=\"a\">1</str></meta><meta><str name=\"b\">2</str></meta>"
            + "</field></schema>";
    assertLoadFails(xml, "more than one <meta> element");
  }

  @Test
  public void testFieldTypeJsonRejectsMisspelledMeta() {
    Map<String, Object> json = new HashMap<>();
    json.put("name", "t");
    json.put("class", "solr.StrField");
    json.put("metadata", Map.of("dc:description", "x"));
    SolrException e = expectThrows(SolrException.class, () -> FieldTypeXmlAdapter.toNode(json));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("put descriptive metadata in a <meta>"));
  }

  @Test
  public void testDocumentOrderKept() throws IOException {
    String xml =
        withFieldMeta(
            "<str name=\"ext:a\">1</str><int name=\"ext:b\">2</int><str name=\"ext:c\">3</str>"
                + "<arr name=\"ext:d\"><str>x</str><int>1</int><str>y</str></arr>");
    IndexSchema schema = load(xml);
    Map<String, Object> entries = schema.getField("id").getMetadata().getEntries();
    List<String> keys = List.of("ext:a", "ext:b", "ext:c", "ext:d");
    assertEquals(keys, new ArrayList<>(entries.keySet()));
    assertEquals(List.of("x", 1, "y"), entries.get("ext:d"));

    IndexSchema reloaded = load(persist(schema));
    Map<String, Object> reloadedEntries = reloaded.getField("id").getMetadata().getEntries();
    assertEquals(keys, new ArrayList<>(reloadedEntries.keySet()));
    assertEquals(List.of("x", 1, "y"), reloadedEntries.get("ext:d"));
  }

  @Test
  public void testLimits() {
    Limits limits = Limits.DEFAULTS;
    String okKey = "ext:" + "x".repeat(limits.maxKeyLength() - 4);
    SchemaMetadata.fromObject(Map.of(okKey, "v"), "test");
    assertLimit(
        Map.of(okKey + "x", "v"),
        "key 'meta/" + okKey + "x' is longer than",
        SchemaMetadataValidator.PROP_KEY_LENGTH_MAX);

    String okValue = "v".repeat(limits.maxStringLength());
    SchemaMetadata.fromObject(Map.of("ext:k", okValue), "test");
    assertLimit(
        Map.of("ext:k", okValue + "v"),
        "is longer than",
        SchemaMetadataValidator.PROP_STRING_LENGTH_MAX);

    Map<String, Object> entries = new LinkedHashMap<>();
    for (int i = 0; i < limits.maxEntries(); i++) {
      entries.put("ext:k" + i, i);
    }
    SchemaMetadata.fromObject(entries, "test");
    entries.put("ext:one_more", 1);
    assertLimit(
        entries,
        "more than " + limits.maxEntries() + " entries",
        SchemaMetadataValidator.PROP_ENTRIES_MAX);

    List<Object> items = new ArrayList<>();
    for (int i = 0; i < limits.maxEntries(); i++) {
      items.add(i);
    }
    assertLimit(
        Map.of("ext:list", items),
        "more than " + limits.maxEntries(),
        SchemaMetadataValidator.PROP_ENTRIES_MAX);
  }

  @Test
  public void testLimitsFromSystemProperties() {
    String property = SchemaMetadataValidator.PROP_STRING_LENGTH_MAX;
    System.setProperty(property, "5");
    SchemaMetadata.fromObject(Map.of("ext:k", "12345"), "test");
    assertLimit(Map.of("ext:k", "123456"), "longer than 5 characters", property);
  }

  private static void assertLimit(
      Map<String, Object> meta, String expectedMessagePart, String property) {
    SolrException e = assertRejected(meta, expectedMessagePart);
    assertTrue(e.getMessage(), e.getMessage().contains("system property " + property));
  }

  private static SolrException assertRejected(
      Map<String, Object> meta, String expectedMessagePart) {
    SolrException e =
        expectThrows(SolrException.class, () -> SchemaMetadata.fromObject(meta, "test"));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains(expectedMessagePart));
    return e;
  }

  @Test
  public void testReservedAttributesRejected() {
    String fieldDescription =
        """
        <schema name="bad" version="1.7">
          <fieldType name="string" class="solr.StrField"/>
          <field name="id" type="string" description="unique id"/>
        </schema>
        """;
    assertLoadFails(fieldDescription, "put descriptive metadata in a <meta> child element");

    String fieldMetaAttr =
        """
        <schema name="bad" version="1.7">
          <fieldType name="string" class="solr.StrField"/>
          <field name="id" type="string" meta="x"/>
        </schema>
        """;
    assertLoadFails(fieldMetaAttr, "'meta' is not an attribute");

    String typeDescription =
        """
        <schema name="bad" version="1.7">
          <fieldType name="string" class="solr.StrField" description="strings"/>
        </schema>
        """;
    assertLoadFails(typeDescription, "put descriptive metadata in a <meta> child element");
  }

  @Test
  public void testCreateFromJsonMap() {
    IndexSchema schema = load(SCHEMA);
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("dc:description", "from JSON");
    meta.put("ext:small", 5L);
    meta.put("ext:large", 5000000000L);
    meta.put("ext:decimal", new BigDecimal("1.25"));
    meta.put("ext:list", List.of(1L, "two"));
    Map<String, Object> props = new HashMap<>();
    props.put("stored", "true");
    props.put(SchemaMetadata.META, meta);

    SchemaField field =
        SchemaField.create("json", schema.getFieldTypeByName("string"), props, Map.of());
    Map<String, Object> entries = field.getMetadata().getEntries();
    assertEquals(5, entries.get("ext:small"));
    assertEquals(5000000000L, entries.get("ext:large"));
    assertEquals(1.25d, entries.get("ext:decimal"));
    assertEquals(List.of(1, "two"), entries.get("ext:list"));
    assertFalse(field.getNamedPropertyValues(false).get("stored") instanceof String);

    assertFalse(field.getArgs().containsKey(SchemaMetadata.META));
    SchemaField copy =
        SchemaField.create(
            "json", schema.getFieldTypeByName("string"), field.getArgs(), field.getMetadata());
    assertEquals(field.getMetadata(), copy.getMetadata());

    Map<String, Object> badProps = new HashMap<>(Map.of(SchemaMetadata.META, "just a string"));
    SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                SchemaField.create("bad", schema.getFieldTypeByName("string"), badProps, Map.of()));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
  }

  @Test
  public void testFieldTypeJsonToXml() {
    Map<String, Object> owner = new LinkedHashMap<>();
    owner.put("team", "catalog");
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("dc:description", "JSON field type");
    meta.put("ext:n", 7L);
    meta.put("ext:flag", true);
    meta.put("ext:tags", new ArrayList<>(List.of("a", "b")));
    meta.put("ext:owner", owner);
    Map<String, Object> json = new HashMap<>();
    json.put("name", "jsonType");
    json.put("class", "solr.StrField");
    json.put(SchemaMetadata.META, meta);

    Node node = FieldTypeXmlAdapter.toNode(json);
    assertNull(((Element) node).getAttributes().getNamedItem(SchemaMetadata.META));
    SchemaMetadata parsed =
        SchemaMetadata.fromConfigNode(new DOMConfigNode(node), "fieldType 'jsonType'");
    assertEquals(SchemaMetadata.fromObject(meta, "fieldType 'jsonType'"), parsed);
    assertEquals(7, parsed.get("ext:n"));
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testMetaRendersAsJsonObject() throws IOException {
    IndexSchema schema = load(SCHEMA);
    for (String jsonNl : List.of("flat", "map")) {
      SolrQueryResponse rsp = new SolrQueryResponse();
      rsp.add("fields", List.of(schema.getField("id").getNamedPropertyValues(false)));
      SolrQueryRequestBase req =
          new SolrQueryRequestBase(null, new ModifiableSolrParams().set("json.nl", jsonNl)) {};
      StringWriter writer = new StringWriter();
      new JSONResponseWriter().write(writer, req, rsp);

      Map<String, Object> parsed = (Map<String, Object>) Utils.fromJSONString(writer.toString());
      Map<String, Object> field = ((List<Map<String, Object>>) parsed.get("fields")).get(0);
      assertTrue(jsonNl, field.get(SchemaMetadata.META) instanceof Map);
      Map<String, Object> meta = (Map<String, Object>) field.get(SchemaMetadata.META);
      assertEquals("unique document identifier", meta.get("dc:description"));
      assertTrue(jsonNl, meta.get("ext:owner") instanceof Map);
    }
  }

  @Test
  public void testPropertiesWithoutMetadata() throws IOException {
    IndexSchema schema = load(SCHEMA);
    assertTrue(persist(schema).contains("<meta>"));

    // the same as the schema without metadata in the first place
    String noMeta = SCHEMA.replaceAll("(?s)\\s*<meta>.*?</meta>", "");
    assertFalse(noMeta.contains("<meta"));
    assertEquals(load(noMeta).getNamedPropertyValues(false), schema.getNamedPropertyValues(false));
    assertFalse(persist(load(noMeta)).contains("<meta"));

    // anything but metadata shows
    assertNotEquals(
        schema.getNamedPropertyValues(false),
        load(SCHEMA.replace(
                "<field name=\"name\" type=\"string\"",
                "<field name=\"name\" type=\"string\" docValues=\"false\""))
            .getNamedPropertyValues(false));
  }

  private static List<?> elements(Map<String, Object> props, String key) {
    return (List<?>) props.get(key);
  }

  private static boolean anyHasMeta(List<?> elements) {
    return elements.stream()
        .anyMatch(e -> ((SimpleOrderedMap<?>) e).get(SchemaMetadata.META) != null);
  }

  private static boolean allHaveMeta(List<?> elements) {
    return elements.stream()
        .allMatch(e -> ((SimpleOrderedMap<?>) e).get(SchemaMetadata.META) != null);
  }

  @Test
  public void testIncludeMetadataParameter() throws IOException {
    IndexSchema schema = load(SCHEMA);
    ModifiableSolrParams on = new ModifiableSolrParams().set(SchemaMetadata.INCLUDE_METADATA, true);
    ModifiableSolrParams off =
        new ModifiableSolrParams().set(SchemaMetadata.INCLUDE_METADATA, false);

    Map<String, Object> whole = schema.getNamedPropertyValues(null, on);
    assertEquals("Product catalog", ((Map<?, ?>) whole.get("meta")).get("dc:description"));
    assertTrue(anyHasMeta(elements(whole, "fields")));
    assertTrue(anyHasMeta(elements(whole, "dynamicFields")));
    assertTrue(anyHasMeta(elements(whole, "fieldTypes")));

    // false drops schema-level, field type, field and dynamic field metadata, nothing else
    Map<String, Object> bare = schema.getNamedPropertyValues(null, off);
    // and it is the default
    assertEquals(bare, schema.getNamedPropertyValues(null, new ModifiableSolrParams()));
    assertNull(bare.get("meta"));
    assertFalse(anyHasMeta(elements(bare, "fields")));
    assertFalse(anyHasMeta(elements(bare, "dynamicFields")));
    assertFalse(anyHasMeta(elements(bare, "fieldTypes")));
    assertEquals(elements(whole, "fields").size(), elements(bare, "fields").size());
    assertEquals(
        ((SimpleOrderedMap<?>) elements(whole, "fields").get(0)).get("name"),
        ((SimpleOrderedMap<?>) elements(bare, "fields").get(0)).get("name"));

    // the same through single-element handlers, with the other read parameters
    for (boolean showDefaults : List.of(false, true)) {
      on.set("showDefaults", showDefaults);
      off.set("showDefaults", showDefaults);
      assertTrue(
          allHaveMeta(
              elements(schema.getNamedPropertyValues("fields", on.set("fl", "id")), "fields")));
      assertFalse(
          anyHasMeta(
              elements(schema.getNamedPropertyValues("fields", off.set("fl", "id")), "fields")));
    }
    on.remove("fl");
    off.remove("fl");
    on.set("includeDynamic", true);
    off.set("includeDynamic", true);
    assertTrue(anyHasMeta(elements(schema.getNamedPropertyValues("fields", on), "fields")));
    assertFalse(anyHasMeta(elements(schema.getNamedPropertyValues("fields", off), "fields")));
    assertFalse(
        anyHasMeta(elements(schema.getNamedPropertyValues("dynamicfields", off), "dynamicFields")));
    assertFalse(
        anyHasMeta(elements(schema.getNamedPropertyValues("fieldtypes", off), "fieldTypes")));

    // persistence reads the schema without request parameters and keeps all metadata
    assertExampleMetadata(load(persist(schema)));
  }

  /** A field type that consumes its own {@code meta} argument, as a third-party plugin might. */
  public static class MetaArgField extends StrField {
    String metaArg;

    @Override
    protected void init(IndexSchema schema, Map<String, String> args) {
      metaArg = args.remove(SchemaMetadata.META);
      super.init(schema, args);
    }
  }

  private static String pluginSchema(String fieldTypeBody) {
    return "<schema name=\"plugin\" version=\"1.7\">"
        + "<fieldType name=\"string\" class=\"solr.StrField\"/>"
        + "<fieldType name=\"tagged\" class=\""
        + MetaArgField.class.getName()
        + "\" meta=\"legacy\">"
        + fieldTypeBody
        + "</fieldType>"
        + "<field name=\"id\" type=\"string\"/>"
        + "<field name=\"tag\" type=\"tagged\"/>"
        + "<uniqueKey>id</uniqueKey></schema>";
  }

  @Test
  public void testPluginMetaArgumentSurvivesPersist() throws IOException {
    IndexSchema reloaded = load(persist(load(pluginSchema(""))));
    FieldType type = reloaded.getFieldTypeByName("tagged");
    assertEquals("legacy", ((MetaArgField) type).metaArg);
    assertTrue(type.getMetadata().isEmpty());
  }

  @Test
  public void testPluginMetaArgumentIsNotHiddenWithMetadata() throws IOException {
    IndexSchema schema = load(pluginSchema(""));
    for (boolean includeMetadata : List.of(false, true)) {
      Map<String, Object> props =
          schema.getNamedPropertyValues(
              "fieldtypes",
              new ModifiableSolrParams().set(SchemaMetadata.INCLUDE_METADATA, includeMetadata));
      SimpleOrderedMap<?> tagged =
          elements(props, "fieldTypes").stream()
              .map(e -> (SimpleOrderedMap<?>) e)
              .filter(e -> "tagged".equals(e.get("name")))
              .findFirst()
              .orElseThrow();
      assertEquals("legacy", tagged.get(SchemaMetadata.META));
    }

    // a change to the argument is a change to the schema, not to metadata
    String other = pluginSchema("").replace("meta=\"legacy\"", "meta=\"other\"");
    assertNotEquals(
        schema.getNamedPropertyValues(false), load(other).getNamedPropertyValues(false));
  }

  @Test
  public void testPluginMetaArgumentWithMetaElementRejected() {
    assertLoadFails(
        pluginSchema("<meta><str name=\"dc:description\">tagged strings</str></meta>"),
        "a 'meta' attribute cannot be combined with a <meta> element");
    // an empty <meta> element carries no metadata, so the argument alone is kept
    assertEquals(
        "legacy",
        ((MetaArgField) load(pluginSchema("<meta/>")).getFieldTypeByName("tagged")).metaArg);
  }

  @Test
  public void testVocabulary() throws IOException {
    IndexSchema schema =
        load(
            withFieldMeta(
                "<str name=\"description\">plain</str><str name=\"dc:title\">Title</str>"
                    + "<str name=\"myNS:bar\">x</str>"
                    + "<lst name=\"ext:owner\"><str name=\"team\">t</str></lst>"));
    SchemaMetadata meta = schema.getField("id").getMetadata();
    assertEquals("plain", meta.get("description"));
    assertNull(meta.get("dc:description"));
    String persisted = persist(schema);
    assertTrue(persisted, persisted.contains("name=\"description\""));
    assertEquals(meta, load(persisted).getField("id").getMetadata());

    Map<String, Object> both = new LinkedHashMap<>();
    both.put("description", "a");
    both.put("dc:description", "b");
    assertRejected(both, "duplicate key 'meta/dc:description', also given as 'meta/description'");

    assertRejected(Map.of("foo", "x"), "unknown key 'meta/foo'");
    assertRejected(Map.of("Description", "x"), "unknown key 'meta/Description'");
    assertRejected(Map.of("dc:descripton", "x"), "'meta/dc:descripton' is not a DCMI Term");
    assertRejected(Map.of("solr:pii", true), "unknown key 'meta/solr:pii': the solr: prefix");

    // prefixes are case-insensitive, names are case-sensitive
    assertRejected(Map.of("Solr:pii", true), "unknown key 'meta/Solr:pii': the solr: prefix");
    assertRejected(Map.of("DC:descripton", "x"), "'meta/DC:descripton' is not a DCMI Term");
    assertRejected(Map.of("dc:Title", "x"), "'meta/dc:Title' is not a DCMI Term");
    Map<String, Object> sameKey = new LinkedHashMap<>();
    sameKey.put("ext:a", 1);
    sameKey.put("EXT:a", 2);
    assertRejected(sameKey, "duplicate key 'meta/EXT:a', also given as 'meta/ext:a'");
    assertEquals("x", SchemaMetadata.fromObject(Map.of("DC:title", "x"), "test").get("DC:title"));
    for (String bad : List.of("ext:", ":x", "a:b:c", "my_ns:x", "ext:a:b", "1x", "ext:1x")) {
      assertRejected(Map.of(bad, "v"), "invalid key 'meta/" + bad + "'");
    }

    // nested keys are checked for syntax only, and dc: terms take any value type
    Map<String, Object> ok = new LinkedHashMap<>();
    ok.put("ext:owner", Map.of("team", "t", "dc:foo", "x"));
    ok.put("dc:subject", List.of("a", "b"));
    ok.put("dc:extent", 3);
    ok.put("dc:creator", Map.of("name", "x"));
    ok.put("dc:valid", null);
    assertEquals(5, SchemaMetadata.fromObject(ok, "test").getEntries().size());
  }

  private static final String ROLE_SCHEMA_TAG = "<schema name=\"roles\" version=\"1.7\">";

  private static final String ROLE_SCHEMA =
      """
      <schema name="roles" version="1.7">
        <fieldType name="string" class="solr.StrField"/>
        <field name="key" type="string" indexed="true" stored="true">
          <meta><str name="dc:description">the key</str></meta>
        </field>
        <field name="_version_" type="string"/>
        <field name="_root_" type="string"/>
        <field name="_nest_path_" type="string"/>
        <field name="_nest_parent_" type="string"/>
        <field name="plain" type="string"/>
        <dynamicField name="*_s" type="string"/>
        <uniqueKey>key</uniqueKey>
      </schema>
      """;

  private static final Map<String, String> EXPECTED_ROLES =
      Map.of(
          "key",
          SchemaMetadataVocabulary.ROLE_UNIQUE_KEY,
          CommonParams.VERSION_FIELD,
          SchemaMetadataVocabulary.ROLE_VERSION,
          IndexSchema.ROOT_FIELD_NAME,
          SchemaMetadataVocabulary.ROLE_ROOT,
          IndexSchema.NEST_PATH_FIELD_NAME,
          SchemaMetadataVocabulary.ROLE_NEST_PATH,
          IndexSchema.NEST_PARENT_FIELD_NAME,
          SchemaMetadataVocabulary.ROLE_NEST_PARENT);

  /** Gives the self-closing element {@code tag} in {@code xml} a {@code <meta>} child. */
  private static String withMeta(String xml, String tag, String metaBody) {
    assertTrue(tag, xml.contains(tag));
    String open = tag.substring(0, tag.length() - 2) + ">";
    String name = tag.substring(1, tag.indexOf(' '));
    return xml.replace(tag, open + "<meta>" + metaBody + "</meta></" + name + ">");
  }

  private static String fieldTag(String field) {
    return "<field name=\"" + field + "\" type=\"string\"/>";
  }

  private static String role(String role) {
    return "<str name=\"solr:role\">" + role + "</str>";
  }

  private static Map<String, Object> meta(String key, Object value) {
    return Map.of(SchemaMetadata.META, Map.of(key, value));
  }

  @SuppressWarnings("unchecked")
  private static Map<String, SimpleOrderedMap<Object>> fieldsByName(
      IndexSchema schema, String handler, SolrParams params) {
    Map<String, SimpleOrderedMap<Object>> result = new HashMap<>();
    String key = handler == null ? "fields" : IndexSchema.nameMapping.get(handler);
    for (Object field : elements(schema.getNamedPropertyValues(handler, params), key)) {
      SimpleOrderedMap<Object> props = (SimpleOrderedMap<Object>) field;
      result.put((String) props.get("name"), props);
    }
    return result;
  }

  private static ModifiableSolrParams readParams(
      boolean includeMetadata, boolean showSolrMetadata) {
    return new ModifiableSolrParams()
        .set(SchemaMetadata.INCLUDE_METADATA, includeMetadata)
        .set(SchemaMetadata.SHOW_SOLR_METADATA, showSolrMetadata);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDerivedRoleRead() throws IOException {
    IndexSchema schema = load(ROLE_SCHEMA);
    for (String name : schema.getFields().keySet()) {
      assertEquals(
          name,
          EXPECTED_ROLES.get(name),
          schema.getDerivedMetadata(name).get(SchemaMetadataVocabulary.SOLR_ROLE));
    }

    // the whole schema, as the /schema endpoint reads it, and the fields
    Map<String, SimpleOrderedMap<Object>> whole = new HashMap<>();
    for (Object field : elements(schema.getNamedPropertyValues(true, true, false), "fields")) {
      SimpleOrderedMap<Object> props = (SimpleOrderedMap<Object>) field;
      whole.put((String) props.get("name"), props);
    }
    for (Map<String, SimpleOrderedMap<Object>> fields :
        List.of(whole, fieldsByName(schema, "fields", readParams(true, true)))) {
      for (Map.Entry<String, String> e : EXPECTED_ROLES.entrySet()) {
        Map<String, Object> meta = (Map<String, Object>) fields.get(e.getKey()).get("meta");
        assertEquals(e.getKey(), e.getValue(), meta.get(SchemaMetadataVocabulary.SOLR_ROLE));
        // users choose the uniqueKey field, so it isn't internal
        assertEquals(
            e.getKey(),
            e.getValue().equals(SchemaMetadataVocabulary.ROLE_UNIQUE_KEY) ? null : Boolean.TRUE,
            meta.get(SchemaMetadataVocabulary.SOLR_INTERNAL));
      }
      // after the stored keys
      assertEquals(
          List.of("dc:description", SchemaMetadataVocabulary.SOLR_ROLE),
          new ArrayList<>(((Map<String, Object>) fields.get("key").get("meta")).keySet()));
      assertEquals(
          List.of(SchemaMetadataVocabulary.SOLR_ROLE, SchemaMetadataVocabulary.SOLR_INTERNAL),
          new ArrayList<>(
              ((Map<String, Object>) fields.get(CommonParams.VERSION_FIELD).get("meta")).keySet()));
      assertNull(fields.get("plain").get("meta"));
    }
    assertFalse(
        anyHasMeta(
            elements(
                schema.getNamedPropertyValues(null, readParams(true, true)), "dynamicFields")));

    // a field matched by a dynamic field has no role, even with a reserved name
    IndexSchema dynamicOnly =
        load(
            ROLE_SCHEMA
                .replace(fieldTag(CommonParams.VERSION_FIELD), "")
                .replace(
                    "<dynamicField name=\"*_s\" type=\"string\"/>",
                    "<dynamicField name=\"*\" type=\"string\"/>"));
    SimpleOrderedMap<Object> matched =
        fieldsByName(
                dynamicOnly,
                "fields",
                readParams(true, true)
                    .set(CommonParams.FL, CommonParams.VERSION_FIELD)
                    .set("includeDynamic", true))
            .get(CommonParams.VERSION_FIELD);
    assertEquals("*", matched.get("dynamicBase"));
    assertNull(matched.get("meta"));

    // only when both are asked for; showDefaults doesn't add them
    for (ModifiableSolrParams params :
        List.of(
            readParams(true, false),
            readParams(true, false).set("showDefaults", true),
            readParams(false, true),
            readParams(false, false))) {
      for (SimpleOrderedMap<Object> field : fieldsByName(schema, null, params).values()) {
        Map<String, Object> meta = (Map<String, Object>) field.get("meta");
        assertTrue(
            params.toString(),
            meta == null
                || (!meta.containsKey(SchemaMetadataVocabulary.SOLR_ROLE)
                    && !meta.containsKey(SchemaMetadataVocabulary.SOLR_INTERNAL)));
      }
    }
    // the stored metadata is unchanged, and none of it is persisted
    assertEquals(
        Map.of("dc:description", "the key"), schema.getField("key").getMetadata().getEntries());
    assertTrue(schema.getField(CommonParams.VERSION_FIELD).getMetadata().isEmpty());
    assertFalse(persist(schema).contains("solr:"));
  }

  @Test
  public void testDerivedRoleInXml() throws IOException {
    // matching derived keys are dropped
    String xml =
        withMeta(
                withMeta(
                    ROLE_SCHEMA,
                    fieldTag(CommonParams.VERSION_FIELD),
                    role("version") + "<bool name=\"solr:internal\">true</bool>"),
                fieldTag("plain"),
                "<str name=\"dc:title\">Plain</str>")
            .replace(
                "<str name=\"dc:description\">the key</str>",
                "<str name=\"dc:description\">the key</str><str name=\"SOLR:role\">uniqueKey</str>");
    IndexSchema schema = load(xml);
    assertTrue(schema.getField(CommonParams.VERSION_FIELD).getMetadata().isEmpty());
    assertEquals(Map.of("dc:title", "Plain"), schema.getField("plain").getMetadata().getEntries());
    assertEquals(
        Map.of("dc:description", "the key"), schema.getField("key").getMetadata().getEntries());
    String persisted = persist(schema);
    assertFalse(persisted, persisted.toLowerCase(Locale.ROOT).contains("solr:"));

    // any other value, or a derived key on an element that has none, is rejected
    assertLoadFails(
        withMeta(ROLE_SCHEMA, fieldTag(CommonParams.VERSION_FIELD), role("root")),
        "'meta/solr:role' is derived by Solr and can't be set. Its value must be the string 'version'");
    assertLoadFails(
        withMeta(
            ROLE_SCHEMA,
            fieldTag(CommonParams.VERSION_FIELD),
            "<bool name=\"solr:internal\">false</bool>"),
        "'meta/solr:internal' is derived by Solr and can't be set. Its value must be the boolean true");
    assertLoadFails(
        withMeta(
            ROLE_SCHEMA,
            fieldTag(CommonParams.VERSION_FIELD),
            "<str name=\"solr:internal\">true</str>"),
        "Its value must be the boolean true");
    // unknown solr: keys, including derived names in another case, are rejected
    for (String key : List.of("solr:future", "solr:Internal")) {
      assertLoadFails(
          withMeta(ROLE_SCHEMA, fieldTag("plain"), "<bool name=\"" + key + "\">true</bool>"),
          "unknown key 'meta/" + key + "': the solr: prefix is for the keys Solr derives");
    }
    for (String tag :
        List.of(
            fieldTag("plain"),
            "<dynamicField name=\"*_s\" type=\"string\"/>",
            "<fieldType name=\"string\" class=\"solr.StrField\"/>")) {
      assertLoadFails(
          withMeta(ROLE_SCHEMA, tag, role("version")), "Solr doesn't derive it for this element");
    }
    assertLoadFails(
        ROLE_SCHEMA.replace(
            "<str name=\"dc:description\">the key</str>",
            "<str name=\"dc:description\">the key</str><bool name=\"solr:internal\">true</bool>"),
        "'meta/solr:internal' is derived by Solr and can't be set; Solr doesn't derive it for this element");
    assertLoadFails(
        withMeta(ROLE_SCHEMA, fieldTag("plain"), "<bool name=\"solr:internal\">true</bool>"),
        "'meta/solr:internal' is derived by Solr and can't be set; Solr doesn't derive it for this element");
    assertLoadFails(
        ROLE_SCHEMA.replace(
            ROLE_SCHEMA_TAG, ROLE_SCHEMA_TAG + "<meta>" + role("version") + "</meta>"),
        "Solr doesn't derive it for this element");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDerivedRoleInSchemaChanges() throws IOException {
    ManagedIndexSchema schema = loadManaged(ROLE_SCHEMA);
    FieldType string = schema.getFieldTypeByName("string");

    // the metadata that a read with showSolrMetadata returns can be sent back
    Map<String, SimpleOrderedMap<Object>> read =
        fieldsByName(schema, "fields", readParams(true, true));
    for (String name : List.of("key", CommonParams.VERSION_FIELD)) {
      Object readMeta = read.get(name).get(SchemaMetadata.META);
      assertNotNull(name, readMeta);
      schema = schema.replaceField(name, string, Map.of(SchemaMetadata.META, readMeta));
    }
    assertEquals(
        Map.of("dc:description", "the key"), schema.getField("key").getMetadata().getEntries());
    // only the derived keys were sent, so the field keeps no metadata
    assertTrue(schema.getField(CommonParams.VERSION_FIELD).getMetadata().isEmpty());
    assertFalse(persist(schema).contains("solr:"));

    // the derived keys don't count toward the limits
    System.setProperty(SchemaMetadataValidator.PROP_ENTRIES_MAX, "1");
    Map<String, Object> meta = new LinkedHashMap<>();
    meta.put("dc:description", "the key");
    meta.put(SchemaMetadataVocabulary.SOLR_ROLE, SchemaMetadataVocabulary.ROLE_UNIQUE_KEY);
    schema = schema.replaceField("key", string, Map.of(SchemaMetadata.META, meta));
    assertEquals(
        Map.of("dc:description", "the key"), schema.getField("key").getMetadata().getEntries());
    System.clearProperty(SchemaMetadataValidator.PROP_ENTRIES_MAX);

    Map<String, Object> wrongRole = meta(SchemaMetadataVocabulary.SOLR_ROLE, "version");
    ManagedIndexSchema current = schema;
    for (Runnable change :
        List.<Runnable>of(
            () -> current.newField("other", "string", wrongRole),
            () -> current.newDynamicField("*_t", "string", wrongRole),
            () -> current.replaceField("plain", string, wrongRole),
            () -> current.replaceField("key", string, wrongRole),
            () ->
                current.replaceField(
                    "key", string, meta(SchemaMetadataVocabulary.SOLR_INTERNAL, true)),
            () ->
                current.replaceField(
                    CommonParams.VERSION_FIELD,
                    string,
                    meta(SchemaMetadataVocabulary.SOLR_INTERNAL, "true")),
            () ->
                current.newField(
                    "other", "string", meta(SchemaMetadataVocabulary.SOLR_INTERNAL, true)),
            () ->
                current.replaceSchemaMetadata(
                    Map.of(SchemaMetadataVocabulary.SOLR_ROLE, "version")))) {
      SolrException e = expectThrows(SolrException.class, change::run);
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("is derived by Solr and can't be set"));
    }

    // the prefix is case-insensitive, the name case-sensitive
    for (String key : List.of("solr:internal", "SOLR:internal", "Solr:internal")) {
      assertTrue(key, DerivedMetadata.isDerivedKey(key));
    }
    for (String key :
        List.of("solr:Internal", "SOLR:ROLE", "internal", "ext:internal", "solrinternal")) {
      assertFalse(key, DerivedMetadata.isDerivedKey(key));
    }
    expectThrows(
        SolrException.class,
        () -> current.replaceField("key", string, meta("SOLR:internal", false)));
    // two spellings of the same key are a duplicate, as for any other prefix
    Map<String, Object> twice = new LinkedHashMap<>();
    twice.put(SchemaMetadataVocabulary.SOLR_ROLE, SchemaMetadataVocabulary.ROLE_VERSION);
    twice.put("SOLR:role", SchemaMetadataVocabulary.ROLE_VERSION);
    SolrException duplicate =
        expectThrows(
            SolrException.class,
            () ->
                current.replaceField(
                    CommonParams.VERSION_FIELD, string, Map.of(SchemaMetadata.META, twice)));
    assertTrue(
        duplicate.getMessage(),
        duplicate
            .getMessage()
            .contains("duplicate key 'meta/SOLR:role', also given as 'meta/solr:role'"));
    // unknown solr: keys are rejected, so they can't clear stored metadata
    for (Runnable change :
        List.<Runnable>of(
            () -> current.replaceField("key", string, meta("solr:Internal", false)),
            () -> current.replaceField("key", string, meta("solr:future", 1)),
            () -> current.replaceSchemaMetadata(Map.of("solr:future", 1, "dc:title", "t")))) {
      SolrException e = expectThrows(SolrException.class, change::run);
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("unknown key 'meta/solr:"));
    }
    assertEquals(
        Map.of("dc:description", "the key"), current.getField("key").getMetadata().getEntries());
  }

  private static final String COPY_SCHEMA =
      """
      <schema name="copies" version="1.7">
        <fieldType name="string" class="solr.StrField" multiValued="true"/>
        <field name="b" type="string"/>
        <field name="a" type="string"/>
        <field name="all" type="string"/>
        <field name="_root_" type="string"/>
        <dynamicField name="*_t" type="string"/>
        <dynamicField name="*_s" type="string"/>
        <copyField source="b" dest="all"/>
        <copyField source="a" dest="all"/>
        <copyField source="*_t" dest="all"/>
        <copyField source="*_t" dest="*_s"/>
        <copyField source="a" dest="a_s"/>
        <copyField source="a" dest="_root_"/>
      </schema>
      """;

  private static String dynamicTag(String pattern) {
    return "<dynamicField name=\"" + pattern + "\" type=\"string\"/>";
  }

  private static Object copiedFrom(IndexSchema schema, String fieldName) {
    return schema.getDerivedMetadata(fieldName).get(SchemaMetadataVocabulary.SOLR_COPIED_FROM);
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDerivedCopiedFrom() throws IOException {
    IndexSchema schema = load(COPY_SCHEMA);
    assertEquals(List.of("*_t", "a", "b"), copiedFrom(schema, "all"));
    assertEquals(List.of("*_t"), copiedFrom(schema, "*_s"));
    assertEquals(List.of("x_t"), copiedFrom(schema, "x_s"));
    assertEquals(List.of("a", "a_t"), copiedFrom(schema, "a_s"));
    for (String name : List.of("a", "b", "*_t", "x_t")) {
      assertEquals(name, Map.of(), schema.getDerivedMetadata(name));
    }
    assertEquals(
        List.of(
            SchemaMetadataVocabulary.SOLR_ROLE,
            SchemaMetadataVocabulary.SOLR_INTERNAL,
            SchemaMetadataVocabulary.SOLR_COPIED_FROM),
        new ArrayList<>(schema.getDerivedMetadata(IndexSchema.ROOT_FIELD_NAME).keySet()));

    // the Schema API returns it for fields, dynamic fields and fields matched by a dynamic field
    for (Map.Entry<String, String> e :
        Map.of("all", "fields", "a_s", "fields", "*_s", "dynamicfields").entrySet()) {
      ModifiableSolrParams params =
          readParams(true, true).set("includeDynamic", true).set(CommonParams.FL, e.getKey());
      assertEquals(
          Map.of(SchemaMetadataVocabulary.SOLR_COPIED_FROM, copiedFrom(schema, e.getKey())),
          (Map<String, Object>)
              fieldsByName(schema, e.getValue(), params).get(e.getKey()).get(SchemaMetadata.META));
    }
    assertNull(fieldsByName(schema, "fields", readParams(true, false)).get("all").get("meta"));
    assertFalse(persist(schema).contains("solr:"));
  }

  @Test
  public void testDerivedCopiedFromSourceWithoutWildcard() {
    IndexSchema schema =
        load(COPY_SCHEMA.replace("source=\"*_t\" dest=\"*_s\"", "source=\"b_t\" dest=\"*_s\""));
    assertEquals("_s", schema.getCopyFieldsList("b_t").get(1).getDestination().getName());
    assertEquals(List.of("b_t"), copiedFrom(schema, "_s"));
    assertEquals(List.of("a"), copiedFrom(schema, "a_s"));
    for (String name : List.of("x_s", "b_s", "*_s")) {
      assertNull(name, copiedFrom(schema, name));
    }
  }

  @Test
  public void testDerivedCopiedFromOnlyExistingSources() {
    IndexSchema schema =
        load(
            COPY_SCHEMA
                .replace(
                    "<field name=\"b\"", "<field name=\"title\" type=\"string\"/><field name=\"b\"")
                .replace("source=\"*_t\" dest=\"*_s\"", "source=\"ti*\" dest=\"*_s\""));
    assertEquals("tle_s", schema.getCopyFieldsList("title").get(0).getDestination().getName());
    assertEquals(List.of("title"), copiedFrom(schema, "tle_s"));
    assertEquals(List.of("ti*"), copiedFrom(schema, "*_s"));
    assertNull(schema.getFieldOrNull("tix"));
    assertNull(copiedFrom(schema, "x_s"));
  }

  @Test
  public void testDerivedCopiedFromOnlyPossiblePatterns() {
    IndexSchema schema =
        load(
            """
            <schema name="patterns" version="1.7">
              <fieldType name="string" class="solr.StrField"/>
              <field name="title" type="string"/>
              <field name="all" type="string"/>
              <dynamicField name="*_long_s" type="string"/>
              <dynamicField name="*_s" type="string"/>
              <dynamicField name="attr_*" type="string"/>
              <copyField source="ti*" dest="*_s"/>
              <copyField source="ti*" dest="all"/>
              <copyField source="*_foo" dest="all"/>
              <copyField source="attr_x_*" dest="all"/>
              <copyField source="at*" dest="all"/>
              <copyField source="*_x_s" dest="all"/>
            </schema>
            """);
    assertEquals(List.of("ti*"), copiedFrom(schema, "*_s"));
    // the source would be ti*_long, which is not a valid pattern
    assertNull(copiedFrom(schema, "*_long_s"));
    // attr_a_foo is a possible source for *_foo
    assertEquals(List.of("*_foo", "*_x_s", "at*", "attr_x_*", "ti*"), copiedFrom(schema, "all"));

    IndexSchema noMatch =
        load(
            """
            <schema name="no-match" version="1.7">
              <fieldType name="string" class="solr.StrField"/>
              <field name="all" type="string"/>
              <dynamicField name="*_s" type="string"/>
              <copyField source="*_foo" dest="all"/>
              <copyField source="*_s" dest="all"/>
            </schema>
            """);
    assertEquals(List.of("*_s"), copiedFrom(noMatch, "all"));
  }

  @Test
  public void testDerivedCopiedFromIsDropped() throws IOException {
    // any list is dropped, even one that doesn't match the rules
    String stale = "<arr name=\"solr:copiedFrom\"><str>gone</str></arr>";
    for (String tag : List.of(fieldTag("b"), dynamicTag("*_t"))) {
      assertFalse(persist(load(withMeta(COPY_SCHEMA, tag, stale))).contains("solr:"));
    }
    assertLoadFails(
        withMeta(COPY_SCHEMA, dynamicTag("*_t"), "<str name=\"solr:copiedFrom\">a</str>"),
        "'meta/solr:copiedFrom' is derived by Solr and can't be set. Its value must be a list");
    String schemaTag = "<schema name=\"copies\" version=\"1.7\">";
    assertLoadFails(
        COPY_SCHEMA.replace(schemaTag, schemaTag + "<meta>" + stale + "</meta>"),
        "Solr doesn't derive it for this element");

    ManagedIndexSchema schema = loadManaged(COPY_SCHEMA);
    FieldType string = schema.getFieldTypeByName("string");
    Map<String, Object> read =
        Map.of("dc:title", "All", SchemaMetadataVocabulary.SOLR_COPIED_FROM, List.of("a", "b"));
    Map<String, Object> attributes = Map.of(SchemaMetadata.META, read);
    Map<String, Object> stored = Map.of("dc:title", "All");
    assertEquals(stored, schema.newField("n", "string", attributes).getMetadata().getEntries());
    assertEquals(
        stored, schema.newDynamicField("*_n", "string", attributes).getMetadata().getEntries());
    schema = schema.replaceField("all", string, attributes);
    schema = schema.replaceDynamicField("*_s", string, attributes);
    assertEquals(stored, schema.getField("all").getMetadata().getEntries());
    assertFalse(persist(schema).contains("solr:"));
    // replacing the fields keeps the rules
    assertEquals(List.of("*_t", "a", "b"), copiedFrom(schema, "all"));
    assertEquals(List.of("*_t"), copiedFrom(schema, "*_s"));

    schema = schema.deleteCopyFields(Map.of("a", List.of("all")));
    assertEquals(List.of("*_t", "b"), copiedFrom(schema, "all"));

    ManagedIndexSchema current = schema;
    SolrException e =
        expectThrows(
            SolrException.class,
            () ->
                current.replaceField(
                    "all", string, meta(SchemaMetadataVocabulary.SOLR_COPIED_FROM, "a")));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains("Its value must be a list"));
  }

  private static final String ENUM_SCHEMA =
      """
      <schema name="enums" version="1.7">
        <fieldType name="string" class="solr.StrField"/>
        <fieldType name="short" class="solr.EnumFieldType" docValues="true" enumsConfig="enums.xml" enumName="short"/>
        <fieldType name="max" class="solr.EnumFieldType" docValues="true" enumsConfig="enums.xml" enumName="max"/>
        <fieldType name="long" class="solr.EnumFieldType" docValues="true" enumsConfig="enums.xml" enumName="long"/>
        <field name="plain" type="string"/>
        <field name="severity" type="short"/>
        <field name="severity_copy" type="short"/>
        <field name="level" type="max"/>
        <field name="country" type="long"/>
        <dynamicField name="*_severity" type="short"/>
        <copyField source="severity" dest="severity_copy"/>
      </schema>
      """;

  private static List<String> enumValues(int count) {
    return IntStream.range(0, count).mapToObj(i -> "v" + i).toList();
  }

  private static String enumElement(String name, List<String> values) {
    return "<enum name=\""
        + name
        + "\"><value>"
        + String.join("</value><value>", values)
        + "</value></enum>";
  }

  private void writeEnums() throws IOException {
    Files.writeString(
        Files.createDirectories(loader.getConfigPath()).resolve("enums.xml"),
        "<enumsConfig>"
            + enumElement("short", List.of("Low", "Medium", "High"))
            + enumElement("max", enumValues(20))
            + enumElement("long", enumValues(21))
            + "</enumsConfig>");
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDerivedEnumValues() throws IOException {
    writeEnums();
    IndexSchema schema = load(ENUM_SCHEMA);
    Map<String, Object> complete =
        Map.of(SchemaMetadataVocabulary.SOLR_ENUM_VALUES, List.of("Low", "Medium", "High"));
    Map<String, Map<String, Object>> expected =
        Map.of(
            "severity",
            complete,
            "level",
            Map.of(SchemaMetadataVocabulary.SOLR_ENUM_VALUES, enumValues(20)),
            "country",
            Map.of(
                SchemaMetadataVocabulary.SOLR_ENUM_VALUES_PARTIAL,
                Map.of("first", enumValues(20), "total", 21)),
            "x_severity",
            complete,
            "severity_copy",
            Map.of(
                SchemaMetadataVocabulary.SOLR_COPIED_FROM,
                List.of("severity"),
                SchemaMetadataVocabulary.SOLR_ENUM_VALUES,
                List.of("Low", "Medium", "High")));
    ModifiableSolrParams params =
        readParams(true, true)
            .set("includeDynamic", true)
            .set(CommonParams.FL, String.join(",", expected.keySet()));
    Map<String, SimpleOrderedMap<Object>> fields = fieldsByName(schema, "fields", params);
    expected.forEach(
        (name, meta) ->
            assertEquals(
                name, meta, (Map<String, Object>) fields.get(name).get(SchemaMetadata.META)));
    Map<String, SimpleOrderedMap<Object>> dynamicFields =
        fieldsByName(schema, "dynamicfields", readParams(true, true));
    assertEquals(
        complete, (Map<String, Object>) dynamicFields.get("*_severity").get(SchemaMetadata.META));

    assertEquals(Map.of(), schema.getDerivedMetadata("plain"));
    assertNull(fieldsByName(schema, "fields", readParams(true, false)).get("severity").get("meta"));
    assertFalse(persist(schema).contains("solr:"));
  }

  @Test
  public void testDerivedEnumValuesAreDropped() throws IOException {
    writeEnums();
    ManagedIndexSchema schema = loadManaged(ENUM_SCHEMA);
    FieldType enumType = schema.getFieldTypeByName("short");
    // any list or map is dropped, because the enum may have changed since it was read
    Map<String, Object> read =
        Map.of(
            "dc:title",
            "Severity",
            SchemaMetadataVocabulary.SOLR_ENUM_VALUES,
            List.of("gone"),
            SchemaMetadataVocabulary.SOLR_ENUM_VALUES_PARTIAL,
            Map.of("first", List.of("gone"), "total", 99));
    ManagedIndexSchema replaced =
        schema
            .replaceField("severity", enumType, Map.of(SchemaMetadata.META, read))
            .replaceDynamicField("*_severity", enumType, Map.of(SchemaMetadata.META, read));
    assertEquals(
        Map.of("dc:title", "Severity"), replaced.getField("severity").getMetadata().getEntries());
    assertFalse(persist(replaced).contains("solr:"));

    for (Map.Entry<String, String> e :
        Map.of(
                SchemaMetadataVocabulary.SOLR_ENUM_VALUES, "a list",
                SchemaMetadataVocabulary.SOLR_ENUM_VALUES_PARTIAL, "a map")
            .entrySet()) {
      SolrException rejected =
          expectThrows(
              SolrException.class,
              () -> schema.replaceField("severity", enumType, meta(e.getKey(), "Low")));
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, rejected.code());
      assertTrue(
          rejected.getMessage(),
          rejected.getMessage().contains("Its value must be " + e.getValue()));
    }
  }

  @Test
  @SuppressWarnings("unchecked")
  public void testDerivedSchemaPrefixes() throws IOException {
    final Map<String, Object> prefixes =
        Map.of(
            SchemaMetadataVocabulary.DC_PREFIX,
            SchemaMetadataVocabulary.DC_NAMESPACE,
            SchemaMetadataVocabulary.SOLR_PREFIX,
            SchemaMetadataVocabulary.SOLR_NAMESPACE);
    final String prefixesXml =
        "<lst name=\"solr:prefix\"><str name=\"dc\">http://purl.org/dc/terms/</str>"
            + "<str name=\"solr\">http://solr.apache.org/</str></lst>";

    // read: added to the schema's metadata, after the stored keys, even when it has none
    IndexSchema bare = load(ROLE_SCHEMA);
    Map<String, Object> meta =
        (Map<String, Object>) bare.getNamedPropertyValues(true, true, false).get("meta");
    assertEquals(Map.of(SchemaMetadataVocabulary.SOLR_PREFIXES, prefixes), meta);
    assertEquals(
        List.of(SchemaMetadataVocabulary.DC_PREFIX, SchemaMetadataVocabulary.SOLR_PREFIX),
        new ArrayList<>(
            ((Map<String, Object>) meta.get(SchemaMetadataVocabulary.SOLR_PREFIXES)).keySet()));
    for (ModifiableSolrParams params :
        List.of(readParams(true, false), readParams(false, true), readParams(false, false))) {
      assertNull(params.toString(), bare.getNamedPropertyValues(null, params).get("meta"));
    }
    IndexSchema titled =
        load(
            ROLE_SCHEMA.replace(
                ROLE_SCHEMA_TAG,
                ROLE_SCHEMA_TAG + "<meta><str name=\"dc:title\">Roles</str></meta>"));
    meta = (Map<String, Object>) titled.getNamedPropertyValues(true, true, false).get("meta");
    assertEquals(
        List.of("dc:title", SchemaMetadataVocabulary.SOLR_PREFIXES),
        new ArrayList<>(meta.keySet()));
    assertEquals(
        Map.of("dc:title", "Roles"), titled.getNamedPropertyValues(true, false, false).get("meta"));
    // not on fields
    for (SimpleOrderedMap<Object> field :
        fieldsByName(titled, "fields", readParams(true, true)).values()) {
      Map<String, Object> fieldMeta = (Map<String, Object>) field.get("meta");
      assertTrue(
          fieldMeta == null || !fieldMeta.containsKey(SchemaMetadataVocabulary.SOLR_PREFIXES));
    }

    // the derived value is dropped from a schema file, any other value is rejected
    IndexSchema loaded =
        load(
            ROLE_SCHEMA.replace(
                ROLE_SCHEMA_TAG,
                ROLE_SCHEMA_TAG
                    + "<meta><str name=\"dc:title\">Roles</str>"
                    + prefixesXml
                    + "</meta>"));
    assertEquals(Map.of("dc:title", "Roles"), loaded.getMetadata().getEntries());
    assertFalse(persist(loaded).contains("solr:"));
    assertLoadFails(
        ROLE_SCHEMA.replace(
            ROLE_SCHEMA_TAG,
            ROLE_SCHEMA_TAG
                + "<meta><lst name=\"solr:prefix\"><str name=\"dc\">urn:other</str></lst></meta>"),
        "'meta/solr:prefix' is derived by Solr and can't be set. Its value must be the map");
    assertLoadFails(
        withMeta(ROLE_SCHEMA, fieldTag("plain"), prefixesXml),
        "'meta/solr:prefix' is derived by Solr and can't be set; Solr doesn't derive it");

    // the metadata that a read returns can be sent back with set-schema-meta
    ManagedIndexSchema managed = loadManaged(ROLE_SCHEMA);
    Map<String, Object> read = new LinkedHashMap<>(meta);
    managed = managed.replaceSchemaMetadata(read);
    assertEquals(Map.of("dc:title", "Roles"), managed.getMetadata().getEntries());
    assertFalse(persist(managed).contains("solr:"));
    ManagedIndexSchema current = managed;
    for (Object wrong :
        List.of(
            Map.of("dc", "urn:other"),
            Map.of(SchemaMetadataVocabulary.DC_PREFIX, SchemaMetadataVocabulary.DC_NAMESPACE),
            Map.of(),
            "dc")) {
      SolrException e =
          expectThrows(
              SolrException.class,
              () ->
                  current.replaceSchemaMetadata(
                      Map.of(SchemaMetadataVocabulary.SOLR_PREFIXES, wrong)));
      assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
      assertTrue(e.getMessage(), e.getMessage().contains("is derived by Solr and can't be set"));
    }
  }

  @Test
  public void testTotalSizeLimitOnLoad() {
    long total = SchemaMetadata.totalSize(load(SCHEMA));
    String property = SchemaMetadataValidator.PROP_TOTAL_SIZE_MAX;
    System.setProperty(property, String.valueOf(total));
    load(SCHEMA);
    System.setProperty(property, String.valueOf(total - 1));
    assertLoadFails(
        SCHEMA,
        "the <meta> elements in the schema file take "
            + total
            + " bytes, more than the limit of "
            + (total - 1)
            + " bytes");
    assertLoadFails(SCHEMA, "raise the limit with the system property " + property);

    System.setProperty(property, "256KB");
    assertLoadFails(SCHEMA, "Invalid value '256KB' for the system property " + property);
  }

  @Test
  public void testTotalSizeIsMetaXmlInSchemaFile() throws IOException {
    IndexSchema schema = load(SCHEMA);
    Matcher meta =
        Pattern.compile("\\n[ \\t]*<meta>.*?</meta>", Pattern.DOTALL).matcher(persist(schema));
    long expected = 0;
    while (meta.find()) {
      expected += meta.group().getBytes(StandardCharsets.UTF_8).length;
    }
    assertTrue(expected > 0);
    assertEquals(expected, SchemaMetadata.totalSize(schema));
  }

  @Test
  public void testDepthLimitCannotExceedParseDepth() {
    String property = SchemaMetadataValidator.PROP_DEPTH_MAX;
    System.setProperty(property, String.valueOf(SchemaMetadata.MAX_PARSE_DEPTH + 1));
    SolrException e =
        expectThrows(
            SolrException.class, () -> SchemaMetadata.fromObject(Map.of("ext:k", 1), "test"));
    assertTrue(
        e.getMessage(),
        e.getMessage().contains("for the system property " + property)
            && e.getMessage().contains("from 1 to " + SchemaMetadata.MAX_PARSE_DEPTH));
    System.setProperty(property, String.valueOf(SchemaMetadata.MAX_PARSE_DEPTH));
    SchemaMetadata.fromObject(Map.of("ext:k", 1), "test");
  }

  @Test
  public void testTotalSizeLimitOnPersist() throws IOException {
    ManagedIndexSchema schema = loadManaged(SCHEMA);
    assertTrue(schema.persistManagedSchema(false));
    Path file = schema.getResourceLoader().getConfigPath().resolve("managed-schema.xml");
    String before = Files.readString(file, StandardCharsets.UTF_8);

    String property = SchemaMetadataValidator.PROP_TOTAL_SIZE_MAX;
    System.setProperty(property, String.valueOf(SchemaMetadata.totalSize(schema) + 10));
    SchemaField big =
        schema.newField(
            "big", "string", Map.of(SchemaMetadata.META, Map.of("dc:description", "x".repeat(50))));
    ManagedIndexSchema bigger = schema.addFields(List.of(big), Map.of(), false);
    SolrException e = expectThrows(SolrException.class, () -> bigger.persistManagedSchema(false));
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    assertTrue(e.getMessage(), e.getMessage().contains(property));
    expectThrows(SolrException.class, () -> persist(bigger));
    assertEquals(before, Files.readString(file, StandardCharsets.UTF_8));
  }
}
