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
package org.apache.solr.response;

import java.io.IOException;
import java.io.StringReader;
import java.io.StringWriter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import javax.xml.parsers.DocumentBuilderFactory;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.common.util.XML;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaMetadata;
import org.junit.Test;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.xml.sax.InputSource;

/** What {@link SchemaXmlWriter} does with strings that XML cannot store, or would change. */
public class TestSchemaXmlWriter extends SolrTestCase {

  private static final DocumentBuilderFactory XML_PARSERS = DocumentBuilderFactory.newInstance();

  /** Characters that XML 1.0 cannot store, and a string that holds each. */
  private static final List<String> INVALID =
      List.of(
          "a\u0000b",
          "a\u0001b",
          "a\u000Bb",
          "a\u001Fb",
          "a\uFFFEb",
          "a\uFFFFb",
          "a\uD800b",
          "a\uDFFFb",
          "a\uDC00\uD800b",
          "ab\uD83D");

  private static String codePointOf(String invalid) {
    for (int i = 0; i < invalid.length(); ) {
      int cp = invalid.codePointAt(i);
      if (cp != 'a' && cp != 'b') {
        return String.format(Locale.ROOT, "U+%04X", cp);
      }
      i += Character.charCount(cp);
    }
    throw new AssertionError(invalid);
  }

  private static SimpleOrderedMap<Object> field(String name, String defaultValue) {
    SimpleOrderedMap<Object> field = new SimpleOrderedMap<>();
    field.add("name", name);
    field.add("type", "string");
    field.add("default", defaultValue);
    return field;
  }

  private static SimpleOrderedMap<Object> fieldWithMeta(String name, Map<String, Object> meta) {
    SimpleOrderedMap<Object> field = field(name, "x");
    field.add(SchemaMetadata.META, meta);
    return field;
  }

  private static String write(List<SimpleOrderedMap<Object>> fields) throws IOException {
    return write(fields, null);
  }

  private static String write(List<SimpleOrderedMap<Object>> fields, Map<String, Object> meta)
      throws IOException {
    Map<String, Object> schema = new LinkedHashMap<>();
    schema.put(IndexSchema.NAME, "test");
    schema.put(IndexSchema.VERSION, 1.7f);
    if (meta != null) {
      schema.put(SchemaMetadata.META, meta);
    }
    schema.put(IndexSchema.FIELDS, fields);
    SolrQueryResponse rsp = new SolrQueryResponse();
    rsp.add(IndexSchema.SCHEMA, schema);
    StringWriter out = new StringWriter();
    SchemaXmlWriter.writeResponse(
        out, new SolrQueryRequestBase(null, new ModifiableSolrParams().set("indent", "on")), rsp);
    return out.toString();
  }

  private static Element parse(String xml) throws Exception {
    Document doc = XML_PARSERS.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
    return doc.getDocumentElement();
  }

  private static void assertRejected(SolrException e, String... expectedParts) {
    assertEquals(SolrException.ErrorCode.BAD_REQUEST.code, e.code());
    String message = e.getMessage();
    for (String part : expectedParts) {
      assertTrue(message, message.contains(part));
    }
    assertTrue(message, message.contains("cannot be stored in the schema"));
  }

  @Test
  public void testInvalidCharacterInAttributeValue() {
    for (String invalid : INVALID) {
      SolrException e =
          expectThrows(SolrException.class, () -> write(List.of(field("title", invalid))));
      assertRejected(e, "field 'title'", "attribute 'default'", codePointOf(invalid));
    }
  }

  @Test
  public void testInvalidCharacterInMetadata() {
    for (String invalid : INVALID) {
      Map<String, Object> meta = Map.of("dc:description", invalid);
      SolrException e =
          expectThrows(SolrException.class, () -> write(List.of(fieldWithMeta("title", meta))));
      assertRejected(e, "field 'title'", "meta entry 'dc:description'", codePointOf(invalid));

      e = expectThrows(SolrException.class, () -> write(List.of(), meta));
      assertRejected(e, "schema 'test'", "meta entry 'dc:description'", codePointOf(invalid));
    }
  }

  @Test
  public void testInvalidCharacterInNestedMetadata() {
    String invalid = "a\uFFFFb";
    Map<String, Object> inList = Map.of("subject", List.of("fine", invalid));
    SolrException e =
        expectThrows(SolrException.class, () -> write(List.of(fieldWithMeta("title", inList))));
    assertRejected(e, "field 'title'", "meta entry 'subject'", "U+FFFF");

    Map<String, Object> inMap = Map.of("owner", Map.of("team", invalid));
    e = expectThrows(SolrException.class, () -> write(List.of(fieldWithMeta("title", inMap))));
    assertRejected(e, "field 'title'", "meta entry 'owner'", "U+FFFF");
  }

  @Test
  public void testInvalidCharacterInAttributeName() {
    for (String name : List.of("a b", "a\"b", "a<b", "a=b", "1a", "", "a\uFFFFb")) {
      SimpleOrderedMap<Object> field = field("title", "x");
      field.add(name, "v");
      SolrException e = expectThrows(SolrException.class, () -> write(List.of(field)));
      assertRejected(e, "field 'title'", "attribute name '" + name + "'");
    }
  }

  @Test
  public void testValidAttributeNamesAreAccepted() throws Exception {
    for (String name : List.of("positionIncrementGap", "ext:key", "a-b.c_d", "_x", "über")) {
      SimpleOrderedMap<Object> field = field("title", "x");
      field.add(name, "v");
      Element written =
          (Element) parse(write(List.of(field))).getElementsByTagName("field").item(0);
      assertEquals("v", written.getAttribute(name));
    }
  }

  @Test
  public void testWhitespaceSurvivesParsing() throws Exception {
    for (String value :
        List.of(
            "line1\nline2",
            "a\tb",
            "a\rb",
            "a\r\nb",
            "\r",
            "\n\t\r",
            "  leading and trailing  ",
            "x\n\ny\r\n\r\nz")) {
      Element root = parse(write(List.of(fieldWithMeta("title", Map.of("k", value)))));
      Element field = (Element) root.getElementsByTagName("field").item(0);
      Element meta = (Element) field.getElementsByTagName("str").item(0);
      assertEquals(value, meta.getTextContent());

      root = parse(write(List.of(field("title", value))));
      field = (Element) root.getElementsByTagName("field").item(0);
      assertEquals(value, field.getAttribute("default"));
    }
  }

  @Test
  public void testSupplementaryCharactersAreKept() throws Exception {
    String value = "a😀b𐀀";
    Element root = parse(write(List.of(field("title", value)), Map.of("k", value)));
    Element field = (Element) root.getElementsByTagName("field").item(0);
    assertEquals(value, field.getAttribute("default"));
    Element meta = (Element) root.getElementsByTagName("str").item(0);
    assertEquals(value, meta.getTextContent());
  }

  /**
   * Strings with no tab, newline, carriage return or character XML cannot store are escaped as
   * {@link XML#escapeAttributeValue} and {@link XML#escapeCharData} escape them.
   */
  @Test
  public void testPlainStringsAreEscapedAsXmlUtilDoes() throws Exception {
    for (int iter = atLeast(200); iter > 0; iter--) {
      String value = randomStorableString();
      String xml = write(List.of(field("title", value)), Map.of("k", value));

      StringWriter attribute = new StringWriter();
      XML.escapeAttributeValue(value, attribute);
      assertTrue(xml, xml.contains("default=\"" + attribute + "\""));

      StringWriter text = new StringWriter();
      XML.escapeCharData(value, text);
      assertTrue(xml, xml.contains("<str name=\"k\">" + text + "</str>"));

      Element root = parse(xml);
      assertEquals(
          value, ((Element) root.getElementsByTagName("field").item(0)).getAttribute("default"));
    }
  }

  /** A string with no tab, newline or carriage return, and nothing XML cannot store. */
  private String randomStorableString() {
    StringBuilder sb = new StringBuilder();
    for (int i = 1 + random().nextInt(20); i > 0; i--) {
      int cp =
          switch (random().nextInt(6)) {
            case 0 -> "&<>\"'".charAt(random().nextInt(5));
            case 1 -> 0x20 + random().nextInt(0x5F);
            case 2 -> 0xA0 + random().nextInt(0xD7FF - 0xA0);
            case 3 -> 0xE000 + random().nextInt(0xFFFD - 0xE000);
            case 4 -> 0x10000 + random().nextInt(0x10FFFF - 0x10000);
            default -> 0x7F + random().nextInt(0x21);
          };
      sb.appendCodePoint(cp);
    }
    // metadata doubles a dollar sign, so that it is not taken for a property reference
    return sb.toString().replace('$', 'x');
  }
}
