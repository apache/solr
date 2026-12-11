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

import static org.apache.solr.common.params.CommonParams.NAME;

import java.io.IOException;
import java.io.StringWriter;
import java.io.Writer;
import java.lang.invoke.MethodHandles;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import org.apache.lucene.util.UnicodeUtil;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.schema.FieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.SchemaMetadata;
import org.apache.solr.schema.SimilarityFactory;
import org.apache.solr.search.ReturnFields;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes a schema as {@code schema.xml}. Unlike the {@code wt=xml} response writer, it preserves
 * every string it writes: characters that XML 1.0 cannot store are rejected with a {@link
 * SolrException} with code {@code BAD_REQUEST}, and whitespace that an XML parser would normalize
 * is written as a character reference.
 *
 * @see <a href="https://www.w3.org/TR/xml/#charsets">XML 1.0, section 2.2 Characters</a>
 * @lucene.internal
 */
public class SchemaXmlWriter extends TextResponseWriter {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final char[] XML_DECLARATION =
      "<?xml version=\"1.0\" encoding=\"UTF-8\"?>".toCharArray();
  private static final char[] MANAGED_SCHEMA_DO_NOT_EDIT_WARNING =
      "<!-- Solr managed schema - automatically generated - DO NOT EDIT -->".toCharArray();

  private boolean emitManagedSchemaDoNotEditWarning = false;

  // What is being written, for error messages
  private String context = "schema";

  public void setEmitManagedSchemaDoNotEditWarning(boolean emitManagedSchemaDoNotEditWarning) {
    this.emitManagedSchemaDoNotEditWarning = emitManagedSchemaDoNotEditWarning;
  }

  public static void writeResponse(Writer writer, SolrQueryRequest req, SolrQueryResponse rsp)
      throws IOException {
    SchemaXmlWriter schemaXmlWriter = null;
    try {
      schemaXmlWriter = new SchemaXmlWriter(writer, req, rsp);
      schemaXmlWriter.writeResponse();
    } finally {
      if (null != schemaXmlWriter) {
        schemaXmlWriter.close();
      }
    }
  }

  public SchemaXmlWriter(Writer writer, SolrQueryRequest req, SolrQueryResponse rsp) {
    super(writer, req, rsp);
  }

  @SuppressWarnings({"unchecked"})
  public void writeResponse() throws IOException {

    writer.write(XML_DECLARATION);
    if (emitManagedSchemaDoNotEditWarning) {
      if (doIndent) {
        writer.write('\n');
      }
      writer.write(MANAGED_SCHEMA_DO_NOT_EDIT_WARNING);
    }

    Map<String, Object> schemaProperties =
        (Map<String, Object>) rsp.getValues().get(IndexSchema.SCHEMA);

    final String schemaName = schemaProperties.get(IndexSchema.NAME).toString();
    context = IndexSchema.SCHEMA + " '" + schemaName + "'";
    openStartTag(IndexSchema.SCHEMA);
    writeAttr(IndexSchema.NAME, schemaName);
    writeAttr(IndexSchema.VERSION, schemaProperties.get(IndexSchema.VERSION).toString());
    closeStartTag(false);
    incLevel();

    for (Map.Entry<String, Object> entry : schemaProperties.entrySet()) {
      String schemaPropName = entry.getKey();
      Object val = entry.getValue();
      if (schemaPropName.equals(IndexSchema.NAME) || schemaPropName.equals(IndexSchema.VERSION)) {
        continue;
      }
      if (schemaPropName.equals(SchemaMetadata.META)) {
        writeMeta((Map<String, Object>) val);
      } else if (schemaPropName.equals(IndexSchema.UNIQUE_KEY)) {
        openStartTag(IndexSchema.UNIQUE_KEY);
        closeStartTag(false);
        writeEscaped(val.toString(), null);
        endTag(IndexSchema.UNIQUE_KEY, false);
      } else if (schemaPropName.equals(IndexSchema.SIMILARITY)) {
        writeSimilarity((SimpleOrderedMap<Object>) val);
      } else if (schemaPropName.equals(IndexSchema.FIELD_TYPES)) {
        writeFieldTypes((List<SimpleOrderedMap<Object>>) val);
      } else if (schemaPropName.equals(IndexSchema.FIELDS)) {
        List<SimpleOrderedMap<Object>> fieldPropertiesList = (List<SimpleOrderedMap<Object>>) val;
        for (SimpleOrderedMap<Object> fieldProperties : fieldPropertiesList) {
          writeField(IndexSchema.FIELD, fieldProperties);
        }
      } else if (schemaPropName.equals(IndexSchema.DYNAMIC_FIELDS)) {
        List<SimpleOrderedMap<Object>> dynamicFieldPropertiesList =
            (List<SimpleOrderedMap<Object>>) val;
        for (SimpleOrderedMap<Object> dynamicFieldProperties : dynamicFieldPropertiesList) {
          writeField(IndexSchema.DYNAMIC_FIELD, dynamicFieldProperties);
        }
      } else if (schemaPropName.equals(IndexSchema.COPY_FIELDS)) {
        List<SimpleOrderedMap<Object>> copyFieldPropertiesList =
            (List<SimpleOrderedMap<Object>>) val;
        for (SimpleOrderedMap<Object> copyFieldProperties : copyFieldPropertiesList) {
          openStartTag(IndexSchema.COPY_FIELD);
          for (Entry<String, Object> copyFieldProperty : copyFieldProperties) {
            writeAttr(copyFieldProperty.getKey(), copyFieldProperty.getValue().toString());
          }
          closeStartTag(true);
        }
      } else {
        log.warn("Unknown schema component '{}'", schemaPropName);
      }
    }
    decLevel();
    endTag(IndexSchema.SCHEMA);
  }

  @SuppressWarnings({"unchecked"})
  private void writeField(String tag, SimpleOrderedMap<Object> fieldProperties) throws IOException {
    Map<String, Object> meta = null;
    final String outerContext = context;
    context = tag + " '" + fieldProperties.get(NAME) + "'";
    openStartTag(tag);
    for (Entry<String, Object> fieldProperty : fieldProperties) {
      if (SchemaMetadata.META.equals(fieldProperty.getKey())) {
        meta = (Map<String, Object>) fieldProperty.getValue();
      } else {
        writeAttr(fieldProperty.getKey(), fieldProperty.getValue().toString());
      }
    }
    if (meta == null) {
      closeStartTag(true);
    } else {
      closeStartTag(false);
      incLevel();
      writeMeta(meta);
      decLevel();
      endTag(tag);
    }
    context = outerContext;
  }

  /**
   * Returns the size of a {@code <meta>} element as written into a schema file, in UTF-8 bytes,
   * including the line break and indentation before it.
   *
   * @param meta the metadata, as returned by {@link SchemaMetadata#toMap()}
   * @param level the nesting level of the element: 1 for the schema's own metadata, 2 for metadata
   *     of field types, fields and dynamic fields
   */
  public static long metaSize(Map<String, Object> meta, int level) {
    StringWriter out = new StringWriter();
    SolrQueryRequestBase req =
        new SolrQueryRequestBase(null, new ModifiableSolrParams().set("indent", "on"));
    try {
      SchemaXmlWriter writer = new SchemaXmlWriter(out, req, new SolrQueryResponse());
      writer.setLevel(level);
      writer.writeMeta(meta);
      writer.close();
    } catch (IOException e) {
      throw new IllegalStateException("writing to a StringWriter failed", e);
    }
    StringBuffer xml = out.getBuffer();
    return UnicodeUtil.calcUTF16toUTF8Length(xml, 0, xml.length());
  }

  /** Writes a value, naming it with {@code what} and {@code name} in an error message. */
  private void writeValIn(String what, String name, Object val) throws IOException {
    final String outerContext = context;
    context = outerContext + ", " + what + " '" + name + "'";
    writeVal(name, val);
    context = outerContext;
  }

  /** Writes a {@code <meta>} element with typed children. */
  private void writeMeta(Map<String, Object> meta) throws IOException {
    openStartTag(SchemaMetadata.META);
    closeStartTag(false);
    incLevel();
    for (Entry<String, Object> entry : meta.entrySet()) {
      writeValIn("meta entry", entry.getKey(), escapePropertyRefs(entry.getValue()));
    }
    decLevel();
    endTag(SchemaMetadata.META);
  }

  /**
   * Doubles every {@code $} in string values. Schema text goes through property substitution on
   * load, which turns {@code $$} back into {@code $}, so metadata values round-trip unchanged
   * instead of being treated as {@code ${...}} references.
   */
  @SuppressWarnings({"unchecked"})
  private static Object escapePropertyRefs(Object value) {
    if (value instanceof String s) {
      return s.replace("$", "$$");
    }
    if (value instanceof SimpleOrderedMap<?> map) {
      SimpleOrderedMap<Object> result = new SimpleOrderedMap<>(map.size());
      for (Map.Entry<String, ?> e : map) {
        result.add(e.getKey(), escapePropertyRefs(e.getValue()));
      }
      return result;
    }
    if (value instanceof List<?> list) {
      return list.stream().map(SchemaXmlWriter::escapePropertyRefs).toList();
    }
    return value;
  }

  @SuppressWarnings({"unchecked"})
  private void writeFieldTypes(List<SimpleOrderedMap<Object>> fieldTypePropertiesList)
      throws IOException {
    final String outerContext = context;
    for (SimpleOrderedMap<Object> fieldTypeProperties : fieldTypePropertiesList) {
      SimpleOrderedMap<Object> analyzerProperties = null;
      SimpleOrderedMap<Object> indexAnalyzerProperties = null;
      SimpleOrderedMap<Object> queryAnalyzerProperties = null;
      SimpleOrderedMap<Object> multiTermAnalyzerProperties = null;
      SimpleOrderedMap<Object> perFieldSimilarityProperties = null;
      Map<String, Object> metaProperties = null;
      context = IndexSchema.FIELD_TYPE + " '" + fieldTypeProperties.get(NAME) + "'";
      openStartTag(IndexSchema.FIELD_TYPE);

      for (Entry<String, Object> fieldTypeProperty : fieldTypeProperties) {
        String fieldTypePropName = fieldTypeProperty.getKey();
        Object fieldTypePropValue = fieldTypeProperty.getValue();

        switch (fieldTypePropName) {
          case FieldType.ANALYZER ->
              analyzerProperties = (SimpleOrderedMap<Object>) fieldTypePropValue;
          case FieldType.INDEX_ANALYZER ->
              indexAnalyzerProperties = (SimpleOrderedMap<Object>) fieldTypePropValue;
          case FieldType.QUERY_ANALYZER ->
              queryAnalyzerProperties = (SimpleOrderedMap<Object>) fieldTypePropValue;
          case FieldType.MULTI_TERM_ANALYZER ->
              multiTermAnalyzerProperties = (SimpleOrderedMap<Object>) fieldTypePropValue;
          case FieldType.SIMILARITY ->
              perFieldSimilarityProperties = (SimpleOrderedMap<Object>) fieldTypePropValue;
          case SchemaMetadata.META -> {
            // A plugin may declare its own string "meta" argument; keep it as an attribute.
            if (fieldTypePropValue instanceof Map) {
              metaProperties = (Map<String, Object>) fieldTypePropValue;
            } else {
              writeAttr(fieldTypePropName, fieldTypePropValue.toString());
            }
          }
          default -> writeAttr(fieldTypePropName, fieldTypePropValue.toString());
        }
      }

      boolean isEmptyTag =
          null == analyzerProperties
              && null == indexAnalyzerProperties
              && null == queryAnalyzerProperties
              && null == multiTermAnalyzerProperties
              && null == perFieldSimilarityProperties
              && null == metaProperties;
      if (isEmptyTag) {
        closeStartTag(true);
      } else {
        closeStartTag(false);
        incLevel();
        if (null != metaProperties) writeMeta(metaProperties);
        if (null != analyzerProperties) writeAnalyzer(analyzerProperties, null);
        if (null != indexAnalyzerProperties)
          writeAnalyzer(indexAnalyzerProperties, FieldType.INDEX);
        if (null != queryAnalyzerProperties)
          writeAnalyzer(queryAnalyzerProperties, FieldType.QUERY);
        if (null != multiTermAnalyzerProperties)
          writeAnalyzer(multiTermAnalyzerProperties, FieldType.MULTI_TERM);
        if (null != perFieldSimilarityProperties) writeSimilarity(perFieldSimilarityProperties);
        decLevel();
        endTag(IndexSchema.FIELD_TYPE);
      }
    }
    context = outerContext;
  }

  private void writeSimilarity(SimpleOrderedMap<Object> similarityProperties) throws IOException {
    openStartTag(IndexSchema.SIMILARITY);
    writeAttr(
        SimilarityFactory.CLASS_NAME,
        similarityProperties.get(SimilarityFactory.CLASS_NAME).toString());
    if (similarityProperties.size() > 1) {
      closeStartTag(false);
      incLevel();
      for (Entry<String, Object> entry : similarityProperties) {
        if (!SimilarityFactory.CLASS_NAME.equals(entry.getKey())) {
          writeValIn("similarity parameter", entry.getKey(), entry.getValue());
        }
      }
      decLevel();
      endTag(IndexSchema.SIMILARITY);
    } else {
      closeStartTag(true);
    }
  }

  @SuppressWarnings({"unchecked"})
  private void writeAnalyzer(SimpleOrderedMap<Object> analyzerProperties, String analyzerType)
      throws IOException {
    openStartTag(FieldType.ANALYZER);
    if (null != analyzerType) {
      writeAttr(FieldType.TYPE, analyzerType);
    }
    List<SimpleOrderedMap<Object>> charFilterPropertiesList = null;
    SimpleOrderedMap<Object> tokenizerProperties = null;
    List<SimpleOrderedMap<Object>> filterPropertiesList = null;

    for (Entry<String, Object> analyzerProperty : analyzerProperties) {
      String name = analyzerProperty.getKey();
      Object value = analyzerProperty.getValue();
      switch (name) {
        case FieldType.CHAR_FILTERS ->
            charFilterPropertiesList = (List<SimpleOrderedMap<Object>>) value;
        case FieldType.TOKENIZER -> tokenizerProperties = (SimpleOrderedMap<Object>) value;
        case FieldType.FILTERS -> filterPropertiesList = (List<SimpleOrderedMap<Object>>) value;
        case FieldType.CLASS_NAME -> {
          if (!"solr.TokenizerChain".equals(value)) {
            writeAttr(name, value.toString());
          }
        }
        case IndexSchema.LUCENE_MATCH_VERSION_PARAM -> writeAttr(name, value.toString());
      }
    }
    boolean isEmptyTag =
        null == charFilterPropertiesList
            && null == tokenizerProperties
            && null == filterPropertiesList;
    if (isEmptyTag) {
      closeStartTag(true);
    } else {
      closeStartTag(false);
      incLevel();
      if (null != charFilterPropertiesList) {
        for (SimpleOrderedMap<Object> charFilterProperties : charFilterPropertiesList) {
          openStartTag(FieldType.CHAR_FILTER);
          for (Entry<String, Object> entry : charFilterProperties) {
            writeAttr(entry.getKey(), entry.getValue().toString());
          }
          closeStartTag(true);
        }
      }
      if (null != tokenizerProperties) {
        openStartTag(FieldType.TOKENIZER);
        for (Entry<String, Object> entry : tokenizerProperties) {
          writeAttr(entry.getKey(), entry.getValue().toString());
        }
        closeStartTag(true);
      }
      if (null != filterPropertiesList) {
        for (SimpleOrderedMap<Object> filterProperties : filterPropertiesList) {
          openStartTag(FieldType.FILTER);
          for (Entry<String, Object> entry : filterProperties) {
            writeAttr(entry.getKey(), entry.getValue().toString());
          }
          closeStartTag(true);
        }
      }
      decLevel();
      endTag(FieldType.ANALYZER);
    }
  }

  void openStartTag(String tag) throws IOException {
    if (doIndent) indent();
    writer.write('<');
    writer.write(tag);
  }

  void closeStartTag(boolean isEmptyTag) throws IOException {
    if (isEmptyTag) writer.write('/');
    writer.write('>');
  }

  void endTag(String tag) throws IOException {
    endTag(tag, true);
  }

  void endTag(String tag, boolean indentThisTag) throws IOException {
    if (doIndent && indentThisTag) indent();

    writer.write('<');
    writer.write('/');
    writer.write(tag);
    writer.write('>');
  }

  /** Writes the XML attribute name/val. A null val means that the attribute is missing. */
  private void writeAttr(String name, String val) throws IOException {
    writeAttr(name, val, true);
  }

  public void writeAttr(String name, String val, boolean escape) throws IOException {
    if (val != null) {
      if (!isXmlName(name)) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            context + ": attribute name '" + name + "' cannot be stored in the schema");
      }
      writer.write(' ');
      writer.write(name);
      writer.write("=\"");
      if (escape) {
        writeEscaped(val, name);
      } else {
        writer.write(val);
      }
      writer.write('"');
    }
  }

  /** Whether a string is usable as an XML name; a bit stricter than the XML 1.0 specification. */
  private static boolean isXmlName(String name) {
    int[] codePoints = name.codePoints().toArray();
    if (codePoints.length == 0) {
      return false;
    }
    for (int i = 0; i < codePoints.length; i++) {
      int cp = codePoints[i];
      boolean ok =
          cp == '_'
              || cp == ':'
              || Character.isLetter(cp)
              || (i > 0 && (cp == '-' || cp == '.' || Character.isDigit(cp)));
      if (!ok) {
        return false;
      }
    }
    return true;
  }

  /** Whether XML 1.0 can store the code point. */
  private static boolean isXmlChar(int cp) {
    return cp == 0x9
        || cp == 0xA
        || cp == 0xD
        || (cp >= 0x20 && cp <= 0xD7FF)
        || (cp >= 0xE000 && cp <= 0xFFFD)
        || (cp >= 0x10000 && cp <= 0x10FFFF);
  }

  /** Fails with a 400 if the string has a character that XML 1.0 cannot store. */
  private void checkXmlChars(String val, String attribute) {
    val.codePoints()
        .filter(cp -> !isXmlChar(cp))
        .findFirst()
        .ifPresent(
            cp -> {
              throw new SolrException(
                  SolrException.ErrorCode.BAD_REQUEST,
                  context
                      + (attribute == null ? "" : ", attribute '" + attribute + "'")
                      + String.format(
                          Locale.ROOT, ": character U+%04X cannot be stored in the schema", cp));
            });
  }

  /**
   * Writes a string as an attribute value, or as element text if {@code attribute} is null. The XML
   * parser turns a raw carriage return into a newline, and in an attribute value a raw tab or
   * newline into a space, so these are written as character references.
   *
   * @param attribute the name of the attribute, or null for element text
   */
  private void writeEscaped(String val, String attribute) throws IOException {
    checkXmlChars(val, attribute);
    final boolean text = attribute == null;
    for (int i = 0; i < val.length(); i++) {
      char ch = val.charAt(i);
      switch (ch) {
        case '&' -> writer.write("&amp;");
        case '<' -> writer.write("&lt;");
        case '\r' -> writer.write("&#13;");
        case '>' -> writer.write(text ? "&gt;" : ">");
        case '"' -> writer.write(text ? "\"" : "&quot;");
        case '\t' -> writer.write(text ? "\t" : "&#9;");
        case '\n' -> writer.write(text ? "\n" : "&#10;");
        default -> writer.write(ch);
      }
    }
  }

  @Override
  public void writeNamedList(String name, NamedList<?> val) throws IOException {
    int sz = val.size();
    startTag("lst", name, sz <= 0);
    if (sz > 0) {
      incLevel();
      for (Map.Entry<String, ?> entry : val) {
        writeVal(entry.getKey(), entry.getValue());
      }
      decLevel();
      if (doIndent) indent();
      writer.write("</lst>");
    }
  }

  void startTag(String tag, String name, boolean closeTag) throws IOException {
    if (doIndent) indent();

    writer.write('<');
    writer.write(tag);
    if (name != null) {
      writeAttr(NAME, name);
      if (closeTag) {
        writer.write("/>");
      } else {
        writer.write(">");
      }
    } else {
      if (closeTag) {
        writer.write("/>");
      } else {
        writer.write('>');
      }
    }
  }

  @Override
  public void writeMap(String name, Map<?, ?> map, boolean excludeOuter, boolean isFirstVal)
      throws IOException {
    int sz = map.size();

    if (!excludeOuter) {
      startTag("lst", name, sz <= 0);
      incLevel();
    }

    for (Map.Entry<?, ?> entry : map.entrySet()) {
      Object k = entry.getKey();
      Object v = entry.getValue();
      // if (sz<indentThreshold) indent();
      writeVal(null == k ? null : k.toString(), v);
    }

    if (!excludeOuter) {
      decLevel();
      if (sz > 0) {
        if (doIndent) indent();
        writer.write("</lst>");
      }
    }
  }

  @Override
  public void writeArray(String name, Object[] val, boolean raw) throws IOException {
    writeArray(name, Arrays.asList(val).iterator(), raw);
  }

  @Override
  public void writeArray(String name, Iterator<?> iter, boolean raw) throws IOException {
    if (iter.hasNext()) {
      startTag("arr", name, false);
      incLevel();
      while (iter.hasNext()) {
        writeVal(null, iter.next(), raw);
      }
      decLevel();
      if (doIndent) indent();
      writer.write("</arr>");
    } else {
      startTag("arr", name, true);
    }
  }

  @Override
  public void writeArray(String name, Iterator<?> iter, int size, boolean raw) throws IOException {
    writeArray(name, iter, raw);
  }

  //
  // Primitive types
  //

  @Override
  public void writeNull(String name) throws IOException {
    writePrim("null", name, "", false);
  }

  @Override
  public void writeStr(String name, String val, boolean escape) throws IOException {
    writePrim("str", name, val, escape);
  }

  @Override
  public void writeInt(String name, String val) throws IOException {
    writePrim("int", name, val, false);
  }

  @Override
  public void writeLong(String name, String val) throws IOException {
    writePrim("long", name, val, false);
  }

  @Override
  public void writeBool(String name, String val) throws IOException {
    writePrim("bool", name, val, false);
  }

  @Override
  public void writeFloat(String name, String val) throws IOException {
    writePrim("float", name, val, false);
  }

  @Override
  public void writeFloat(String name, float val) throws IOException {
    writeFloat(name, Float.toString(val));
  }

  @Override
  public void writeDouble(String name, String val) throws IOException {
    writePrim("double", name, val, false);
  }

  @Override
  public void writeDouble(String name, double val) throws IOException {
    writeDouble(name, Double.toString(val));
  }

  @Override
  public void writeDate(String name, String val) throws IOException {
    writePrim("date", name, val, false);
  }

  //
  // OPT - specific writeInt, writeFloat, methods might be faster since
  // there would be less write calls (write("<int name=\"" + name + ... + </int>)
  //
  private void writePrim(String tag, String name, String val, boolean escape) throws IOException {
    int contentLen = val == null ? 0 : val.length();

    startTag(tag, name, contentLen == 0);
    if (contentLen == 0) return;

    if (escape) {
      writeEscaped(val, null);
    } else {
      writer.write(val, 0, contentLen);
    }

    writer.write('<');
    writer.write('/');
    writer.write(tag);
    writer.write('>');
  }

  @Override
  public void writeStartDocumentList(
      String name, long start, int size, long numFound, Float maxScore, Boolean numFoundExact)
      throws IOException {
    // no-op
  }

  @Override
  public void writeSolrDocument(String name, SolrDocument doc, ReturnFields returnFields, int idx)
      throws IOException {
    // no-op
  }

  @Override
  public void writeEndDocumentList() throws IOException {
    // no-op
  }
}
