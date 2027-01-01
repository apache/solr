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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import org.apache.solr.common.ConfigNode;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.schema.SchemaMetadataValidator;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;
import org.apache.solr.common.util.DOMUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.response.SchemaXmlWriter;

/**
 * Descriptive metadata attached to a schema, a field type, a field or a dynamic field. It is
 * persisted as a {@code <meta>} child element with typed children ({@code str}, {@code int}, {@code
 * long}, {@code float}, {@code double}, {@code bool}, {@code null}, and nested {@code lst} / {@code
 * arr}), and exposed as a {@code meta} property. Metadata never affects indexing, querying or
 * schema compatibility.
 *
 * <p>Instances are immutable. Keys are unique at every nesting level. Values are {@link String},
 * {@link Integer}, {@link Long}, {@link Float}, {@link Double}, {@link Boolean}, {@code null},
 * nested maps and lists of those.
 */
public final class SchemaMetadata {

  /** Element and property name used for metadata. */
  public static final String META = SchemaMetadataValidator.META;

  /**
   * Boolean Schema API read parameter, default {@link #INCLUDE_METADATA_DEFAULT}: whether responses
   * include metadata.
   */
  public static final String INCLUDE_METADATA = "includeMetadata";

  /** Whether Schema API reads include metadata when the request does not say. */
  public static final boolean INCLUDE_METADATA_DEFAULT = false;

  /**
   * Boolean Schema API read parameter, default false: whether the metadata of the schema and of the
   * fields includes the {@code solr:} keys that Solr derives. Takes effect only with {@link
   * #INCLUDE_METADATA}, and never in the {@code schema.xml} format.
   */
  public static final String SHOW_SOLR_METADATA = "showSolrMetadata";

  /** Attribute names that suggest metadata was meant; errors about them point to {@code <meta>}. */
  private static final Set<String> METADATA_LIKE_ATTRIBUTES =
      Set.of(META, "metadata", "description");

  /**
   * Hard limit on nesting while parsing, applied before validation so that deeply nested input
   * cannot exhaust the stack. The configurable depth limit cannot be set higher.
   */
  static final int MAX_PARSE_DEPTH = SchemaMetadataValidator.MAX_DEPTH_CEILING;

  public static final SchemaMetadata EMPTY = new SchemaMetadata(Map.of());

  private final Map<String, Object> entries;

  /**
   * Creates schema metadata from the supplied entry map. Private constructor, use one of the static
   * factory methods for creation.
   *
   * @param entries unmodifiable map with the metadata entries to store
   */
  private SchemaMetadata(Map<String, Object> entries) {
    this.entries = entries;
  }

  /** Returns true if there are no entries. */
  public boolean isEmpty() {
    return entries.isEmpty();
  }

  /** Returns the value of a top-level entry, or null if absent. */
  public Object get(String key) {
    return entries.get(key);
  }

  /** Returns an unmodifiable view of the entries, with nested maps and lists also unmodifiable. */
  public Map<String, Object> getEntries() {
    return entries;
  }

  /**
   * Returns the entries as a new {@link SimpleOrderedMap}, with nested maps also converted to
   * {@link SimpleOrderedMap}, for use in property output and schema persistence.
   */
  public SimpleOrderedMap<Object> toMap() {
    return toSimpleOrderedMap(entries);
  }

  /** Like {@link #toMap()}, with the given derived entries after the stored ones. */
  SimpleOrderedMap<Object> toMap(Map<String, Object> derived) {
    SimpleOrderedMap<Object> result = toMap();
    for (Map.Entry<String, Object> e : derived.entrySet()) {
      result.add(e.getKey(), toOutput(e.getValue()));
    }
    return result;
  }

  /** Like {@link #fromConfigNode(ConfigNode, String, Map)}, for an element with no derived keys. */
  public static SchemaMetadata fromConfigNode(ConfigNode owner, String context) {
    return fromConfigNode(owner, context, Map.of());
  }

  /**
   * Parses the {@code <meta>} child of a schema element. Rejects more than one {@code <meta>}
   * child, unknown tags, missing names and duplicate names, checks {@code solr:} keys, then
   * validates the result. A {@code solr:} key with the value Solr derives for the element is
   * dropped; any other {@code solr:} key is rejected.
   *
   * @param owner the element that may have a {@code <meta>} child, e.g. a {@code <field>}
   * @param context names the owning element in error messages, e.g. {@code field 'id'}
   * @param derived the {@code solr:} entries Solr derives for the element, see {@link
   *     DerivedMetadata}
   */
  static SchemaMetadata fromConfigNode(
      ConfigNode owner, String context, Map<String, Object> derived) {
    List<ConfigNode> metaNodes = owner.getAll(META);
    if (metaNodes.isEmpty()) {
      return EMPTY;
    }
    if (metaNodes.size() > 1) {
      throw error(context, "more than one <" + META + "> element");
    }
    Map<String, Object> parsed = parseMap(metaNodes.get(0), context, META, 0);
    return of(parsed, context, derived);
  }

  /** Like {@link #fromObject(Object, String, Map)}, for an element with no derived keys. */
  public static SchemaMetadata fromObject(Object value, String context) {
    return fromObject(value, context, Map.of());
  }

  /**
   * Builds metadata from a property value: an existing {@link SchemaMetadata}, a {@link Map} (e.g.
   * parsed JSON) or a {@link NamedList} (e.g. plugin configuration). Integral numbers become {@link
   * Integer} when they fit, otherwise {@link Long}; other numbers keep their type, except {@link
   * BigDecimal} which becomes {@link Double}. A {@code solr:} key with the value Solr derives for
   * the element is dropped; any other {@code solr:} key is rejected.
   *
   * @param value the property value, may be null
   * @param context names the owning element in error messages, e.g. {@code field 'id'}
   * @param derived the {@code solr:} entries Solr derives for the element, see {@link
   *     DerivedMetadata}
   */
  static SchemaMetadata fromObject(Object value, String context, Map<String, Object> derived) {
    if (value == null) {
      return EMPTY;
    }
    if (value instanceof SchemaMetadata metadata) {
      return metadata;
    }
    if (!(value instanceof Map || value instanceof NamedList)) {
      throw error(context, "expected an object, got " + describe(value));
    }
    @SuppressWarnings("unchecked")
    Map<String, Object> normalized = (Map<String, Object>) normalize(value, context, META, 0);
    return of(normalized, context, derived);
  }

  private static SchemaMetadata of(
      Map<String, Object> parsed, String context, Map<String, Object> derived) {
    checkSolrKeys(parsed, context, derived);
    Map<String, Object> entries = SchemaMetadataVocabulary.withoutSolrKeys(parsed);
    SchemaMetadataValidator.validate(entries, context);
    if (entries.isEmpty()) {
      return EMPTY;
    }
    return new SchemaMetadata(entries);
  }

  /**
   * Checks {@code solr:} keys, which {@link #of} then removes. A {@code solr:} key must be one Solr
   * derives, with the value Solr derives for the element, so that metadata read with the derived
   * keys can be sent back. For a {@link DerivedMetadata.AnyValue} the value can be any of that
   * kind.
   */
  private static void checkSolrKeys(
      Map<String, Object> entries, String context, Map<String, Object> derived) {
    Map<String, String> seen = new HashMap<>();
    for (Map.Entry<String, Object> e : entries.entrySet()) {
      String key = e.getKey();
      if (!SchemaMetadataVocabulary.isSolrKey(key)) {
        continue;
      }
      String path = "'" + META + "/" + key + "'";
      String previous = seen.put(SchemaMetadataVocabulary.qualifiedKey(key), key);
      if (previous != null) {
        throw error(
            context, "duplicate key " + path + ", also given as '" + META + "/" + previous + "'");
      }
      if (!DerivedMetadata.isDerivedKey(key)) {
        throw error(
            context,
            "unknown key "
                + path
                + ": the "
                + SchemaMetadataVocabulary.SOLR_PREFIX
                + ": prefix is for the keys Solr derives, "
                + DerivedMetadata.KEYS_DESCRIPTION);
      }
      Object expected = derived.get(SchemaMetadataVocabulary.qualifiedKey(key));
      if (expected == null) {
        throw error(
            context,
            path + " is derived by Solr and can't be set; Solr doesn't derive it for this element");
      }
      boolean accepted =
          expected instanceof DerivedMetadata.AnyValue any
              ? any.matches(e.getValue())
              : expected.equals(e.getValue());
      if (!accepted) {
        throw error(
            context,
            path
                + " is derived by Solr and can't be set. Its value must be "
                + switch (expected) {
                  case String s -> "the string '" + s + "'";
                  case Boolean b -> "the boolean " + b;
                  case DerivedMetadata.AnyValue any -> any.description;
                  default -> "the map " + expected;
                });
      }
    }
  }

  private static void checkNesting(String context, String path, int depth) {
    if (depth > MAX_PARSE_DEPTH) {
      throw error(context, "'" + path + "' is nested deeper than " + MAX_PARSE_DEPTH + " levels");
    }
  }

  private static Map<String, Object> parseMap(
      ConfigNode node, String context, String path, int depth) {
    checkNesting(context, path, depth);
    Map<String, Object> result = new LinkedHashMap<>();
    node.forEachChild(
        child -> {
          String tag = child.name();
          String name = child.attributes().get("name");
          if (name == null || name.isEmpty()) {
            throw error(context, "<" + tag + "> in " + path + " has no 'name'");
          }
          String childPath = path + "/" + name;
          if (result.containsKey(name)) {
            throw error(context, "duplicate name '" + childPath + "'");
          }
          result.put(name, parseValue(child, context, childPath, depth));
          return Boolean.TRUE;
        });
    return Collections.unmodifiableMap(result);
  }

  private static List<Object> parseList(ConfigNode node, String context, String path, int depth) {
    checkNesting(context, path, depth);
    List<Object> result = new ArrayList<>();
    node.forEachChild(
        child -> {
          result.add(parseValue(child, context, path + "[" + result.size() + "]", depth));
          return Boolean.TRUE;
        });
    return Collections.unmodifiableList(result);
  }

  private static Object parseValue(ConfigNode node, String context, String path, int depth) {
    String tag = node.name();
    if ("lst".equals(tag)) {
      return parseMap(node, context, path, depth + 1);
    }
    if ("arr".equals(tag)) {
      return parseList(node, context, path, depth + 1);
    }
    if (!DOMUtil.NL_TAGS.contains(tag)) {
      throw error(
          context,
          "unknown tag <"
              + tag
              + "> at '"
              + path
              + "', expected one of "
              + DOMUtil.NL_TAGS
              + ", lst or arr");
    }
    List<ConfigNode> nested = node.getAll(null, null);
    if (!nested.isEmpty()) {
      throw error(
          context,
          "<" + tag + "> at '" + path + "' contains element <" + nested.get(0).name() + ">");
    }
    String text = node.txt();
    try {
      return DOMUtil.parseVal(tag, path, text == null ? "" : text);
    } catch (SolrException e) {
      throw error(context, "invalid <" + tag + "> value at '" + path + "': \"" + text + "\"", e);
    }
  }

  private static Object normalize(Object value, String context, String path, int depth) {
    if (value == null
        || value instanceof String
        || value instanceof Boolean
        || value instanceof Integer
        || value instanceof Float
        || value instanceof Double) {
      return value;
    }
    if (value instanceof Long l) {
      return narrow(l);
    }
    if (value instanceof BigInteger bigInteger) {
      try {
        return narrow(bigInteger.longValueExact());
      } catch (ArithmeticException e) {
        throw error(context, "number at '" + path + "' does not fit in a long: " + value);
      }
    }
    if (value instanceof BigDecimal bigDecimal) {
      return bigDecimal.doubleValue();
    }
    if (value instanceof NamedList<?> namedList) {
      checkNesting(context, path, depth);
      Map<String, Object> result = new LinkedHashMap<>();
      for (Map.Entry<String, ?> e : namedList) {
        String key = e.getKey();
        if (key == null) {
          throw error(context, "missing name at '" + path + "'");
        }
        if (result.containsKey(key)) {
          throw error(context, "duplicate key '" + path + "/" + key + "'");
        }
        result.put(key, normalize(e.getValue(), context, path + "/" + key, depth + 1));
      }
      return Collections.unmodifiableMap(result);
    }
    if (value instanceof Map<?, ?> map) {
      checkNesting(context, path, depth);
      Map<String, Object> result = new LinkedHashMap<>();
      for (Map.Entry<?, ?> e : map.entrySet()) {
        if (!(e.getKey() instanceof String key)) {
          throw error(context, "non-string key at '" + path + "': " + e.getKey());
        }
        result.put(key, normalize(e.getValue(), context, path + "/" + key, depth + 1));
      }
      return Collections.unmodifiableMap(result);
    }
    if (value instanceof List<?> list) {
      checkNesting(context, path, depth);
      List<Object> result = new ArrayList<>();
      for (Object item : list) {
        result.add(normalize(item, context, path + "[" + result.size() + "]", depth + 1));
      }
      return Collections.unmodifiableList(result);
    }
    throw error(context, "unsupported value at '" + path + "': " + describe(value));
  }

  private static Object narrow(long l) {
    return (l >= Integer.MIN_VALUE && l <= Integer.MAX_VALUE) ? (Object) (int) l : (Object) l;
  }

  private static SimpleOrderedMap<Object> toSimpleOrderedMap(Map<String, Object> map) {
    SimpleOrderedMap<Object> result = new SimpleOrderedMap<>(map.size());
    for (Map.Entry<String, Object> e : map.entrySet()) {
      result.add(e.getKey(), toOutput(e.getValue()));
    }
    return result;
  }

  @SuppressWarnings("unchecked")
  private static Object toOutput(Object value) {
    if (value instanceof Map) {
      return toSimpleOrderedMap((Map<String, Object>) value);
    }
    if (value instanceof List<?> list) {
      List<Object> result = new ArrayList<>(list.size());
      for (Object item : list) {
        result.add(toOutput(item));
      }
      return result;
    }
    return value;
  }

  private static String describe(Object value) {
    return value.getClass().getSimpleName() + " (" + value + ")";
  }

  /**
   * Returns a hint to append to an "invalid attribute" error when any of the names looks like an
   * attempt to add metadata as an attribute, otherwise an empty string.
   */
  public static String attributeHint(Iterable<String> attributeNames) {
    for (String name : attributeNames) {
      if (METADATA_LIKE_ATTRIBUTES.contains(name)) {
        return ". '"
            + name
            + "' is not an attribute: put descriptive metadata in a <"
            + META
            + "> child element (JSON: a \""
            + META
            + "\" object)";
      }
    }
    return "";
  }

  /**
   * Checks that all metadata in the schema, on the schema itself and on its field types, fields and
   * dynamic fields, stays within the total size limit.
   */
  static void validateTotalSize(IndexSchema schema) {
    SchemaMetadataValidator.validateTotalSize(
        totalSize(schema),
        "schema '"
            + (schema.getSchemaName() != null ? schema.getSchemaName() : schema.getResourceName())
            + "'",
        SchemaMetadataValidator.Limits.fromSystemProperties());
  }

  /** Returns true if all metadata in the schema stays within the total size limit. */
  public static boolean fitsTotalSize(IndexSchema schema) {
    return totalSize(schema)
        <= SchemaMetadataValidator.Limits.fromSystemProperties().maxTotalSize();
  }

  /**
   * Returns the size of all {@code <meta>} elements in the schema file, in UTF-8 bytes, as checked
   * by the total limit.
   */
  static long totalSize(IndexSchema schema) {
    long total = xmlSize(schema.getMetadata(), 1);
    for (FieldType fieldType : schema.getFieldTypes().values()) {
      total += xmlSize(fieldType.getMetadata(), 2);
    }
    for (SchemaField field : schema.getFields().values()) {
      total += xmlSize(field.getMetadata(), 2);
    }
    for (IndexSchema.DynamicField dynamicField : schema.getDynamicFields()) {
      total += xmlSize(dynamicField.getPrototype().getMetadata(), 2);
    }
    return total;
  }

  private static long xmlSize(SchemaMetadata metadata, int level) {
    return metadata.isEmpty() ? 0 : SchemaXmlWriter.metaSize(metadata.toMap(), level);
  }

  static SolrException error(String context, String message) {
    return SchemaMetadataValidator.error(context, message);
  }

  static SolrException error(String context, String message, Throwable cause) {
    return SchemaMetadataValidator.error(context, message, cause);
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof SchemaMetadata other && entries.equals(other.entries);
  }

  @Override
  public int hashCode() {
    return Objects.hashCode(entries);
  }

  @Override
  public String toString() {
    return entries.toString();
  }
}
