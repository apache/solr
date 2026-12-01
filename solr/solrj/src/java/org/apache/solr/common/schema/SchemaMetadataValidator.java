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
package org.apache.solr.common.schema;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrException.ErrorCode;
import org.apache.solr.common.util.ByteUtils;
import org.apache.solr.common.util.EnvUtils;
import org.noggit.CharArr;
import org.noggit.JSONWriter;

/**
 * Checks descriptive schema metadata. Solr runs every metadata value through {@link #validate(Map,
 * String)} before it enters a schema, and checks the total size of a schema's metadata with {@link
 * #validateTotalSize(long, String, Limits)}. Clients may run the same checks, but the limits come
 * from the system properties of the JVM that runs them, so only the server's check is binding.
 *
 * <p>Rules:
 *
 * <ul>
 *   <li>Keys look like {@code prefix:name} or {@code name}: the prefix matches {@code
 *       [A-Za-z][A-Za-z0-9]*} and the name {@code [A-Za-z][A-Za-z0-9_.-]*}.
 *   <li>Top-level keys follow {@link SchemaMetadataVocabulary}: a key without a prefix must be a
 *       DCMI Term, a {@code dc:} key must name one, and {@code solr:} is reserved. {@code
 *       description} and {@code dc:description} are the same key and can't both be given. Keys in
 *       nested maps are checked for syntax only.
 *   <li>Values are strings, integers, longs, floats, doubles, booleans, null, and nested maps and
 *       lists of those.
 *   <li>Key length, string length, the number of entries, the nesting depth and the total size per
 *       schema are limited; see {@link Limits}.
 * </ul>
 */
public final class SchemaMetadataValidator {

  /** Element and property name used for metadata. */
  public static final String META = "meta";

  /** Syntax of every key, top-level or nested. */
  private static final Pattern KEY_PATTERN =
      Pattern.compile("(?:[A-Za-z][A-Za-z0-9]*:)?[A-Za-z][A-Za-z0-9_.-]*");

  public static final String PROP_KEY_LENGTH_MAX = "solr.schema.meta.key.length.max";
  public static final String PROP_STRING_LENGTH_MAX = "solr.schema.meta.string.length.max";
  public static final String PROP_ENTRIES_MAX = "solr.schema.meta.entries.max";
  public static final String PROP_DEPTH_MAX = "solr.schema.meta.depth.max";
  public static final String PROP_TOTAL_SIZE_MAX = "solr.schema.meta.total.size.max";

  /**
   * Metadata limits.
   *
   * @param maxKeyLength longest key, in characters
   * @param maxStringLength longest string value, in characters
   * @param maxEntries most entries in one element's metadata, counting nested entries and list
   *     items
   * @param maxDepth deepest nesting of maps and lists
   * @param maxTotalSize largest total size of all metadata in a schema, in bytes of compact JSON
   */
  public record Limits(
      int maxKeyLength, int maxStringLength, int maxEntries, int maxDepth, long maxTotalSize) {

    /** The default limits. */
    public static final Limits DEFAULTS = new Limits(64, 1024, 64, 3, 256 * 1024);

    /** Returns the limits set by system properties, with {@link #DEFAULTS} for those not set. */
    public static Limits fromSystemProperties() {
      return new Limits(
          EnvUtils.getPropertyAsInteger(PROP_KEY_LENGTH_MAX, DEFAULTS.maxKeyLength),
          EnvUtils.getPropertyAsInteger(PROP_STRING_LENGTH_MAX, DEFAULTS.maxStringLength),
          EnvUtils.getPropertyAsInteger(PROP_ENTRIES_MAX, DEFAULTS.maxEntries),
          EnvUtils.getPropertyAsInteger(PROP_DEPTH_MAX, DEFAULTS.maxDepth),
          EnvUtils.getPropertyAsLong(PROP_TOTAL_SIZE_MAX, DEFAULTS.maxTotalSize));
    }
  }

  private SchemaMetadataValidator() {}

  /**
   * Validates one element's metadata with the limits from system properties.
   *
   * @param entries top-level entries, with nested values as maps and lists
   * @param context names the owning element in error messages, e.g. {@code field 'id'}
   * @throws SolrException with code 400 if a rule is broken
   */
  public static void validate(Map<String, ?> entries, String context) {
    validate(entries, context, Limits.fromSystemProperties());
  }

  /** Validates one element's metadata with the given limits. */
  public static void validate(Map<String, ?> entries, String context, Limits limits) {
    new Walk(context, limits).map(entries, META, 0);
    checkVocabulary(entries, context);
  }

  /** Returns the size of one element's metadata: its length in bytes as compact JSON. */
  public static long size(Map<String, ?> entries) {
    if (entries.isEmpty()) {
      return 0;
    }
    CharArr json = new CharArr();
    new JSONWriter(json, -1).write(entries);
    return ByteUtils.calcUTF16toUTF8Length(json, 0, json.size());
  }

  /**
   * Checks the total size of a schema's metadata, the sum of {@link #size(Map)} over the schema and
   * all its field types, fields and dynamic fields.
   *
   * @param context names the schema in error messages, e.g. {@code schema 'example'}
   */
  public static void validateTotalSize(long totalSize, String context, Limits limits) {
    if (totalSize > limits.maxTotalSize()) {
      throw limitError(
          context,
          "all metadata in the schema together is "
              + totalSize
              + " bytes as JSON, more than the limit of "
              + limits.maxTotalSize()
              + " bytes",
          "Reduce the metadata",
          PROP_TOTAL_SIZE_MAX);
    }
  }

  /** Creates the 400 error used for invalid metadata. */
  public static SolrException error(String context, String message) {
    return error(context, message, null);
  }

  /** Creates the 400 error used for invalid metadata, with a cause. */
  public static SolrException error(String context, String message, Throwable cause) {
    return new SolrException(
        ErrorCode.BAD_REQUEST, "Invalid '" + META + "' for " + context + ": " + message, cause);
  }

  private static SolrException limitError(
      String context, String problem, String remedy, String property) {
    return error(
        context,
        problem
            + ". "
            + remedy
            + ", or raise the limit with the system property "
            + property
            + " (environment variable "
            + property.toUpperCase(Locale.ROOT).replace('.', '_')
            + ")");
  }

  /**
   * Checks top-level keys against {@link SchemaMetadataVocabulary}, and rejects two spellings of
   * the same DCMI Term.
   */
  private static void checkVocabulary(Map<String, ?> entries, String context) {
    Map<String, String> qualified = new HashMap<>();
    for (String key : entries.keySet()) {
      String path = META + "/" + key;
      String prefix = SchemaMetadataVocabulary.prefix(key);
      if (prefix == null) {
        if (!SchemaMetadataVocabulary.isDcmiTerm(key)) {
          throw error(
              context,
              "unknown key '"
                  + path
                  + "': a key without a prefix must be a DCMI Term, such as 'description'."
                  + " Use a prefix for other keys, e.g. 'ext:"
                  + key
                  + "'");
        }
      } else if (SchemaMetadataVocabulary.DC_PREFIX.equals(prefix)) {
        String name = key.substring(prefix.length() + 1);
        if (!SchemaMetadataVocabulary.isDcmiTerm(name)) {
          throw error(
              context,
              "'"
                  + path
                  + "' is not a DCMI Term. Use another prefix for other keys, e.g. 'ext:"
                  + name
                  + "'");
        }
      } else if (SchemaMetadataVocabulary.RESERVED_PREFIX.equals(prefix)) {
        throw error(
            context,
            "'"
                + path
                + "' uses the prefix '"
                + prefix
                + ":', which is reserved for future Solr use. Use another prefix, e.g. 'ext:'");
      }
      String previous = qualified.put(SchemaMetadataVocabulary.qualifiedKey(key), key);
      if (previous != null) {
        throw error(
            context, "duplicate key '" + path + "', also given as '" + META + "/" + previous + "'");
      }
    }
  }

  /** One validation pass, counting entries across the whole element. */
  private static final class Walk {
    private final String context;
    private final Limits limits;
    private int count;

    Walk(String context, Limits limits) {
      this.context = context;
      this.limits = limits;
    }

    void map(Map<String, ?> map, String path, int depth) {
      for (Map.Entry<String, ?> e : map.entrySet()) {
        String key = e.getKey();
        String childPath = path + "/" + key;
        if (key.length() > limits.maxKeyLength()) {
          throw limitError(
              context,
              "key '" + childPath + "' is longer than " + limits.maxKeyLength() + " characters",
              "Shorten it",
              PROP_KEY_LENGTH_MAX);
        }
        if (!KEY_PATTERN.matcher(key).matches()) {
          throw error(
              context,
              "invalid key '"
                  + childPath
                  + "', keys must look like 'prefix:name' or 'name', matching "
                  + KEY_PATTERN.pattern());
        }
        value(e.getValue(), childPath, depth);
      }
    }

    @SuppressWarnings("unchecked")
    private void value(Object value, String path, int depth) {
      if (++count > limits.maxEntries()) {
        throw limitError(
            context,
            "more than " + limits.maxEntries() + " entries",
            "Remove some",
            PROP_ENTRIES_MAX);
      }
      if (value instanceof Map || value instanceof List) {
        if (depth + 1 > limits.maxDepth()) {
          throw limitError(
              context,
              "'" + path + "' is nested deeper than " + limits.maxDepth() + " levels",
              "Flatten it",
              PROP_DEPTH_MAX);
        }
        if (value instanceof Map) {
          map((Map<String, ?>) value, path, depth + 1);
        } else {
          List<?> list = (List<?>) value;
          for (int i = 0; i < list.size(); i++) {
            value(list.get(i), path + "[" + i + "]", depth + 1);
          }
        }
      } else if (value instanceof String s) {
        if (s.length() > limits.maxStringLength()) {
          throw limitError(
              context,
              "value of '" + path + "' is longer than " + limits.maxStringLength() + " characters",
              "Shorten it",
              PROP_STRING_LENGTH_MAX);
        }
      } else if (value != null
          && !(value instanceof Integer)
          && !(value instanceof Long)
          && !(value instanceof Float)
          && !(value instanceof Double)
          && !(value instanceof Boolean)) {
        throw error(
            context,
            "unsupported value type " + value.getClass().getSimpleName() + " at '" + path + "'");
      }
    }
  }
}
