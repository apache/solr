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

import static org.apache.solr.common.schema.SchemaMetadataVocabulary.DC_NAMESPACE;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.DC_PREFIX;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ENUM_FIRST;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ENUM_TOTAL;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_NEST_PARENT;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_NEST_PATH;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_ROOT;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_UNIQUE_KEY;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_VERSION;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_COPIED_FROM;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_ENUM_VALUES;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_ENUM_VALUES_PARTIAL;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_INTERNAL;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_NAMESPACE;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIX;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIXES;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_ROLE;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.IntStream;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;
import org.apache.solr.common.util.Utils;
import org.apache.solr.schema.EnumFieldType.EnumMapping;

/**
 * The {@code solr:} metadata keys Solr derives for the schema, for the fields it uses itself, for
 * the fields that copyField rules fill and for the fields with an enum type. They are never stored;
 * see {@link SchemaMetadataVocabulary}.
 */
final class DerivedMetadata {

  private static final Map<String, Object> SCHEMA_ENTRIES =
      Map.of(
          SOLR_PREFIXES,
          Collections.unmodifiableMap(
              Utils.makeMap(DC_PREFIX, DC_NAMESPACE, SOLR_PREFIX, SOLR_NAMESPACE)));

  /** The derived entries of the fields with fixed names, which are internal to Solr. */
  private static final Map<String, Map<String, Object>> FIXED_FIELD_ENTRIES =
      Map.of(
          CommonParams.VERSION_FIELD, internal(ROLE_VERSION),
          IndexSchema.ROOT_FIELD_NAME, internal(ROLE_ROOT),
          IndexSchema.NEST_PATH_FIELD_NAME, internal(ROLE_NEST_PATH),
          IndexSchema.NEST_PARENT_FIELD_NAME, internal(ROLE_NEST_PARENT));

  /** Users choose and change the uniqueKey field, so it isn't internal. */
  private static final Map<String, Object> UNIQUE_KEY_ENTRIES = Map.of(SOLR_ROLE, ROLE_UNIQUE_KEY);

  private static final List<String> KEYS =
      List.of(
          SOLR_ROLE,
          SOLR_INTERNAL,
          SOLR_COPIED_FROM,
          SOLR_ENUM_VALUES,
          SOLR_ENUM_VALUES_PARTIAL,
          SOLR_PREFIXES);

  /** Names the derived keys in error messages. */
  static final String KEYS_DESCRIPTION = String.join(", ", KEYS);

  /** The longest enum that is listed completely. */
  private static final int MAX_ENUM_VALUES = 20;

  /**
   * Stands for any value of a kind in the entries that {@link #acceptedForField} returns, see
   * {@link SchemaMetadataVocabulary}.
   */
  enum AnyValue {
    LIST(List.class, "a list"),
    MAP(Map.class, "a map");

    private final Class<?> valueClass;
    final String description;

    AnyValue(Class<?> valueClass, String description) {
      this.valueClass = valueClass;
      this.description = description;
    }

    boolean matches(Object value) {
      return valueClass.isInstance(value);
    }
  }

  private static final Map<String, Object> CHANGEABLE_ENTRIES =
      Map.of(
          SOLR_COPIED_FROM, AnyValue.LIST,
          SOLR_ENUM_VALUES, AnyValue.LIST,
          SOLR_ENUM_VALUES_PARTIAL, AnyValue.MAP);

  private DerivedMetadata() {}

  private static Map<String, Object> internal(String role) {
    return Collections.unmodifiableMap(
        Utils.<Object>makeMap(SOLR_ROLE, role, SOLR_INTERNAL, Boolean.TRUE));
  }

  /** Returns the derived entries of the schema itself. */
  static Map<String, Object> forSchema() {
    return SCHEMA_ENTRIES;
  }

  /**
   * Returns the derived entries that depend only on a field's name, empty if Solr doesn't use the
   * field itself.
   *
   * @param uniqueKeyFieldName name of the schema's {@code uniqueKey} field, may be null
   */
  static Map<String, Object> forField(String fieldName, String uniqueKeyFieldName) {
    if (fieldName == null) {
      return Map.of();
    }
    Map<String, Object> entries = FIXED_FIELD_ENTRIES.get(fieldName);
    if (entries != null) {
      return entries;
    }
    return fieldName.equals(uniqueKeyFieldName) ? UNIQUE_KEY_ENTRIES : Map.of();
  }

  /** Returns the derived entries of a field that has the given enum as its type. */
  static Map<String, Object> forEnum(EnumMapping enumMapping) {
    int total = enumMapping.enumIntToStringMap.size();
    List<String> values =
        IntStream.range(0, Math.min(total, MAX_ENUM_VALUES))
            .mapToObj(enumMapping.enumIntToStringMap::get)
            .toList();
    if (total <= MAX_ENUM_VALUES) {
      return Map.of(SOLR_ENUM_VALUES, values);
    }
    return Map.of(
        SOLR_ENUM_VALUES_PARTIAL,
        Collections.unmodifiableMap(Utils.<Object>makeMap(ENUM_FIRST, values, ENUM_TOTAL, total)));
  }

  /**
   * Returns the derived entries that Solr accepts, and drops, in the metadata of a field or dynamic
   * field: those of {@link #forField}, and the entries that can change independently of the field,
   * with an {@link AnyValue}.
   */
  static Map<String, Object> acceptedForField(String fieldName, String uniqueKeyFieldName) {
    Map<String, Object> result = new LinkedHashMap<>(CHANGEABLE_ENTRIES);
    result.putAll(forField(fieldName, uniqueKeyFieldName));
    return Collections.unmodifiableMap(result);
  }

  /**
   * Returns true if the key is one that Solr derives. As with all prefixes, the {@code solr:}
   * prefix is case-insensitive and the name is case-sensitive.
   */
  static boolean isDerivedKey(String key) {
    return SchemaMetadataVocabulary.isSolrKey(key)
        && KEYS.contains(SchemaMetadataVocabulary.qualifiedKey(key));
  }
}
