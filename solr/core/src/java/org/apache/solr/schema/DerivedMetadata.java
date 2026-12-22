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
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_NEST_PARENT;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_NEST_PATH;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_ROOT;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_UNIQUE_KEY;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.ROLE_VERSION;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_COPIED_FROM;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_INTERNAL;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_NAMESPACE;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIX;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIXES;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_ROLE;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;
import org.apache.solr.common.util.Utils;

/**
 * The {@code solr:} metadata keys Solr derives for the schema, for the fields it uses itself and
 * for the fields that copyField rules fill. They are never stored; see {@link
 * SchemaMetadataVocabulary}.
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
      List.of(SOLR_ROLE, SOLR_INTERNAL, SOLR_COPIED_FROM, SOLR_PREFIXES);

  /** Names the derived keys in error messages. */
  static final String KEYS_DESCRIPTION = String.join(", ", KEYS);

  /**
   * Stands for any list in the entries that {@link #acceptedForField} returns. A field's copy
   * sources can change without the field changing, so the list a client read may be out of date.
   */
  static final Object ANY_LIST = new Object();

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

  /**
   * Returns the derived entries of a field or dynamic field with the given copy sources.
   *
   * @param entries the entries that depend on the field's name, see {@link #forField}
   * @param copySources names or patterns of the fields copied into it, may be empty
   */
  static Map<String, Object> withCopySources(
      Map<String, Object> entries, Collection<String> copySources) {
    return copySources.isEmpty() ? entries : with(entries, List.copyOf(copySources));
  }

  /**
   * Returns the derived entries that Solr accepts, and drops, in the metadata of a field or dynamic
   * field: those of {@link #forField}, and {@link SchemaMetadataVocabulary#SOLR_COPIED_FROM} with
   * the value {@link #ANY_LIST}.
   */
  static Map<String, Object> acceptedForField(String fieldName, String uniqueKeyFieldName) {
    return with(forField(fieldName, uniqueKeyFieldName), ANY_LIST);
  }

  private static Map<String, Object> with(Map<String, Object> entries, Object copiedFrom) {
    Map<String, Object> result = new LinkedHashMap<>(entries);
    result.put(SOLR_COPIED_FROM, copiedFrom);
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
