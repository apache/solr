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
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_INTERNAL;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_NAMESPACE;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIX;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_PREFIXES;
import static org.apache.solr.common.schema.SchemaMetadataVocabulary.SOLR_ROLE;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.schema.SchemaMetadataVocabulary;

/**
 * The {@code solr:} metadata keys Solr derives for the schema and for the fields it uses itself.
 * They are never stored; see {@link SchemaMetadataVocabulary}.
 */
final class DerivedMetadata {

  private static final Map<String, Object> SCHEMA_ENTRIES =
      Map.of(SOLR_PREFIXES, prefixes(DC_PREFIX, DC_NAMESPACE, SOLR_PREFIX, SOLR_NAMESPACE));

  private static final Map<String, String> FIXED_FIELD_ROLES =
      Map.of(
          CommonParams.VERSION_FIELD, ROLE_VERSION,
          IndexSchema.ROOT_FIELD_NAME, ROLE_ROOT,
          IndexSchema.NEST_PATH_FIELD_NAME, ROLE_NEST_PATH,
          IndexSchema.NEST_PARENT_FIELD_NAME, ROLE_NEST_PARENT);

  /** The derived entries of each role, in output order. */
  private static final Map<String, Map<String, Object>> ENTRIES_BY_ROLE =
      Stream.concat(FIXED_FIELD_ROLES.values().stream(), Stream.of(ROLE_UNIQUE_KEY))
          .collect(Collectors.toUnmodifiableMap(role -> role, DerivedMetadata::entries));

  private static final Set<String> KEYS = Set.of(SOLR_ROLE, SOLR_INTERNAL, SOLR_PREFIXES);

  /** Names the derived keys in error messages. */
  static final String KEYS_DESCRIPTION = SOLR_ROLE + ", " + SOLR_INTERNAL + " and " + SOLR_PREFIXES;

  private DerivedMetadata() {}

  /** Returns the given prefix and namespace pairs as a map, in output order. */
  private static Map<String, String> prefixes(String... prefixesAndNamespaces) {
    Map<String, String> result = new LinkedHashMap<>();
    for (int i = 0; i < prefixesAndNamespaces.length; i += 2) {
      result.put(prefixesAndNamespaces[i], prefixesAndNamespaces[i + 1]);
    }
    return Collections.unmodifiableMap(result);
  }

  private static Map<String, Object> entries(String role) {
    Map<String, Object> entries = new LinkedHashMap<>();
    entries.put(SOLR_ROLE, role);
    // users choose and change the uniqueKey field, so it isn't internal
    if (!ROLE_UNIQUE_KEY.equals(role)) {
      entries.put(SOLR_INTERNAL, Boolean.TRUE);
    }
    return Collections.unmodifiableMap(entries);
  }

  /** Returns the derived entries of the schema itself. */
  static Map<String, Object> forSchema() {
    return SCHEMA_ENTRIES;
  }

  /**
   * Returns the derived entries of a field, empty if Solr doesn't use it itself.
   *
   * @param uniqueKeyFieldName name of the schema's {@code uniqueKey} field, may be null
   */
  static Map<String, Object> forField(String fieldName, String uniqueKeyFieldName) {
    if (fieldName == null) {
      return Map.of();
    }
    String role = FIXED_FIELD_ROLES.get(fieldName);
    if (role == null && fieldName.equals(uniqueKeyFieldName)) {
      role = ROLE_UNIQUE_KEY;
    }
    return role == null ? Map.of() : ENTRIES_BY_ROLE.get(role);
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
