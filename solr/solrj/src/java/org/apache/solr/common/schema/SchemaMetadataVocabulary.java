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

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * The vocabulary of top-level schema metadata keys. A key is either a <a
 * href="https://www.dublincore.org/specifications/dublin-core/dcmi-terms/">DCMI Term</a>, written
 * as {@code dc:title} or just {@code title}, or carries another prefix that marks it as an
 * extension, such as {@code ext:unit}. The predefined {@code dc:} prefix accepts only DCMI Terms.
 * Prefixes are case-insensitive; names, including DCMI Terms, are case-sensitive.
 *
 * <p>{@code solr:} keys are derived by Solr and never stored. A field that Solr uses itself has
 * {@link #SOLR_ROLE}, which says what Solr uses it for, and {@link #SOLR_SYSTEM} set to {@code
 * true}. Schema API reads return them with {@code includeMetadata=true&showDefaults=true}. Solr
 * drops a {@code solr:} key that it receives when the key is unknown or has the derived value, and
 * rejects a known key with any other value.
 */
public final class SchemaMetadataVocabulary {

  /** Prefix of the DCMI Terms. */
  public static final String DC_PREFIX = "dc";

  /** Prefix of the keys that Solr derives. */
  public static final String SOLR_PREFIX = "solr";

  /**
   * Derived key naming the role of a field that Solr itself uses; one of the {@code ROLE_*} values.
   */
  public static final String SOLR_ROLE = SOLR_PREFIX + ":role";

  /** Derived key, {@code true} on every field that has a {@link #SOLR_ROLE}. */
  public static final String SOLR_SYSTEM = SOLR_PREFIX + ":system";

  private static final Set<String> DERIVED_KEYS = Set.of(SOLR_ROLE, SOLR_SYSTEM);

  /** {@link #SOLR_ROLE} of the {@code _version_} field. */
  public static final String ROLE_VERSION = "version";

  /** {@link #SOLR_ROLE} of the {@code _root_} field. */
  public static final String ROLE_ROOT = "root";

  /** {@link #SOLR_ROLE} of the {@code _nest_path_} field. */
  public static final String ROLE_NEST_PATH = "nestPath";

  /** {@link #SOLR_ROLE} of the {@code _nest_parent_} field. */
  public static final String ROLE_NEST_PARENT = "nestParent";

  /** {@link #SOLR_ROLE} of the {@code _is_root_} field. */
  public static final String ROLE_IS_ROOT = "isRoot";

  /** {@link #SOLR_ROLE} of the schema's {@code uniqueKey} field. */
  public static final String ROLE_UNIQUE_KEY = "uniqueKey";

  private static final Map<String, String> FIXED_FIELD_ROLES =
      Map.of(
          "_version_", ROLE_VERSION,
          "_root_", ROLE_ROOT,
          "_nest_path_", ROLE_NEST_PATH,
          "_nest_parent_", ROLE_NEST_PARENT,
          "_is_root_", ROLE_IS_ROOT);

  /** The DCMI Terms, from the {@code http://purl.org/dc/terms/} namespace. */
  public static final Set<String> DCMI_TERMS =
      Set.of(
          "abstract",
          "accessRights",
          "accrualMethod",
          "accrualPeriodicity",
          "accrualPolicy",
          "alternative",
          "audience",
          "available",
          "bibliographicCitation",
          "conformsTo",
          "contributor",
          "coverage",
          "created",
          "creator",
          "date",
          "dateAccepted",
          "dateCopyrighted",
          "dateSubmitted",
          "description",
          "educationLevel",
          "extent",
          "format",
          "hasFormat",
          "hasPart",
          "hasVersion",
          "identifier",
          "instructionalMethod",
          "isFormatOf",
          "isPartOf",
          "isReferencedBy",
          "isReplacedBy",
          "isRequiredBy",
          "issued",
          "isVersionOf",
          "language",
          "license",
          "mediator",
          "medium",
          "modified",
          "provenance",
          "publisher",
          "references",
          "relation",
          "replaces",
          "requires",
          "rights",
          "rightsHolder",
          "source",
          "spatial",
          "subject",
          "tableOfContents",
          "temporal",
          "title",
          "type",
          "valid");

  private SchemaMetadataVocabulary() {}

  /** Returns true if the name is a DCMI Term. Names are case-sensitive. */
  public static boolean isDcmiTerm(String name) {
    return DCMI_TERMS.contains(name);
  }

  /** Returns true if the key has the {@code solr:} prefix, in any case. */
  public static boolean isSolrKey(String key) {
    return SOLR_PREFIX.equalsIgnoreCase(prefix(key));
  }

  /**
   * Returns the {@link #SOLR_ROLE} that Solr derives for a field, or null if it has none.
   *
   * @param fieldName name of the field
   * @param uniqueKeyFieldName name of the schema's {@code uniqueKey} field, may be null
   */
  public static String derivedRole(String fieldName, String uniqueKeyFieldName) {
    String role = FIXED_FIELD_ROLES.get(fieldName);
    if (role == null && fieldName != null && fieldName.equals(uniqueKeyFieldName)) {
      role = ROLE_UNIQUE_KEY;
    }
    return role;
  }

  /** Returns true if the key, in any spelling of its prefix, is one that Solr derives. */
  public static boolean isDerivedKey(String key) {
    return DERIVED_KEYS.contains(qualifiedKey(key));
  }

  /**
   * Returns the keys Solr derives for a field with the given role, in output order: {@link
   * #SOLR_ROLE} and {@link #SOLR_SYSTEM}. Returns an empty map if the role is null.
   */
  public static Map<String, Object> derivedEntries(String role) {
    if (role == null) {
      return Map.of();
    }
    Map<String, Object> entries = new LinkedHashMap<>();
    entries.put(SOLR_ROLE, role);
    entries.put(SOLR_SYSTEM, Boolean.TRUE);
    return Collections.unmodifiableMap(entries);
  }

  /** Returns the prefix of a key, or null if the key has none. */
  public static String prefix(String key) {
    int colon = key.indexOf(':');
    return colon < 0 ? null : key.substring(0, colon);
  }

  /**
   * Returns the qualified form of a key: {@code dc:<term>} for an unqualified DCMI Term, the key
   * with its prefix in lower case if it has one, and the key unchanged otherwise. Use it to compare
   * keys, or to look up a term under any spelling; Solr keeps keys as they were written.
   */
  public static String qualifiedKey(String key) {
    String prefix = prefix(key);
    if (prefix == null) {
      return isDcmiTerm(key) ? DC_PREFIX + ":" + key : key;
    }
    return prefix.toLowerCase(Locale.ROOT) + key.substring(prefix.length());
  }
}
