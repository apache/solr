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
 * {@link #SOLR_ROLE}, which says what Solr uses it for. Except for the {@code uniqueKey} field,
 * which users choose, it also has {@link #SOLR_INTERNAL} set to {@code true}. A field or dynamic
 * field that copyField rules fill has {@link #SOLR_COPIED_FROM}, and one with an enum type has
 * {@link #SOLR_ENUM_VALUES} or {@link #SOLR_ENUM_VALUES_PARTIAL}. The schema itself has {@link
 * #SOLR_PREFIXES}, which maps prefixes to the namespaces they stand for. Schema API reads return
 * them with {@code includeMetadata=true&showSolrMetadata=true}. Solr drops a derived key that it
 * receives with the derived value, so metadata read with them can be sent back to the same element,
 * and rejects any other {@code solr:} key. It drops {@link #SOLR_COPIED_FROM} and {@link
 * #SOLR_ENUM_VALUES} with any list, and {@link #SOLR_ENUM_VALUES_PARTIAL} with any map, because the
 * copyField rules or the enum may have changed since the metadata was read.
 */
public final class SchemaMetadataVocabulary {

  /** Prefix of the DCMI Terms. */
  public static final String DC_PREFIX = "dc";

  /** Namespace of the DCMI Terms, which {@link #DC_PREFIX} stands for. */
  public static final String DC_NAMESPACE = "http://purl.org/dc/terms/";

  /** Prefix of the keys that Solr derives. */
  public static final String SOLR_PREFIX = "solr";

  /** Namespace of the keys that Solr derives, which {@link #SOLR_PREFIX} stands for. */
  public static final String SOLR_NAMESPACE = "http://solr.apache.org/";

  /**
   * Derived key naming the role of a field that Solr itself uses; one of the {@code ROLE_*} values.
   */
  public static final String SOLR_ROLE = SOLR_PREFIX + ":role";

  /**
   * Derived key, {@code true} on every field that has a {@link #SOLR_ROLE} other than {@link
   * #ROLE_UNIQUE_KEY}.
   */
  public static final String SOLR_INTERNAL = SOLR_PREFIX + ":internal";

  /**
   * Derived key listing the sources that copyField rules copy into a field or dynamic field, sorted
   * by name. A source is a field name or a pattern such as {@code *_t}.
   */
  public static final String SOLR_COPIED_FROM = SOLR_PREFIX + ":copiedFrom";

  /**
   * Derived key listing all values of the enum that a field or dynamic field has as its type, in
   * their sort order. An enum with too many values to list has {@link #SOLR_ENUM_VALUES_PARTIAL}
   * instead.
   */
  public static final String SOLR_ENUM_VALUES = SOLR_PREFIX + ":enumValues";

  /**
   * Derived key of a field or dynamic field whose enum has too many values to list: a map with the
   * {@link #ENUM_FIRST} values in their sort order and the {@link #ENUM_TOTAL} number of values.
   */
  public static final String SOLR_ENUM_VALUES_PARTIAL = SOLR_PREFIX + ":enumValuesPartial";

  /** Key in {@link #SOLR_ENUM_VALUES_PARTIAL} of the list of the first values. */
  public static final String ENUM_FIRST = "first";

  /** Key in {@link #SOLR_ENUM_VALUES_PARTIAL} of the number of values that the enum has. */
  public static final String ENUM_TOTAL = "total";

  /**
   * Derived key of the schema's metadata: a map from each predefined prefix to the namespace it
   * stands for: {@link #DC_PREFIX} to {@link #DC_NAMESPACE} and {@link #SOLR_PREFIX} to {@link
   * #SOLR_NAMESPACE}.
   */
  public static final String SOLR_PREFIXES = SOLR_PREFIX + ":prefix";

  /** {@link #SOLR_ROLE} of the {@code _version_} field. */
  public static final String ROLE_VERSION = "version";

  /** {@link #SOLR_ROLE} of the {@code _root_} field. */
  public static final String ROLE_ROOT = "root";

  /** {@link #SOLR_ROLE} of the {@code _nest_path_} field. */
  public static final String ROLE_NEST_PATH = "nestPath";

  /** {@link #SOLR_ROLE} of the {@code _nest_parent_} field. */
  public static final String ROLE_NEST_PARENT = "nestParent";

  /** {@link #SOLR_ROLE} of the schema's {@code uniqueKey} field. */
  public static final String ROLE_UNIQUE_KEY = "uniqueKey";

  /** The DCMI Terms, from the {@link #DC_NAMESPACE} namespace. */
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
    int length = SOLR_PREFIX.length();
    return key.length() > length
        && key.charAt(length) == ':'
        && key.regionMatches(true, 0, SOLR_PREFIX, 0, length);
  }

  /** Returns the entries without {@code solr:} keys: the same map if it has none, else a copy. */
  public static <V> Map<String, V> withoutSolrKeys(Map<String, V> entries) {
    if (entries.keySet().stream().noneMatch(SchemaMetadataVocabulary::isSolrKey)) {
      return entries;
    }
    Map<String, V> result = new LinkedHashMap<>(entries);
    result.keySet().removeIf(SchemaMetadataVocabulary::isSolrKey);
    return Collections.unmodifiableMap(result);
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
