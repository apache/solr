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

import java.util.Locale;
import java.util.Set;

/**
 * The vocabulary of top-level schema metadata keys. A key is either a <a
 * href="https://www.dublincore.org/specifications/dublin-core/dcmi-terms/">DCMI Term</a>, written
 * as {@code dc:title} or just {@code title}, or carries another prefix that marks it as an
 * extension, such as {@code ext:unit}. The {@code dc:} prefix accepts only DCMI Terms, and the
 * {@code solr:} prefix is reserved for keys Solr may define later. Prefixes are case-insensitive;
 * names, including DCMI Terms, are case-sensitive.
 */
public final class SchemaMetadataVocabulary {

  /** Prefix of the DCMI Terms. */
  public static final String DC_PREFIX = "dc";

  /** Prefix reserved for keys defined by Solr. */
  public static final String RESERVED_PREFIX = "solr";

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
