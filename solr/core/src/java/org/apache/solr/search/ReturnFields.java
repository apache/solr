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
package org.apache.solr.search;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.solr.response.transform.DocTransformer;

/**
 * A class representing the return fields
 *
 * @since solr 4.0
 */
public abstract class ReturnFields {
  /**
   * Set of field names with their exact names from the lucene index. Class such as ResponseWriters
   * pass this to {@link SolrDocumentFetcher#doc(int, Set)}.
   *
   * <p>NOTE: In some situations, this method may return <code>null</code> even if {@link
   * #returnsAllFields()} is <code>false</code>. For example: When glob expressions are used ({@link
   * #hasPatternMatching}), it is safer to request all field names then to attempt to resolve the
   * globs against all possible dynamic field names in the index.
   *
   * @return Set of field names or <code>null</code> (all fields).
   */
  public abstract Set<String> getLuceneFieldNames();

  /**
   * Set of field names with their exact names from the lucene index.
   *
   * @param ignoreWantsAll If true, it returns any additional specified field names, in spite of
   *     also wanting all fields or globs. Example: when fl=*,field1, returns ["field1"]. If false,
   *     the method returns null when all fields are wanted or globs are used. Example: when
   *     fl=*,field1, returns null. Note that this method returns null regardless of ignoreWantsAll
   *     if all fields are requested and no explicit field names are specified.
   */
  public abstract Set<String> getLuceneFieldNames(boolean ignoreWantsAll);

  /**
   * The requested field names (includes pseudo fields)
   *
   * @return Set of field names or <code>null</code> (all fields).
   */
  public abstract Set<String> getRequestedFieldNames();

  /**
   * The explicitly requested field names (includes pseudo fields)
   *
   * @return Set of explicitly requested field names or <code>null</code> (no explict)
   */
  public abstract Set<String> getExplicitlyRequestedFieldNames();

  /**
   * Get the fields which have been renamed
   *
   * @return a mapping of renamed fields
   */
  public abstract Map<String, String> getFieldRenames();

  /**
   * A mapping of return fields that depend on score and the names they are associated with.
   *
   * @return a mapping from return field name to the string representation of its definition
   */
  public abstract Map<String, String> getScoreDependentReturnFields();

  /**
   * The requested field names (includes pseudo fields) that do not depend on a score
   *
   * @return Set of field names or <code>null</code> (all fields).
   */
  public Set<String> getNonScoreDependentReturnFieldNames() {
    Set<String> allFieldNames = getRequestedFieldNames();
    Map<String, String> scoreDependentFields = getScoreDependentReturnFields();
    if (allFieldNames == null || scoreDependentFields == null) {
      return allFieldNames;
    } else {
      Set<String> scoreDependentFieldNames = scoreDependentFields.keySet();
      return allFieldNames.stream()
          .filter(fieldName -> !scoreDependentFieldNames.contains(fieldName))
          .collect(Collectors.toSet());
    }
  }

  /**
   * Returns <code>true</code> if the value of the specified index field is needed, either to return
   * or for use by transformers. This is <code>false</code> for a field that only shares its name
   * with a pseudo field (e.g. an alias or a transformer), unless <code>*</code> was requested.
   */
  public abstract boolean loadsField(String field);

  /**
   * Returns <code>true</code> if the specified index field was named explicitly (including as the
   * source of an alias, or a field a transformer needs), rather than only matched by a glob or
   * <code>*</code>.
   */
  public abstract boolean loadsFieldExplicitly(String field);

  /**
   * Returns <code>true</code> if the specified name should be returned <em>to the external
   * client</em>: a field's own name, an alias, or the name of a transformer's output.
   *
   * <p>The value returned under a name is not necessarily the index field of that name. It is a
   * label that may be sourced from the same field, another field, or a transformer computing it
   * from anything. This returns <code>false</code> for a field that is only needed as an "extra"
   * field for use by transformers, see {@link #loadsField}.
   */
  public abstract boolean returnsField(String name);

  /**
   * @deprecated use {@link #returnsField}
   */
  @Deprecated
  public boolean wantsField(String name) {
    return returnsField(name);
  }

  /** Returns <code>true</code> if all fields should be returned <em>to the external client</em>. */
  public abstract boolean returnsAllFields();

  /**
   * @deprecated use {@link #returnsAllFields}
   */
  @Deprecated
  public boolean wantsAllFields() {
    return returnsAllFields();
  }

  /** Returns <code>true</code> if the score should be returned. */
  public abstract boolean returnsScore();

  /**
   * @deprecated use {@link #returnsScore}
   */
  @Deprecated
  public boolean wantsScore() {
    return returnsScore();
  }

  /** Returns <code>true</code> if the fieldnames should be picked with a pattern */
  public abstract boolean hasPatternMatching();

  /** Returns the DocTransformer used to modify documents, or <code>null</code> */
  public abstract DocTransformer getTransformer();

  /**
   * Returns <code>true</code> if every stored field should be loaded rather than only the requested
   * ones, whether because the request asks for all fields or because a transformer has declared
   * that it needs the full document (see {@link DocTransformer#ALL_FIELDS}).
   */
  public abstract boolean loadsAllFields();
}
