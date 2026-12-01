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
package org.apache.solr.response.transform;

import org.apache.solr.common.SolrDocument;

/**
 * A {@link DocTransformer} that reads fields from the input {@link SolrDocument} which cannot be
 * determined in advance, and so cannot be declared with {@link
 * DocTransformer#getExtraRequestFields()}. Document loading must not restrict the stored fields
 * such a transformer sees; this is honored when the fields to load are selected, in real-time get
 * and in search.
 */
public interface FullDocumentTransformer {

  /** Whether this transformer needs the full document, as described on this interface. */
  boolean requiresFullDocument();

  /** Whether the given transformer, if any, needs the full document. */
  static boolean requiresFullDocument(DocTransformer transformer) {
    return transformer instanceof FullDocumentTransformer fullDocument
        && fullDocument.requiresFullDocument();
  }
}
