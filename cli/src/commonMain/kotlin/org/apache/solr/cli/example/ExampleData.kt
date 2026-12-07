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

package org.apache.solr.cli.example

/** Schema and request parameters the films example adds to the `_default` configset. */
internal object FilmsSchema {

    const val FIELD_TYPE = """{
  "add-field-type": {
    "name": "knn_vector_10",
    "class": "solr.DenseVectorField",
    "vectorDimension": 10,
    "similarityFunction": "cosine",
    "knnAlgorithm": "hnsw"
  }
}"""

    const val FIELDS = """{
  "add-field": {"name": "name", "type": "text_general", "multiValued": false, "stored": true},
  "add-field": {"name": "genre", "type": "text_general", "multiValued": true, "stored": true},
  "add-field": {"name": "directed_by", "type": "text_general", "multiValued": true, "stored": true},
  "add-field": {"name": "initial_release_date", "type": "pdate", "stored": true},
  "add-field": {"name": "film_vector", "type": "knn_vector_10", "indexed": true, "stored": true},
  "add-copy-field": {"source": "genre", "dest": "_text_"},
  "add-copy-field": {"source": "name", "dest": "_text_"},
  "add-copy-field": {"source": "directed_by", "dest": "_text_"}
}"""

    const val PARAMS = """{
  "set": {"algo_a": {"defType": "dismax", "qf": "name"}},
  "set": {"algo_b": {"defType": "dismax", "qf": "name", "mm": "100%"}}
}"""
}
