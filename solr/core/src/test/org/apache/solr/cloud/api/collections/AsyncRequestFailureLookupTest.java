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
package org.apache.solr.cloud.api.collections;

import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.junit.Test;

public class AsyncRequestFailureLookupTest extends SolrTestCase {

  @Test
  public void testGetRequestFailureFindsFlatKey() {
    String node = "node1";
    String coreNodeName = "core_node1";
    String key = CollectionHandlingUtils.requestKey(node, coreNodeName);
    assertEquals(node + "/" + coreNodeName, key);

    NamedList<Object> results = new NamedList<>();
    SimpleOrderedMap<Object> failure = new SimpleOrderedMap<>();
    Object err = "boom";
    failure.add(key, err);
    results.add("failure", failure);

    // _get splits on '/', so failure/node1/core_node1 never hits the flat key
    assertNull(results._get("failure/" + key));
    assertSame(err, CollectionHandlingUtils.getRequestFailure(results, node, coreNodeName));
  }

  @Test
  public void testGetRequestFailureMissing() {
    NamedList<Object> results = new NamedList<>();
    assertNull(CollectionHandlingUtils.getRequestFailure(results, "node1", "core_node1"));

    SimpleOrderedMap<Object> failure = new SimpleOrderedMap<>();
    failure.add(CollectionHandlingUtils.requestKey("other", "core_node9"), "x");
    results.add("failure", failure);
    assertNull(CollectionHandlingUtils.getRequestFailure(results, "node1", "core_node1"));
  }
}
