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
package org.apache.solr;

import org.junit.Test;

/** Distributed search and grouping with a uniqueKey that is only in docValues. */
public class TestDistributedGroupingUniqueKeyDocValues extends BaseDistributedSearchTestCase {

  public TestDistributedGroupingUniqueKeyDocValues() {
    schemaString = "schema-uniquekey-docvalues.xml";
  }

  private void index() throws Exception {
    del("*:*");
    for (int i = 0; i < 10; i++) {
      indexr(id, i, "group_s", "g" + (i % 3));
    }
    commit();

    handle.clear();
    handle.put("timestamp", SKIPVAL);
    handle.put("_version_", SKIP);
    handle.put("maxScore", SKIP);
  }

  @Test
  @ShardsFixed(num = 2)
  public void testSearch() throws Exception {
    index();
    for (String fl : new String[] {"id", "*"}) {
      query("q", "*:*", "fl", fl, "sort", "id asc");
    }
  }

  @Test
  @ShardsFixed(num = 2)
  public void testGroupField() throws Exception {
    index();
    for (String fl : new String[] {"id", "*"}) {
      query(
          "q",
          "*:*",
          "fl",
          fl,
          "group",
          "true",
          "group.field",
          "group_s",
          "sort",
          "group_s asc",
          "group.sort",
          "id asc",
          "group.limit",
          "2");
    }
  }

  @Test
  @ShardsFixed(num = 2)
  public void testGroupQuery() throws Exception {
    index();
    for (String fl : new String[] {"id", "*"}) {
      query(
          "q",
          "*:*",
          "fl",
          fl,
          "group",
          "true",
          "group.query",
          "group_s:g1",
          "sort",
          "id asc",
          "group.limit",
          "2");
    }
  }
}
