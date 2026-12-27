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

package org.apache.solr.handler.admin.api;

import java.util.Map;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.junit.BeforeClass;

/** Shared SolrCloud fixture for the core recovery API tests. */
public abstract class CoreRecoveryApiTestBase extends SolrCloudTestCase {
  @BeforeClass
  public static void setupCluster() throws Exception {
    configureCluster(2).addConfig("conf", configset("cloud-minimal")).configure();
  }

  protected static void assertRemovedCommand(
      SolrClient client, String coreName, String command, Map<String, String> arguments) {
    final var request =
        new V2Request.Builder("/cores/" + coreName)
            .withMethod(SolrRequest.METHOD.POST)
            .withPayload(Map.of(command, arguments))
            .build();
    final var error = expectThrows(RemoteSolrException.class, () -> request.process(client));
    // No command API remains at POST /cores/{coreName}.
    assertEquals(command, 405, error.code());
  }
}
