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
package org.apache.solr.client.solrj.jetty;

import static org.apache.solr.core.CoreContainer.ALLOW_PATHS_SYSPROP;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.impl.LBSolrClient;
import org.apache.solr.client.solrj.jetty.HttpListenerFactory.RequestResponseListener;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.request.SolrQuery;
import org.apache.solr.client.solrj.request.UpdateRequest;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.util.ExternalPaths;
import org.apache.solr.util.SocketProxy;
import org.apache.solr.util.SolrJettyTestRule;
import org.eclipse.jetty.client.Request;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Test;

/**
 * Drops the connection to the first endpoint of an {@link LBJettySolrClient} once a request was
 * written to it, while a second endpoint is still reachable.
 *
 * <p>Both endpoints are the same node: the first through a {@link SocketProxy}, the second
 * directly. The proxy is paused, so it holds the request without passing it on, and is closed as
 * soon as the client reports the request as written. The client then cannot tell whether the node
 * received the request.
 */
public class LBJettySolrClientDroppedConnectionTest extends SolrTestCase {

  private static final String COLLECTION = "collection1";

  @ClassRule public static final SolrJettyTestRule solrTestRule = new SolrJettyTestRule();

  private static SocketProxy proxy;
  private static LBSolrClient.Endpoint proxied;
  private static LBSolrClient.Endpoint direct;

  @BeforeClass
  public static void setupSolr() throws Exception {
    EnvUtils.setProperty(
        ALLOW_PATHS_SYSPROP, ExternalPaths.SERVER_HOME.toAbsolutePath().toString());
    solrTestRule.enableProxy();
    solrTestRule.startSolr(createTempDir());
    solrTestRule.newCollection(COLLECTION).withConfigSet(ExternalPaths.DEFAULT_CONFIGSET).create();

    proxy = solrTestRule.getJetty().getProxy();
    proxied = new LBSolrClient.Endpoint(proxy.getUrl().toString(), COLLECTION);
    direct = new LBSolrClient.Endpoint(solrTestRule.getBaseUrl(), COLLECTION);
  }

  @After
  public void reopenProxy() {
    proxy.reopen();
  }

  @Test
  public void testQueryIsRetriedOnNextEndpoint() throws Exception {
    assertRetriedOnNextEndpoint(new QueryRequest(new SolrQuery("*:*")));
  }

  @Test
  @AwaitsFix(bugUrl = "https://issues.apache.org/jira/browse/SOLR-18341")
  public void testAddIsRetriedOnNextEndpoint() throws Exception {
    SolrInputDocument doc = new SolrInputDocument();
    doc.addField("id", "1");
    assertRetriedOnNextEndpoint(new UpdateRequest().add(doc));
  }

  private void assertRetriedOnNextEndpoint(SolrRequest<?> request) throws Exception {
    AtomicBoolean closeProxyOnceWritten = new AtomicBoolean();
    HttpListenerFactory closeProxy =
        () ->
            new RequestResponseListener() {
              @Override
              public void onQueued(Request jettyRequest) {
                jettyRequest.onRequestCommit(
                    written -> {
                      if (closeProxyOnceWritten.compareAndSet(true, false)) {
                        List<SocketProxy.Bridge> paused = List.copyOf(proxy.connections);
                        proxy.close();
                        // SOLR-18772: close() leaves pumps parked by pause() waiting
                        paused.forEach(SocketProxy.Bridge::goOn);
                      }
                    });
              }
            };

    try (HttpJettySolrClient httpClient =
            new HttpJettySolrClient.Builder(proxied.getBaseUrl())
                .addListenerFactory(closeProxy)
                .build();
        LBJettySolrClient lbClient =
            new LBJettySolrClient.Builder(httpClient, proxied, direct).build()) {
      // Leaves a connection through the proxy in the pool
      httpClient.query(COLLECTION, new SolrQuery("*:*"));

      proxy.pause();
      closeProxyOnceWritten.set(true);
      LBSolrClient.Rsp rsp =
          lbClient.request(new LBSolrClient.Req(request, List.of(proxied, direct)));

      assertEquals(direct.toString(), rsp.getServer());
    }
  }
}
