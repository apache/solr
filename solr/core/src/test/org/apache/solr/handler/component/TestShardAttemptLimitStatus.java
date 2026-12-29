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
package org.apache.solr.handler.component;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import jakarta.servlet.Filter;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.solr.BaseDistributedSearchTestCase;
import org.apache.solr.client.solrj.request.QueryRequest;
import org.apache.solr.client.solrj.response.InputStreamResponseParser;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.Utils;
import org.junit.Test;

/** Verifies the coordinator's HTTP status after shard replica failures. */
public class TestShardAttemptLimitStatus extends BaseDistributedSearchTestCase {
  private final String scenario;

  @ParametersFactory
  public static Iterable<Object[]> parameters() {
    return List.of(
        new Object[] {"capped"},
        new Object[] {"full"},
        new Object[] {"single"},
        new Object[] {"zero"});
  }

  public TestShardAttemptLimitStatus(String scenario) {
    this.scenario = scenario;
  }

  @Override
  protected void seedSolrHome(Path home) throws IOException {
    super.seedSolrHome(home);
    if (scenario.equals("capped") || scenario.equals("zero")) {
      Path config = home.resolve("solr.xml");
      String original = Files.readString(config);
      String tag = "</shardHandlerFactory>";
      assertTrue(original.contains(tag));
      Files.writeString(
          config,
          original.replace(
              tag,
              "<float name=\"loadBalancerRequestsMaximumFraction\">"
                  + (scenario.equals("zero") ? "0.0" : "0.5")
                  + "</float>"
                  + tag));
    }
  }

  @Override
  public SequencedMap<Class<? extends Filter>, String> getExtraRequestFilters() {
    return new LinkedHashMap<>(Map.of(ReplicaFilter.class, "/*"));
  }

  public static class ReplicaFilter implements Filter {
    private String name;
    private volatile List<String> calls;

    void observe(String name, List<String> calls) {
      this.name = name;
      this.calls = calls;
    }

    @Override
    public void doFilter(ServletRequest request, ServletResponse response, FilterChain chain)
        throws IOException, ServletException {
      var events = calls;
      if (events != null && ((HttpServletRequest) request).getRequestURI().endsWith("/select")) {
        events.add(name);
        if ("A".equals(name)) {
          request.getInputStream().transferTo(OutputStream.nullOutputStream());
          var http = (HttpServletResponse) response;
          http.setStatus(503);
          http.setContentType(JavaBinResponseParser.JAVABIN_CONTENT_TYPE);
          var error = new NamedList<Object>();
          error.add("msg", "Controlled replica unavailable");
          error.add("code", 503);
          var body = new NamedList<Object>();
          body.add("error", error);
          try (var codec = new JavaBinCodec()) {
            codec.marshal(body, http.getOutputStream());
          }
          return;
        }
      }
      chain.doFilter(request, response);
    }
  }

  @Test
  @ShardsFixed(num = 2)
  public void testCoordinatorStatus() throws Exception {
    // Every parameter gets a new coordinator and both replica servers.
    var events = new CopyOnWriteArrayList<String>();
    jettys.get(0).getFilter(ReplicaFilter.class).observe("A", events);
    jettys.get(1).getFilter(ReplicaFilter.class).observe("B", events);
    var urls =
        scenario.equals("single") ? List.of(shardsArr[0]) : List.of(shardsArr[0], shardsArr[1]);
    var factory =
        (HttpShardHandlerFactory) controlJetty.getCoreContainer().getShardHandlerFactory();
    float fraction = scenario.equals("zero") ? 0.0f : scenario.equals("capped") ? 0.5f : 1.0f;
    assertEquals(fraction, factory.permittedLoadBalancerRequestsMaximumFraction, 0.0f);
    assertEquals(0, factory.permittedLoadBalancerRequestsMinimumAbsolute);
    var params = new ModifiableSolrParams();
    params.set("q", "*:*");
    params.set("rows", 0);
    params.set("distrib", true);
    params.set("distrib.singlePass", true);
    params.set("shards.tolerant", false);
    params.set("shards", String.join("|", urls));
    var query = new QueryRequest(params);
    int cap = factory.newLBHttpSolrClientReq(query, urls).getNumServersToTry();
    assertEquals(scenario.equals("zero") ? 0 : scenario.equals("full") ? 2 : 1, cap);

    // Only the external caller uses a stream parser. The shard requests use real Jetty and javabin.
    query.setResponseParser(new InputStreamResponseParser("json"));
    var wire = controlClient.request(query, DEFAULT_TEST_CORENAME);
    int status = (Integer) wire.get(InputStreamResponseParser.HTTP_STATUS_KEY);
    String json = InputStreamResponseParser.consumeResponseToString(wire);
    var body = (Map<?, ?>) Utils.fromJSONString(json);
    var error = (Map<?, ?>) body.get("error");
    int code = error == null ? 0 : ((Number) error.get("code")).intValue();
    boolean typed = json.contains("AttemptLimitExceededException");
    boolean remote = json.contains("RemoteSolrException");
    String row =
        "SHARD_STATUS case="
            + scenario
            + " urls="
            + urls.size()
            + " fraction="
            + fraction
            + " cap="
            + cap
            + " calls="
            + String.join(",", events)
            + " http="
            + status
            + " error="
            + code
            + " typed="
            + typed
            + " remote="
            + remote;
    System.out.println(row);
    assertEquals(
        row,
        scenario.equals("zero")
            ? List.of()
            : scenario.equals("full") ? List.of("A", "B") : List.of("A"),
        events);
    if (scenario.equals("full")) {
      assertEquals(row, 200, status);
      assertNull(row, error);
      assertNotNull(row, body.get("response"));
      assertFalse(row, typed);
    } else if (scenario.equals("zero")) {
      assertEquals(row, 500, status);
      assertEquals(row, 500, code);
      assertTrue(row, typed);
      assertTrue(row, json.contains("attempts=0 maxAttempts=0"));
      assertFalse(row, remote);
    } else {
      assertEquals(row, status, code);
      assertTrue(row, remote);
      assertEquals(row, 503, status);
      assertFalse(row, typed);
    }
  }
}
