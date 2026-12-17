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

import java.util.List;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ZkDynamicConfig;
import org.junit.Test;
import org.noggit.JSONUtil;

/** White-box tests of how {@link ZookeeperStatus} judges ensemble health from 4lw responses. */
public class ZookeeperStatusTest extends SolrTestCase {

  @Test
  public void testEnsembleStatusMock() {
    ZookeeperStatus zkStatusApi =
        withRawResponses(
            Map.of(
                "zoo1:2181 ruok", List.of("imok"),
                "zoo1:2181 mntr",
                    List.of(
                        "zk_version\t3.5.5-390fe37ea45dee01bf87dc1c042b5e3dcce88653, built on 05/03/2019 12:07 GMT",
                        "zk_avg_latency\t1"),
                "zoo1:2181 conf",
                    List.of(
                        "clientPort=2181",
                        "secureClientPort=-1",
                        "thisIsUnexpected",
                        "membership: "),
                "zoo2:2181 ruok", List.of(""),
                "zoo3:2181 ruok", List.of("imok"),
                // Actual response from ZK if not whitelisted
                "zoo3:2181 mntr",
                    List.of("mntr is not executed because it is not in the whitelist."),
                "zoo3:2181 conf", List.of("clientPort=2181")));

    ZkDynamicConfig zkDynamicConfig =
        ZkDynamicConfig.parseLines(
            """
            server.1=zoo1:2780:2783:participant;0.0.0.0:2181
            server.2=zoo2:2781:2784:participant;0.0.0.0:2181
            server.3=zoo3:2782:2785:participant;0.0.0.0:2181
            version=400000003""");
    Map<String, Object> mockStatus =
        zkStatusApi.getZkStatus("zoo4:2181,zoo5:2181,zoo6:2181", zkDynamicConfig);
    String expected =
        """
        {
          "mode":"ensemble",
          "dynamicReconfig":true,
          "ensembleSize":3,
          "details":[
            {
              "role":"participant",
              "zk_version":"3.5.5-390fe37ea45dee01bf87dc1c042b5e3dcce88653, built on 05/03/2019 12:07 GMT",
              "zk_avg_latency":"1",
              "quorumPort":"2780",
              "host":"zoo1:2181",
              "clientPort":"2181",
              "secureClientPort":"-1",
              "ok":true,
              "electionPort":"2783",
              "serverId":"1"},
            {
              "role":"participant",
              "quorumPort":"2781",
              "host":"zoo2:2181",
              "clientPort":"2181",
              "ok":false,
              "electionPort":"2784",
              "serverId":"2"},
            {
              "role":"participant",
              "quorumPort":"2782",
              "host":"zoo3:2181",
              "clientPort":"2181",
              "ok":false,
              "electionPort":"2785",
              "serverId":"3"}],
          "zkHost":"zoo4:2181,zoo5:2181,zoo6:2181",
          "errors":[
            "Your ZK connection string (3 hosts) is different from the dynamic ensemble config (3 hosts). Solr follows the ensemble while running, but only uses the hosts in its connection string to connect at startup; update zkHost so this node can still start if those hosts are down.",
            "Unexpected line in 'conf' response from Zookeeper zoo1:2181: thisIsUnexpected",
            "Empty response from Zookeeper zoo2:2181",
            "Could not execute mntr towards ZK host zoo3:2181. Add this line to the 'zoo.cfg' configuration file on each zookeeper node: '4lw.commands.whitelist=mntr,conf,ruok'. See also chapter 'Setting Up an External ZooKeeper Ensemble' in the Solr Reference Guide."],
          "status":"yellow"}""";
    assertEquals(expected, JSONUtil.toJSON(mockStatus));

    final var response = zkStatusApi.toResponse(mockStatus);
    assertEquals("yellow", response.health);
    assertEquals(mockStatus.get("errors"), response.problems);
    assertEquals(3, response.details.size());
    final var zoo1 = response.details.get(0);
    assertEquals("zoo1:2181", zoo1.host);
    assertTrue(zoo1.ok);
    assertEquals("participant", zoo1.role);
    assertEquals("1", zoo1.unknownProperties().get("zk_avg_latency"));
  }

  @Test
  public void testQuorumLostMock() {
    String notServing = "This ZooKeeper instance is not currently serving requests";
    // zoo1 and zoo3 run but cannot serve; zoo2 and zoo4 give no answer; zoo5 is an observer.
    ZookeeperStatus zkStatusApi =
        withRawResponses(
            Map.of(
                "zoo1:2181 ruok", List.of("imok"),
                "zoo1:2181 mntr", List.of(notServing),
                "zoo3:2181 ruok", List.of("imok"),
                "zoo3:2181 mntr", List.of(notServing),
                "zoo5:2181 ruok", List.of("imok"),
                "zoo5:2181 mntr", List.of(notServing)));

    ZkDynamicConfig zkDynamicConfig =
        ZkDynamicConfig.parseLines(
            """
            server.1=zoo1:2780:2783:participant;0.0.0.0:2181
            server.2=zoo2:2781:2784:participant;0.0.0.0:2181
            server.3=zoo3:2782:2785:participant;0.0.0.0:2181
            server.4=zoo4:2786:2787:participant;0.0.0.0:2181
            server.5=zoo5:2788:2789:observer;0.0.0.0:2181
            version=400000003""");
    Map<String, Object> status =
        zkStatusApi.getZkStatus(
            "zoo1:2181,zoo2:2181,zoo3:2181,zoo4:2181,zoo5:2181", zkDynamicConfig);

    assertEquals("red", status.get("status"));
    assertEquals("ensemble", status.get("mode"));
    @SuppressWarnings("unchecked")
    List<String> errors = (List<String>) status.get("errors");
    // The observer neither counts as running voter nor toward the quorum.
    assertEquals(
        "Quorum lost: no Zookeeper is serving requests. 2 of 4 voting members are running, a quorum needs 3.",
        errors.get(0));
    @SuppressWarnings("unchecked")
    List<Map<String, Object>> details = (List<Map<String, Object>>) status.get("details");
    Map<String, Object> alive = details.get(0);
    assertEquals(true, alive.get("ok"));
    assertEquals("not serving", alive.get("zk_server_state"));
    assertEquals("1", alive.get("serverId"));
    Map<String, Object> dead = details.get(1);
    assertEquals(false, dead.get("ok"));
    assertEquals("2", dead.get("serverId"));
    assertEquals("2781", dead.get("quorumPort"));
  }

  @Test(expected = SolrException.class)
  public void validateNotWhitelisted() {
    ZookeeperStatus zsh = new ZookeeperStatus(null, null, null);
    zsh.validateZkRawResponse(
        List.of("mntr is not executed because it is not in the whitelist."), "zoo1:2181", "mntr");
  }

  @Test(expected = SolrException.class)
  public void validateEmptyResponse() {
    ZookeeperStatus zsh = new ZookeeperStatus(null, null, null);
    zsh.validateZkRawResponse(List.of(), "zoo1:2181", "mntr");
  }

  @Test(expected = SolrException.class)
  public void validateNotServingRequestsResponse() {
    ZookeeperStatus zsh = new ZookeeperStatus(null, null, null);
    zsh.validateZkRawResponse(
        List.of("This ZooKeeper instance is not currently serving requests"), "zoo1:2181", "mntr");
  }

  @Test
  public void testMntrBugZk36Solr14463() {
    ZookeeperStatus zkStatusApi =
        withRawResponses(
            Map.of(
                "zoo1:2181 ruok", List.of("imok"),
                "zoo1:2181 mntr",
                    List.of(
                        "zk_version\t3.5.5-390fe37ea45dee01bf87dc1c042b5e3dcce88653, built on 05/03/2019 12:07 GMT",
                        "zk_avg_latency\t1",
                        "zk_server_state\tleader",
                        "zk_synced_followers\t2"),
                "zoo1:2181 conf", List.of("clientPort=2181")));

    Map<String, Object> mockStatus =
        zkStatusApi.getZkStatus("zoo1:2181", ZkDynamicConfig.fromZkConnectString("zoo1:2181"));
    String expected =
        """
        {
          "mode":"ensemble",
          "dynamicReconfig":true,
          "ensembleSize":1,
          "details":[{
              "zk_synced_followers":"2",
              "zk_version":"3.5.5-390fe37ea45dee01bf87dc1c042b5e3dcce88653, built on 05/03/2019 12:07 GMT",
              "zk_avg_latency":"1",
              "host":"zoo1:2181",
              "clientPort":"2181",
              "ok":true,
              "zk_server_state":"leader"}],
          "zkHost":"zoo1:2181",
          "errors":["Leader reports 2 followers, but we only found 0. Please check zkHost configuration"],
          "status":"red"}""";
    assertEquals(expected, JSONUtil.toJSON(mockStatus));
  }

  @Test
  public void testZkWithPrometheusSolr14752() {
    ZookeeperStatus zkStatusApi =
        withRawResponses(
            Map.of(
                "zoo1:2181 ruok", List.of("imok"),
                "zoo1:2181 mntr",
                    List.of(
                        "zk_version\t3.6.1--104dcb3e3fb464b30c5186d229e00af9f332524b, built on 04/21/2020 15:01 GMT",
                        "zk_avg_latency\t0.24",
                        "zk_server_state\tleader",
                        "zk_synced_followers\t0.0"),
                "zoo1:2181 conf", List.of("clientPort=2181")));

    // Verifying that parsing the status strings with floating point no longer triggers a
    // NumberFormatException, although floats are still displayed in UI
    Map<String, Object> mockStatus =
        zkStatusApi.getZkStatus("Zoo1:2181", ZkDynamicConfig.fromZkConnectString("zoo1:2181"));
    String expected =
        """
        {
          "mode":"ensemble",
          "dynamicReconfig":true,
          "ensembleSize":1,
          "details":[{
              "zk_synced_followers":"0.0",
              "zk_version":"3.6.1--104dcb3e3fb464b30c5186d229e00af9f332524b, built on 04/21/2020 15:01 GMT",
              "zk_avg_latency":"0.24",
              "host":"zoo1:2181",
              "clientPort":"2181",
              "ok":true,
              "zk_server_state":"leader"}],
          "zkHost":"Zoo1:2181",
          "status":"green"}""";
    assertEquals(expected, JSONUtil.toJSON(mockStatus));
  }

  /**
   * A {@link ZookeeperStatus} that answers each four-letter-word command from {@code responses},
   * keyed by {@code "host:port command"}, instead of opening a socket to ZooKeeper. Commands with
   * no canned response get an empty reply.
   */
  private static ZookeeperStatus withRawResponses(Map<String, List<String>> responses) {
    return new ZookeeperStatus(null, null, null) {
      @Override
      List<String> getZkRawResponse(String zkHostPort, String fourLetterWordCommand) {
        return responses.getOrDefault(zkHostPort + " " + fourLetterWordCommand, List.of());
      }
    };
  }
}
