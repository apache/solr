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

import static org.apache.solr.security.PermissionNameProvider.Name.CONFIG_READ_PERM;

import jakarta.inject.Inject;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.io.Writer;
import java.lang.invoke.MethodHandles;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.solr.client.api.endpoint.ZooKeeperStatusApi;
import org.apache.solr.client.api.model.ZooKeeperStatusResponse;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkDynamicConfig;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.NodeRoles;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.zookeeper.KeeperException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for {@link ZooKeeperStatusApi}: checks each ZooKeeper server with the
 * 'ruok', 'mntr' and 'conf' four-letter-word commands and reports the health of the ensemble.
 */
public class ZookeeperStatus extends AdminAPIBase implements ZooKeeperStatusApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final int ZOOKEEPER_DEFAULT_PORT = 2181;
  private static final String STATUS_RED = "red";
  private static final String STATUS_GREEN = "green";
  private static final String STATUS_YELLOW = "yellow";
  private static final String STATUS_NA = "N/A";
  private static final String STATE_NOT_SERVING = "not serving";

  @Inject
  public ZookeeperStatus(
      CoreContainer coreContainer,
      SolrQueryRequest solrQueryRequest,
      SolrQueryResponse solrQueryResponse) {
    super(coreContainer, solrQueryRequest, solrQueryResponse);
  }

  @Override
  @PermissionName(CONFIG_READ_PERM)
  public ZooKeeperStatusResponse getZooKeeperStatus() {
    return toResponse(fetchZkStatus());
  }

  /**
   * Serves the v1 {@code /admin/zookeeper/status} API, which nests the same data under {@code
   * zkStatus} and reports {@link ZooKeeperStatusResponse#health} as {@code status} and {@link
   * ZooKeeperStatusResponse#problems} as {@code errors}.
   */
  public static void invokeWithV1Params(
      CoreContainer coreContainer, SolrQueryRequest req, SolrQueryResponse rsp) {
    rsp.add("zkStatus", new ZookeeperStatus(coreContainer, req, rsp).fetchZkStatus());
  }

  /** Checks the ensemble Solr is connected to and returns the status in the v1 map format. */
  private Map<String, Object> fetchZkStatus() {
    if (!coreContainer.isZooKeeperAware()) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "The Zookeeper status API is only available in Cloud mode");
    }
    String zkHost = coreContainer.getZkController().getZkServerAddress();
    ZkDynamicConfig dynConfig = null;
    try {
      SolrZkClient zkClient = coreContainer.getZkController().getZkClient();
      dynConfig = ZkDynamicConfig.parseLines(zkClient.getConfig());
    } catch (SolrException e) {
      if (!(e.getCause() instanceof KeeperException)) {
        throw e;
      }
      if (log.isWarnEnabled()) {
        log.warn("{} - Continuing with static connection string", e.toString());
      }
    }
    return getZkStatus(zkHost, dynConfig);
  }

  @SuppressWarnings("unchecked")
  ZooKeeperStatusResponse toResponse(Map<String, Object> zkStatus) {
    final var response = instantiateJerseyResponse(ZooKeeperStatusResponse.class);
    response.zkHost = (String) zkStatus.get("zkHost");
    response.ensembleSize = (Integer) zkStatus.get("ensembleSize");
    response.mode = (String) zkStatus.get("mode");
    response.dynamicReconfig = (Boolean) zkStatus.get("dynamicReconfig");
    response.health = (String) zkStatus.get("status");
    response.problems = (List<String>) zkStatus.get("errors");
    response.details = new ArrayList<>();
    for (Object detail : (List<Object>) zkStatus.get("details")) {
      final var server = new ZooKeeperStatusResponse.ZooKeeperServerStatus();
      for (Map.Entry<String, Object> entry : ((Map<String, Object>) detail).entrySet()) {
        switch (entry.getKey()) {
          case "host" -> server.host = (String) entry.getValue();
          case "ok" -> server.ok = (Boolean) entry.getValue();
          case "role" -> server.role = (String) entry.getValue();
          default -> server.setUnknownProperty(entry.getKey(), entry.getValue());
        }
      }
      response.details.add(server);
    }
    return response;
  }

  /**
   * For each zk host, resolved either from zk connection string or from zk dynamic reconfiguration
   * config, fetch all config and status info from ZK API and returns as a map, where key is
   * hostname
   *
   * @param zkHost zookeeper connection string
   * @param zkDynamicConfig list of zk dynamic config objects
   * @return map of zookeeper config and status per zk host
   */
  Map<String, Object> getZkStatus(String zkHost, ZkDynamicConfig zkDynamicConfig) {
    final ZkDynamicConfig hostsFromConnectionString = ZkDynamicConfig.fromZkConnectString(zkHost);
    final ZkDynamicConfig zookeepers;
    boolean dynamicReconfig;
    final List<String> errors = new ArrayList<>();
    String status = STATUS_NA;

    if (zkDynamicConfig == null || zkDynamicConfig.size() == 0) {
      // Fallback to parsing zkHost for older zk servers without support for dynamic reconfiguration
      dynamicReconfig = false;
      zookeepers = hostsFromConnectionString;
    } else {
      dynamicReconfig = true;
      List<String> connStringHosts =
          hostsFromConnectionString.getServers().stream()
              .map(h -> h.resolveClientPortAddress().toLowerCase(Locale.ROOT) + ":" + h.clientPort)
              .sorted()
              .collect(Collectors.toList());
      List<String> dynamicHosts =
          zkDynamicConfig.getServers().stream()
              .map(
                  h ->
                      h.resolveClientPortAddress().toLowerCase(Locale.ROOT)
                          + ":"
                          + (h.clientPort != null
                              ? h.clientPort
                              : hostsFromConnectionString.getServers().get(0).clientPort))
              .sorted()
              .collect(Collectors.toList());
      if (!connStringHosts.containsAll(dynamicHosts) && !isEmbeddedQuorumNode()) {
        errors.add(
            "Your ZK connection string ("
                + connStringHosts.size()
                + " hosts) is different from the "
                + "dynamic ensemble config ("
                + dynamicHosts.size()
                + " hosts). Solr follows the ensemble while running, but only uses the hosts in"
                + " its connection string to connect at startup; update zkHost so this node can"
                + " still start if those hosts are down.");
        status = STATUS_YELLOW;
      }
      if (zkDynamicConfig.getServers().get(0).clientPort != null) {
        // If we have dynamic config with client ports, use this list to iterate servers
        zookeepers = zkDynamicConfig;
      } else {
        // Use list from connection string since client port is missing on dynamic config from ZK
        zookeepers = hostsFromConnectionString;
      }
    }
    final Map<String, Object> zkStatus = new HashMap<>();
    final List<Object> details = new ArrayList<>();
    int numOk = 0;
    int standalone = 0;
    int followers = 0;
    int reportedFollowers = 0;
    int leaders = 0;
    int votersNotServing = 0;
    zkStatus.put("ensembleSize", zookeepers.size());
    zkStatus.put("zkHost", zkHost);
    for (ZkDynamicConfig.Server zk : zookeepers.getServers()) {
      final String zkClientHostPort = zk.resolveClientPortAddress() + ":" + zk.clientPort;
      try {
        Map<String, Object> stat = monitorZookeeper(zkClientHostPort, errors);
        if (Boolean.TRUE.equals(stat.get("ok"))) {
          numOk++;
        }
        addDynamicConfigFields(stat, zk);
        details.add(stat);
        String state = String.valueOf(stat.get("zk_server_state"));
        if (STATE_NOT_SERVING.equals(state)) {
          if (isVoter(zk)) {
            votersNotServing++;
          }
        } else if ("follower".equals(state) || "observer".equals(state)) {
          followers++;
        } else if ("leader".equals(state)) {
          leaders++;
          reportedFollowers =
              Math.max(
                  (int) Float.parseFloat((String) stat.getOrDefault("zk_followers", "0")),
                  (int) Float.parseFloat((String) stat.getOrDefault("zk_synced_followers", "0")));
        } else if ("standalone".equals(state)) {
          standalone++;
        }
      } catch (SolrException se) {
        log.warn("Failed talking to zookeeper {}", zkClientHostPort, se);
        errors.add(se.getMessage());
        Map<String, Object> stat = new HashMap<>();
        stat.put("host", zkClientHostPort);
        stat.put("ok", false);
        addDynamicConfigFields(stat, zk);
        status = STATUS_YELLOW;
        details.add(stat);
      }
    }
    zkStatus.put("details", details);
    zkStatus.put("dynamicReconfig", dynamicReconfig);
    if (followers + leaders > 0 && standalone > 0) {
      status = STATUS_RED;
      errors.add("The zk nodes do not agree on their mode, check details");
    }
    if (standalone > 1) {
      status = STATUS_RED;
      errors.add("Only one zk allowed in standalone mode");
    }
    if (leaders > 1) {
      zkStatus.put("mode", "ensemble");
      status = STATUS_RED;
      errors.add("Only one leader allowed, got " + leaders);
    }
    if (followers > 0 && leaders == 0) {
      zkStatus.put("mode", "ensemble");
      status = STATUS_RED;
      errors.add("We do not have a leader");
    }
    if (leaders > 0 && followers != reportedFollowers) {
      zkStatus.put("mode", "ensemble");
      status = STATUS_RED;
      errors.add(
          "Leader reports "
              + reportedFollowers
              + " followers, but we only found "
              + followers
              + ". Please check zkHost configuration");
    }
    if (followers + leaders == 0 && (standalone == 1 || zookeepers.size() == 1)) {
      zkStatus.put("mode", "standalone");
    }
    if (followers + leaders > 0 && (zookeepers.size()) % 2 == 0) {
      if (!STATUS_RED.equals(status)) {
        status = STATUS_YELLOW;
      }
      errors.add("We have an even number of zookeepers which is not recommended");
    }
    if (standalone == 0 && (followers + leaders > 0 || zookeepers.size() > 1)) {
      zkStatus.put("mode", "ensemble");
    }
    if (votersNotServing > 0) {
      if (followers + leaders == 0) {
        status = STATUS_RED;
        long voters = zookeepers.getServers().stream().filter(ZookeeperStatus::isVoter).count();
        errors.add(
            0,
            "Quorum lost: no Zookeeper is serving requests. "
                + votersNotServing
                + " of "
                + voters
                + " voting members are running, a quorum needs "
                + (voters / 2 + 1)
                + ".");
      } else if (!STATUS_RED.equals(status)) {
        status = STATUS_YELLOW;
      }
    }
    if (numOk == 0) {
      status = STATUS_RED;
    }
    if (status.equals(STATUS_NA)) {
      if (numOk == zookeepers.size()) {
        status = STATUS_GREEN;
      } else if (numOk < zookeepers.size() && numOk > zookeepers.size() / 2) {
        status = STATUS_YELLOW;
        errors.add("Some zookeepers are down: " + numOk + "/" + zookeepers.size());
      } else {
        status = STATUS_RED;
        errors.add(
            "Mismatch in number of zookeeper nodes live. numOK="
                + numOk
                + ", expected "
                + zookeepers.size());
      }
    }
    zkStatus.put("status", status);
    if (!errors.isEmpty()) {
      zkStatus.put("errors", errors);
    }
    return zkStatus;
  }

  /**
   * Fetches the 'ruok', 'mntr' and 'conf' output of one ZooKeeper server. Unexpected lines are
   * appended to {@code errors} only if all three commands succeed.
   */
  Map<String, Object> monitorZookeeper(String zkHostPort, List<String> errors)
      throws SolrException {
    Map<String, Object> obj = new HashMap<>();
    List<String> parseErrors = new ArrayList<>();
    obj.put("host", zkHostPort);
    List<String> lines = getZkRawResponse(zkHostPort, "ruok");
    validateZkRawResponse(lines, zkHostPort, "ruok");
    boolean ok = "imok".equals(lines.get(0));
    obj.put("ok", ok);
    lines = getZkRawResponse(zkHostPort, "mntr");
    if (isNotServing(lines)) {
      obj.put("zk_server_state", STATE_NOT_SERVING);
      errors.add("Zookeeper " + zkHostPort + " is not currently serving requests.");
      return obj;
    }
    validateZkRawResponse(lines, zkHostPort, "mntr");
    for (String line : lines) {
      String[] parts = line.split("\t");
      if (parts.length >= 2) {
        obj.put(parts[0], parts[1]);
      } else {
        String err =
            String.format(
                Locale.ENGLISH,
                "Unexpected line in 'mntr' response from Zookeeper %s: %s",
                zkHostPort,
                line);
        log.warn(err);
        parseErrors.add(err);
      }
    }
    lines = getZkRawResponse(zkHostPort, "conf");
    validateZkRawResponse(lines, zkHostPort, "conf");
    for (String line : lines) {
      String[] parts = line.split("=");
      if (parts.length >= 2) {
        obj.put(parts[0], parts[1]);
      } else if (!line.startsWith("membership:")) {
        String err =
            String.format(
                Locale.ENGLISH,
                "Unexpected line in 'conf' response from Zookeeper %s: %s",
                zkHostPort,
                line);
        log.warn(err);
        parseErrors.add(err);
      }
    }
    errors.addAll(parseErrors);
    return obj;
  }

  /**
   * Whether this node runs an embedded ZooKeeper quorum member. Such a node connects through its
   * own server, which rejoins the ensemble it last belonged to on restart, so a zkHost that lags
   * the ensemble does not stop it from starting.
   */
  protected boolean isEmbeddedQuorumNode() {
    return coreContainer != null
        && NodeRoles.MODE_ON.equals(
            coreContainer.nodeRoles.getRoleMode(NodeRoles.Role.ZOOKEEPER_QUORUM));
  }

  /** Whether {@code zk} is a voting member (a participant) rather than an observer. */
  private static boolean isVoter(ZkDynamicConfig.Server zk) {
    return zk.role == null || "participant".equals(zk.role);
  }

  /**
   * Fills in fields known from the ensemble config, so a server that cannot report them itself is
   * still identified.
   */
  private static void addDynamicConfigFields(Map<String, Object> stat, ZkDynamicConfig.Server zk) {
    putIfNotNull(stat, "serverId", zk.serverId);
    putIfNotNull(stat, "clientPort", zk.clientPort);
    putIfNotNull(stat, "quorumPort", zk.leaderPort);
    putIfNotNull(stat, "electionPort", zk.leaderElectionPort);
    if (zk.role != null) {
      stat.put("role", zk.role);
    }
  }

  private static void putIfNotNull(Map<String, Object> stat, String key, Integer value) {
    if (value != null) {
      stat.putIfAbsent(key, String.valueOf(value));
    }
  }

  private static boolean isNotServing(List<String> response) {
    return response != null
        && response.size() == 1
        && response.get(0).contains("not currently serving requests");
  }

  /**
   * Sends a four-letter-word command to one particular Zookeeper server and returns the response as
   * list of strings
   *
   * @param zkHostPort the host:port for one zookeeper server to access
   * @param fourLetterWordCommand the custom 4-letter command to send to Zookeeper
   * @return a list of lines returned from Zookeeper
   */
  List<String> getZkRawResponse(String zkHostPort, String fourLetterWordCommand) {
    String[] hostPort = zkHostPort.split(":");
    String host = hostPort[0];
    int port = ZOOKEEPER_DEFAULT_PORT;
    if (hostPort.length > 1) {
      port = Integer.parseInt(hostPort[1]);
    }

    try (Socket socket = new Socket(host, port);
        Writer writer = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
        PrintWriter out = new PrintWriter(writer, true);
        BufferedReader in =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
      out.print(fourLetterWordCommand);
      out.flush();
      List<String> response = in.lines().collect(Collectors.toList());
      if (log.isDebugEnabled()) {
        log.debug("Got response from ZK on host {} and port {}: {}", host, port, response);
      }
      return response;
    } catch (IOException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Failed talking to Zookeeper " + zkHostPort, e);
    }
  }

  /**
   * Takes the raw response lines returned by {@link #getZkRawResponse(String, String)} and runs
   * some validations
   *
   * @param response the lines
   * @param zkHostPort the host
   * @param fourLetterWordCommand the 4lw command
   * @throws SolrException if validation fails
   */
  void validateZkRawResponse(
      List<String> response, String zkHostPort, String fourLetterWordCommand) {
    if (response == null
        || response.isEmpty()
        || (response.size() == 1 && response.get(0).isBlank())) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Empty response from Zookeeper " + zkHostPort);
    }
    if (response.size() == 1 && response.get(0).contains("not in the whitelist")) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Could not execute "
              + fourLetterWordCommand
              + " towards ZK host "
              + zkHostPort
              + ". Add this line to the 'zoo.cfg' "
              + "configuration file on each zookeeper node: '4lw.commands.whitelist=mntr,conf,ruok'. See also chapter "
              + "'Setting Up an External ZooKeeper Ensemble' in the Solr Reference Guide.");
    }
    if (isNotServing(response)) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Zookeeper " + zkHostPort + " is not currently serving requests.");
    }
  }
}
