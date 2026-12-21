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
import java.lang.invoke.MethodHandles;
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
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.admin.ZkFourLetterWordClient;
import org.apache.solr.jersey.PermissionName;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.client.ZKClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * V2 API implementation for {@link ZooKeeperStatusApi}: checks each ZooKeeper server with the
 * 'ruok', 'mntr' and 'conf' four-letter-word commands and reports the health of the ensemble.
 */
public class ZookeeperStatus extends AdminAPIBase implements ZooKeeperStatusApi {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String STATUS_RED = "red";
  private static final String STATUS_GREEN = "green";
  private static final String STATUS_YELLOW = "yellow";
  private static final String STATUS_NA = "N/A";

  /** Open only while {@link #fetchZkStatus()} runs; it caches the TLS context for that request. */
  private ZkFourLetterWordClient fourLetterWordClient;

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
    try (ZkFourLetterWordClient client = new ZkFourLetterWordClient()) {
      fourLetterWordClient = client;
      return getZkStatus(zkHost, dynConfig);
    } finally {
      fourLetterWordClient = null;
    }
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
    // The dynamic config only lists plaintext client ports, so over TLS compare hosts alone and
    // probe the connection string's ports, which are the ones Solr's ZooKeeper client uses.
    final boolean secure = EnvUtils.getPropertyAsBool(ZKClientConfig.SECURE_CLIENT, false);

    if (zkDynamicConfig == null || zkDynamicConfig.size() == 0) {
      // Fallback to parsing zkHost for older zk servers without support for dynamic reconfiguration
      dynamicReconfig = false;
      zookeepers = hostsFromConnectionString;
    } else {
      dynamicReconfig = true;
      List<String> connStringHosts =
          hostsFromConnectionString.getServers().stream()
              .map(h -> hostKey(h, h.clientPort, secure))
              .sorted()
              .collect(Collectors.toList());
      List<String> dynamicHosts =
          zkDynamicConfig.getServers().stream()
              .map(
                  h ->
                      hostKey(
                          h,
                          h.clientPort != null
                              ? h.clientPort
                              : hostsFromConnectionString.getServers().get(0).clientPort,
                          secure))
              .sorted()
              .collect(Collectors.toList());
      if (!connStringHosts.containsAll(dynamicHosts)) {
        errors.add(
            "Your ZK connection string ("
                + connStringHosts.size()
                + " hosts) is different from the "
                + "dynamic ensemble config ("
                + dynamicHosts.size()
                + " hosts). Solr does not currently support "
                + "dynamic reconfiguration and will only be able to connect to the zk hosts in your connection string.");
        status = STATUS_YELLOW;
      }
      if (!secure && zkDynamicConfig.getServers().get(0).clientPort != null) {
        // If we have dynamic config with client ports, use this list to iterate servers
        zookeepers = zkDynamicConfig;
      } else {
        // Use the connection string: the dynamic config has no client port, or only plaintext ones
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
    zkStatus.put("ensembleSize", zookeepers.size());
    zkStatus.put("zkHost", zkHost);
    for (ZkDynamicConfig.Server zk : zookeepers.getServers()) {
      final String zkClientHostPort = zk.resolveClientPortAddress() + ":" + zk.clientPort;
      try {
        Map<String, Object> stat = monitorZookeeper(zkClientHostPort, errors);
        if (Boolean.TRUE.equals(stat.get("ok"))) {
          numOk++;
        }
        details.add(stat);
        String state = String.valueOf(stat.get("zk_server_state"));
        if ("follower".equals(state) || "observer".equals(state)) {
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
        if (zk.role != null) {
          stat.put("role", zk.role);
        }
      } catch (SolrException se) {
        log.warn("Failed talking to zookeeper {}", zkClientHostPort, se);
        errors.add(se.getMessage());
        Map<String, Object> stat = new HashMap<>();
        stat.put("host", zkClientHostPort);
        stat.put("ok", false);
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
    if (followers + leaders > 0 && standalone == 0) {
      zkStatus.put("mode", "ensemble");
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

  /** How a server is compared between the connection string and the dynamic config. */
  private static String hostKey(ZkDynamicConfig.Server server, Integer port, boolean secure) {
    String host = server.resolveClientPortAddress().toLowerCase(Locale.ROOT);
    return secure ? host : host + ":" + port;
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
    ZkFourLetterWordClient.validate(lines, zkHostPort, "ruok");
    boolean ok = "imok".equals(lines.get(0));
    obj.put("ok", ok);
    lines = getZkRawResponse(zkHostPort, "mntr");
    ZkFourLetterWordClient.validate(lines, zkHostPort, "mntr");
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
    ZkFourLetterWordClient.validate(lines, zkHostPort, "conf");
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
   * Sends a four-letter-word command to one ZooKeeper server and returns the raw reply lines.
   *
   * @see ZkFourLetterWordClient#fetch(String, String)
   */
  List<String> getZkRawResponse(String zkHostPort, String fourLetterWordCommand) {
    return fourLetterWordClient.fetch(zkHostPort, fourLetterWordCommand);
  }
}
