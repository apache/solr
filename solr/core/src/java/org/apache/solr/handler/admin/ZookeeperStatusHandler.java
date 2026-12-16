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
package org.apache.solr.handler.admin;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkDynamicConfig;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.client.ZKClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Zookeeper Status handler, talks to ZK using sockets and four-letter words
 *
 * @since solr 7.5
 */
public class ZookeeperStatusHandler extends RequestHandlerBase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String STATUS_RED = "red";
  private static final String STATUS_GREEN = "green";
  private static final String STATUS_YELLOW = "yellow";
  private static final String STATUS_NA = "N/A";
  private CoreContainer cores;

  private final ZkFourLetterWordClient fourLetterWordClient = new ZkFourLetterWordClient();

  public ZookeeperStatusHandler(CoreContainer cc) {
    this.cores = cc;
  }

  @Override
  public void close() throws IOException {
    fourLetterWordClient.close();
    super.close();
  }

  @Override
  public String getDescription() {
    return "Fetch Zookeeper status";
  }

  @Override
  public Category getCategory() {
    return Category.ADMIN;
  }

  @Override
  public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    NamedList<Object> values = rsp.getValues();
    if (cores.isZooKeeperAware()) {
      String zkHost = cores.getZkController().getZkServerAddress();
      ZkDynamicConfig dynConfig = null;
      try {
        SolrZkClient zkClient = cores.getZkController().getZkClient();
        dynConfig = ZkDynamicConfig.parseLines(zkClient.getConfig());
      } catch (SolrException e) {
        if (!(e.getCause() instanceof KeeperException)) {
          throw e;
        }
        if (log.isWarnEnabled()) {
          log.warn("{} - Continuing with static connection string", e.toString());
        }
      }
      values.add("zkStatus", getZkStatus(zkHost, dynConfig));
    } else {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "The Zookeeper status API is only available in Cloud mode");
    }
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
  @SuppressWarnings({"unchecked"})
  protected Map<String, Object> getZkStatus(String zkHost, ZkDynamicConfig zkDynamicConfig) {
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
        Map<String, Object> stat = monitorZookeeper(zkClientHostPort);
        if (stat.containsKey("errors")) {
          errors.addAll((List<String>) stat.get("errors"));
          stat.remove("errors");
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
    numOk =
        (int)
            details.stream()
                .filter(m -> ((boolean) ((HashMap<String, Object>) m).get("ok")))
                .count();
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

  protected Map<String, Object> monitorZookeeper(String zkHostPort) throws SolrException {
    Map<String, Object> obj = new HashMap<>();
    List<String> errors = new ArrayList<>();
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
        errors.add(err);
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
        errors.add(err);
      }
    }
    obj.put("errors", errors);
    return obj;
  }

  /**
   * Sends a four-letter-word command to one ZooKeeper server and returns the raw reply lines.
   *
   * @see ZkFourLetterWordClient#fetch(String, String)
   */
  protected List<String> getZkRawResponse(String zkHostPort, String fourLetterWordCommand) {
    return fourLetterWordClient.fetch(zkHostPort, fourLetterWordCommand);
  }

  @Override
  public Name getPermissionName(AuthorizationContext request) {
    return Name.CONFIG_READ_PERM;
  }
}
