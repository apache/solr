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
package org.apache.solr.core;

import static org.apache.solr.common.cloud.ZkStateReader.HTTPS;
import static org.apache.solr.common.cloud.ZkStateReader.HTTPS_PORT_PROP;

import io.opentelemetry.api.common.Attributes;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.StringReader;
import java.lang.invoke.MethodHandles;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.NetworkInterface;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Predicate;
import org.apache.solr.client.solrj.impl.SolrZkClientTimeout;
import org.apache.solr.cloud.ZkController;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.cloud.ClusterProperties;
import org.apache.solr.common.cloud.DefaultZkACLProvider;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.common.cloud.SolrZkClient;
import org.apache.solr.common.cloud.ZkDynamicConfig;
import org.apache.solr.common.cloud.ZkStateReader;
import org.apache.solr.common.cloud.ZooKeeperException;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.logging.MDCLoggingContext;
import org.apache.solr.metrics.SolrMetricProducer;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.metrics.otel.OtelUnit;
import org.apache.solr.servlet.CoreContainerProvider;
import org.apache.solr.util.AddressUtils;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.admin.ZooKeeperAdmin;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.data.Stat;
import org.apache.zookeeper.server.embedded.ZooKeeperServerEmbedded;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Used by {@link CoreContainer} to hold ZooKeeper / SolrCloud info, especially {@link
 * ZkController}. Mainly it does some ZK initialization, and ensures a loading core registers in ZK.
 * Even when in standalone mode, perhaps surprisingly, an instance of this class exists. If {@link
 * #getZkController()} returns null then we're in standalone mode.
 */
public class ZkContainer {
  // NOTE DWS: It's debatable if this in-between class is needed instead of folding it all into
  // ZkController. ZKC is huge though.

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  public static final String ZK_WHITELIST_PROPERTY = "zookeeper.4lw.commands.whitelist";
  public static final String ZK_MAX_CNXNS_PROPERTY = "zookeeper.maxCnxns";
  // Per ZooKeeper, "0" means no limit for max client connections.
  public static final String ZK_MAX_CNXNS_DEFAULT = "0";

  /**
   * Default offsets from the Solr port to an embedded ZooKeeper's client, quorum and election
   * ports.
   */
  public static final int DEFAULT_ZK_CLIENT_PORT_OFFSET = 1000;

  public static final int DEFAULT_ZK_QUORUM_PORT_OFFSET = 1010;
  public static final int DEFAULT_ZK_ELECTION_PORT_OFFSET = 1020;

  // How long to wait for a quick TCP probe when deciding whether a zkHost peer is already
  // serving (and thus whether there is an ensemble to join via reconfig right now).
  private static final long ZK_JOIN_PROBE_TIMEOUT_MS =
      EnvUtils.getPropertyAsLong("solr.zookeeper.server.join.probe.timeout.ms", 1500L);
  // How long to wait for our ZooKeeperAdmin client to connect to the existing ensemble when
  // joining it.
  private static final long ZK_JOIN_CONNECT_TIMEOUT_MS =
      EnvUtils.getPropertyAsLong("solr.zookeeper.server.join.timeout.ms", 15000L);
  // How long a node that must not seed a new ensemble waits for one to appear in zkHost (e.g.
  // for the seed, the first host in zkHost, to start up) before giving up.
  private static final long ZK_JOIN_WAIT_MS =
      EnvUtils.getPropertyAsLong("solr.zookeeper.server.join.wait.ms", 120000L);
  // Whether a node that still holds another ensemble's membership may join a running ensemble
  // as a new member anyway, moving its ZooKeeper data aside.
  private static final String ZK_JOIN_DISCARD_DATA_PROP = "solr.zookeeper.server.join.discard.data";

  // How often to re-announce that this quorum node is still waiting for a majority of its
  // persisted ensemble to come back. That wait's ZK connect timeout is a full day (see
  // awaitPersistedQuorum below), so without a repeating message, the one-shot "Waiting for a
  // quorum" log line logged when the wait begins is easy to miss -- an operator attaching
  // minutes or hours later sees only raw ZooKeeper/Curator connection-retry noise, which reads
  // identically to a genuinely broken deployment.
  private static final long QUORUM_WAIT_LOG_INTERVAL_MS =
      EnvUtils.getPropertyAsLong("solr.zookeeper.server.quorum.wait.log.interval.ms", 30000L);

  protected ZkController zkController;

  private volatile ZooKeeperServerEmbedded zkServerEmbedded;

  // The quorum server id of zkServerEmbedded, or -1 when it runs standalone.
  private volatile int zkServerId = -1;

  // Where to reach zkServerEmbedded's client port from this JVM.
  private volatile InetAddress zkClientProbeAddress = InetAddress.getLoopbackAddress();

  private ExecutorService coreZkRegister =
      ExecutorUtil.newMDCAwareCachedThreadPool(new SolrNamedThreadFactory("coreZkRegister"));

  private SolrMetricProducer metricProducer;

  public ZkContainer() {}

  public void initZooKeeper(final CoreContainer cc, CloudConfig config) {
    // zkServerEnabled is set whenever in solrCloud mode ('-c') but no explicit zkHost/ZK_HOST is
    // provided.
    final boolean zkServerEnabled =
        EnvUtils.getPropertyAsBool("solr.zookeeper.server.enabled", false);
    boolean zkQuorumNode = false;
    if (NodeRoles.MODE_ON.equals(cc.nodeRoles.getRoleMode(NodeRoles.Role.ZOOKEEPER_QUORUM))) {
      zkQuorumNode = true;
      log.info("Starting node in ZooKeeper Quorum role.");
    }

    if (zkServerEnabled && config == null) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Cannot start Solr in cloud mode - no cloud config provided");
    }

    if (config == null) {
      log.info("Solr is running in standalone mode");
      return;
    }

    final boolean runAsQuorum = config.getZkHost() != null && zkQuorumNode;

    String zookeeperHost = config.getZkHost();
    final var solrHome = cc.getSolrHome();
    // Only a node rejoining its persisted membership may have to wait for others to come back;
    // a seeded or joined node is part of a serving ensemble by the time we connect to it.
    boolean awaitPersistedQuorum = false;
    // runAsQuorum takes precedence: the zookeeper_quorum node role alone is sufficient to start
    // embedded ZK in quorum mode — no need to also set solr.zookeeper.server.enabled=true.
    // zkServerEnabled is only used for legacy standalone embedded ZK (bin/solr -c without ZK_HOST).
    if (runAsQuorum) {
      // ZK hardcodes /zookeeper/config (the dynamic membership znode) to a read-only ACL
      // regardless of our own ACL provider (ZOOKEEPER-2014), so an anonymous client can never
      // pass its authorization check for dynamic reconfiguration (used when a new node joins an
      // already-running ensemble below). skipACL turns off every ACL check on this node's
      // embedded server, which is only acceptable while Solr's own znodes are open anyway
      // (OPEN_ACL_UNSAFE), so refuse to run as a quorum node with ZK ACLs configured. This must
      // be set on every quorum member from its own startup — it's a JVM-wide,
      // read-once-at-class-load property, so a node that booted before this was set can't pick it
      // up without restarting.
      final String aclProvider = configuredZkAclProvider(config);
      if (aclProvider != null) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "The zookeeper_quorum node role cannot be used with ZooKeeper ACLs (zkACLProvider="
                + aclProvider
                + "): joining an embedded ensemble requires zookeeper.skipACL, which would"
                + " disable those ACLs. Use an external ZooKeeper ensemble to protect znodes.");
      }
      Object skipAclPrev = System.getProperties().putIfAbsent("zookeeper.skipACL", "yes");
      if (skipAclPrev == null) {
        log.warn(
            "Setting system property zookeeper.skipACL=yes for the lifetime of this JVM so"
                + " dynamic ZK reconfiguration (used when another node later joins this quorum)"
                + " can succeed. This disables ACL enforcement for ANY ZooKeeper server or client"
                + " sharing this JVM, not just this quorum node -- avoid running other"
                + " security-sensitive ZK usage in the same process.");
      } else if (!"yes".equals(skipAclPrev)) {
        log.warn(
            "zookeeper.skipACL is already set to '{}' (not 'yes'); dynamic reconfiguration for"
                + " this quorum will fail with NoAuthException if another node later tries to"
                + " join it.",
            skipAclPrev);
      }

      // ZooKeeperServerEmbedded being used under the covers.
      // When running multiple quorum nodes on the same machine sharing a solrHome,
      // override the default data and config directories with unique ones
      final int zkClientPortOffset =
          EnvUtils.getPropertyAsInteger(
              "solr.zookeeper.server.client.port.offset", DEFAULT_ZK_CLIENT_PORT_OFFSET);
      final int zkQuorumPortOffset =
          EnvUtils.getPropertyAsInteger(
              "solr.zookeeper.server.quorum.port.offset", DEFAULT_ZK_QUORUM_PORT_OFFSET);
      final int zkElectionPortOffset =
          EnvUtils.getPropertyAsInteger(
              "solr.zookeeper.server.election.port.offset", DEFAULT_ZK_ELECTION_PORT_OFFSET);
      final int zkPort = config.getSolrHostPort() + zkClientPortOffset;
      final var zkDataDir =
          solrHome.resolve(EnvUtils.getProperty("solr.zookeeper.server.datadir", "zoo_data"));
      final var zkConfDir =
          solrHome.resolve(EnvUtils.getProperty("solr.zookeeper.server.confdir", ""));

      // Populate a zoo.cfg. The client port (and the address it binds to) comes from this
      // node's own server.N line, not a static clientPort, so the two can never disagree.
      final String zooCfgTemplate =
          """
              tickTime=2000
              initLimit=10
              syncLimit=5
              dataDir=@@DATA_DIR@@
              4lw.commands.whitelist=mntr,conf,ruok
              admin.enableServer=false
              reconfigEnabled=true
              standaloneEnabled=false
              """;
      String zooCfgContents = zooCfgTemplate.replace("@@DATA_DIR@@", zkDataDir.toString());
      // A chroot (if any) is appended once to the whole connect string, e.g.
      // "host1:9983,host2:9983,host3:9983/solr" — strip it before splitting into per-host
      // entries.
      final String zkHostNoChroot = stripChroot(config.getZkHost());
      final String[] zkHosts = zkHostNoChroot.split(",");
      // Find our own entry: one that names our advertised host and our ZK client port, or
      // failing that, the one entry on our ZK port whose host resolves to this machine (so
      // "localhost" in zkHost still matches a node advertising "127.0.0.1" or its hostname).
      final String targetConnStringSection = config.getHost() + ":" + zkPort;
      if (log.isInfoEnabled()) {
        log.info(
            "Trying to match {} against zkHostString {} to determine myid",
            targetConnStringSection,
            zkHostNoChroot);
      }

      final List<String> entryHosts = new ArrayList<>();
      final List<Integer> entryPorts = new ArrayList<>();
      for (String rawEntry : zkHosts) {
        final String entry = rawEntry.trim();
        final var hostComponents = entry.split(":");
        if (hostComponents.length < 2) {
          throw new IllegalStateException(
              "Invalid zkHost entry (expected 'host:port'): '" + entry + "'");
        }
        try {
          entryPorts.add(Integer.parseInt(hostComponents[1]));
        } catch (NumberFormatException e) {
          throw new IllegalStateException(
              "Invalid port in zkHost entry '" + entry + "': " + hostComponents[1], e);
        }
        entryHosts.add(hostComponents[0]);
      }
      int myId = findSelfInZkHost(entryHosts, entryPorts, config.getHost(), zkPort);
      if (myId == -1) {
        throw new IllegalStateException(
            "Unable to determine ZK 'myid': no entry in zkHost "
                + zkHostNoChroot
                + " names this node ("
                + targetConnStringSection
                + ") or a local address with ZK client port "
                + zkPort);
      }

      final List<ZkQuorumPeer> peers = new ArrayList<>();
      for (int i = 0; i < entryHosts.size(); i++) {
        final int zkClientPort = entryPorts.get(i);
        // Derive quorum/election ports from the peer's ZK client port using the same offsets.
        // All nodes are assumed to use the same offset configuration.
        final var zkQuorumPort = zkClientPort - zkClientPortOffset + zkQuorumPortOffset;
        final var zkLeaderPort = zkClientPort - zkClientPortOffset + zkElectionPortOffset;
        peers.add(
            new ZkQuorumPeer(
                entryHosts.get(i), zkClientPort, zkQuorumPort, zkLeaderPort, i == myId - 1));
      }

      // An ensemble only ever grows by live joins. A starting node joins the running ensemble
      // reachable through zkHost, rejoins the membership it last committed to, or -- only if it
      // is the FIRST host in zkHost and no other peer is up -- seeds a new one-member ensemble.
      // Every other node waits for an ensemble to join rather than forming its own, so nodes
      // started together converge on the seed's ensemble instead of splitting into several.
      // Giving the ZK client every other peer at once (rather than trying one at a time
      // ourselves) also means it transparently fails over to another live member if the one it
      // first connects to dies mid-join.
      final ZkQuorumPeer self = peers.get(myId - 1);
      final List<ZkQuorumPeer> otherPeers = new ArrayList<>();
      for (ZkQuorumPeer peer : peers) {
        if (!peer.isSelf()) {
          otherPeers.add(peer);
        }
      }

      try {
        Files.createDirectories(zkDataDir);

        // A live ensemble reachable through zkHost is the authority on membership. Only when none
        // answers does a restarting node fall back to the membership it last committed to, since
        // zkHost goes stale as nodes join. Files on disk may describe an ensemble that no longer
        // exists, and rejoining that one while a live ensemble runs would leave this node rejected.
        ZkJoinPlan joinPlan = planJoinExistingEnsemble(otherPeers, self, myId);
        final PersistedMembership persisted =
            joinPlan == null ? readPersistedMembership(zkConfDir, zkDataDir, zkPort) : null;
        if (joinPlan == null && persisted == null) {
          if (myId == 1 && !anyPeerRunningZk(otherPeers)) {
            log.info("Seeding a new one-member ZooKeeper ensemble as server.1");
          } else {
            joinPlan = awaitEnsembleToJoin(otherPeers, self, myId, peers.get(0));
          }
        }
        awaitPersistedQuorum = joinPlan == null && persisted != null;

        // Joining as a new member moves this node's ZooKeeper data aside. If it still belongs to
        // another ensemble, that data may be the cluster's real state -- e.g. the first host in
        // zkHost lost its own and seeded a new, empty ensemble -- so don't give it up silently.
        if (joinPlan != null && joinPlan.joiningServer() != null) {
          final PersistedMembership previous =
              readPersistedMembership(zkConfDir, zkDataDir, zkPort);
          if (previous != null && !EnvUtils.getPropertyAsBool(ZK_JOIN_DISCARD_DATA_PROP, false)) {
            throw new SolrException(
                SolrException.ErrorCode.SERVER_ERROR,
                "This node last belonged to a ZooKeeper ensemble, as server."
                    + previous.myId()
                    + " (per "
                    + previous.source()
                    + "), that the running ensemble at "
                    + connectString(otherPeers)
                    + " does not include. Joining it would set aside this node's ZooKeeper data,"
                    + " which may hold the cluster's state; that ensemble may have been started"
                    + " by a node that lost its own. Start this node's original ensemble members"
                    + " first instead (a member that lost its data then rejoins them). If this"
                    + " node's data is from an earlier cluster you no longer need, set "
                    + ZK_JOIN_DISCARD_DATA_PROP
                    + "=true to join anyway; the data is moved aside, not deleted.");
          }
        }

        if (joinPlan != null) {
          zooCfgContents = zooCfgContents + joinPlan.serverLines();
          myId = joinPlan.myId();
        } else if (persisted != null) {
          if (log.isInfoEnabled()) {
            log.info(
                "No live ZooKeeper ensemble answered at {}; rejoining the one this node last belonged to, as server.{}, from {}",
                connectString(otherPeers),
                persisted.myId(),
                persisted.source());
          }
          zooCfgContents = zooCfgContents + persisted.serverLines();
          myId = persisted.myId();
        } else {
          zooCfgContents = zooCfgContents + serverLine(myId, self) + "\n";
        }

        if (joinPlan != null && joinPlan.joiningServer() != null) {
          // A new member gets a full copy of the ensemble's data from the leader, so any data
          // here is from an earlier cluster. Left in place it can be ahead of the leader's
          // history, and the leader then refuses to sync this node.
          final Path movedAside = moveAsideZkData(zkDataDir);
          if (movedAside != null) {
            log.warn(
                "Joining as a new ZooKeeper member; moved data from an earlier cluster to {}",
                movedAside);
          }
        }

        Files.writeString(zkDataDir.resolve("myid"), String.valueOf(myId));
        zkServerId = myId;
        zkClientProbeAddress = probeAddress(clientBindAddress(self));
        Properties zkProps = new Properties();
        zkProps.load(new StringReader(zooCfgContents));
        startZooKeeperServerEmbedded(zkPort, zkConfDir, zkProps);

        // Only now -- with our own server up and syncing with the leader as a non-voting
        // follower -- ask the ensemble to add us as a voting member. Growing 1->2 makes the new
        // quorum 2-of-2, which needs the joiner itself synced first, or ZK rejects the
        // reconfiguration with NewConfigNoQuorum. This is also the order ZooKeeper's own
        // reconfiguration docs prescribe for adding a server.
        if (joinPlan != null && joinPlan.joiningServer() != null) {
          completeJoinExistingEnsemble(otherPeers, joinPlan.joiningServer());
        }
      } catch (Exception e) {
        // Otherwise the embedded server outlives the failed startup and keeps retrying the
        // ensemble without backoff, which can exhaust the host's ephemeral ports.
        closeEmbeddedZkServer(e);
        throw new ZooKeeperException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Exception starting embedded zk quorum instance",
            e);
      }
    } else if (zkServerEnabled) {
      try {
        final Path zkDataHome =
            solrHome.resolve(EnvUtils.getProperty("solr.zookeeper.server.datadir", "zoo_data"));
        final Path zkConfHome =
            solrHome.resolve(
                EnvUtils.getProperty("solr.zookeeper.server.confdir", solrHome.toString()));

        Path zooCfgPath = zkConfHome.resolve("zoo.cfg");
        if (!Files.exists(zooCfgPath)) {
          log.info("Zookeeper configuration not found in {}, using built-in default", zkConfHome);
          String solrInstallDir = EnvUtils.getProperty(CoreContainerProvider.SOLR_INSTALL_DIR);
          if (solrInstallDir == null) {
            throw new SolrException(
                SolrException.ErrorCode.SERVER_ERROR,
                "Could not find default zoo.cfg file due to missing "
                    + CoreContainerProvider.SOLR_INSTALL_DIR);
          }
          zooCfgPath = Path.of(solrInstallDir).resolve("server").resolve("solr").resolve("zoo.cfg");
        }

        final Properties zkProps = new Properties();
        try (Reader reader = Files.newBufferedReader(zooCfgPath)) {
          zkProps.load(reader);
        }
        // This embedded ZooKeeper only ever runs as a single server: a multi-server ensemble
        // built from server.N lines here never worked. Such lines can still turn up in a zoo.cfg
        // carried over from an old install, so fail with a clear message asking to remove them
        // rather than start a server that can never reach quorum. This check can probably be
        // removed in a future version of Solr, once such old zoo.cfg files are gone.
        if (zkProps.stringPropertyNames().stream().anyMatch(key -> key.startsWith("server."))) {
          throw new SolrException(
              SolrException.ErrorCode.SERVER_ERROR,
              zooCfgPath
                  + " has server.N entries, likely left over from an old zoo.cfg. The embedded"
                  + " ZooKeeper started by solr.zookeeper.server.enabled runs as a single server"
                  + " and never supported them; remove them. For an embedded ensemble, give the"
                  + " nodes the zookeeper_quorum node role instead.");
        }
        if (zkProps.getProperty("dataDir") == null) {
          zkProps.setProperty("dataDir", zkDataHome.toString());
        }
        final String clientPortAddress =
            EnvUtils.getProperty("solr.zookeeper.embedded.host", "127.0.0.1");
        zkProps.setProperty("clientPortAddress", clientPortAddress);
        if (zkProps.getProperty("clientPort") == null) {
          int clientPortOffset =
              EnvUtils.getPropertyAsInteger(
                  "solr.zookeeper.server.client.port.offset", DEFAULT_ZK_CLIENT_PORT_OFFSET);
          zkProps.setProperty(
              "clientPort", Integer.toString(config.getSolrHostPort() + clientPortOffset));
        }
        if (EnvUtils.getProperty(ZK_WHITELIST_PROPERTY) == null) {
          System.setProperty(ZK_WHITELIST_PROPERTY, "ruok, mntr, conf");
        }

        Files.createDirectories(zkDataHome);
        final int zkPort = Integer.parseInt(zkProps.getProperty("clientPort"));
        startZooKeeperServerEmbedded(zkPort, zkDataHome, zkProps);

        if (zookeeperHost == null) {
          // We cannot advertise 0.0.0.0, so choose the best host to advertise
          // (the same that the Solr Node defaults to)
          final String hostName =
              "0.0.0.0".equals(clientPortAddress)
                  ? AddressUtils.getHostToAdvertise()
                  : clientPortAddress;
          zookeeperHost = hostName + ":" + zkPort;
        }
      } catch (Exception e) {
        throw new ZooKeeperException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Exception starting embedded zookeeper server",
            e);
      }
    }

    int zkClientConnectTimeout = SolrZkClientTimeout.DEFAULT_ZK_CONNECT_TIMEOUT;

    if (zookeeperHost != null) {

      // we are ZooKeeper enabled
      try {
        // If this is an ensemble, allow for a long connect time for other servers to come up
        ScheduledExecutorService quorumWaitLogger = null;
        if (awaitPersistedQuorum) {
          zkClientConnectTimeout = 24 * 60 * 60 * 1000; // 1 day for embedded quorum
          log.info("Zookeeper client={} (quorum mode)  Waiting for a quorum.", zookeeperHost);
          quorumWaitLogger = startQuorumWaitLogger(zookeeperHost);
        } else {
          log.info("Zookeeper client={}", zookeeperHost);
        }
        boolean createRoot = EnvUtils.getPropertyAsBool("solr.zookeeper.chroot.create", false);

        if (!ZkController.checkChrootPath(zookeeperHost, createRoot)) {
          throw new ZooKeeperException(
              SolrException.ErrorCode.SERVER_ERROR,
              "A chroot was specified in ZkHost but the znode doesn't exist. " + zookeeperHost);
        }

        ZkController zkController;
        try {
          zkController = new ZkController(cc, zookeeperHost, zkClientConnectTimeout, config);
        } finally {
          if (quorumWaitLogger != null) {
            quorumWaitLogger.shutdownNow();
          }
        }

        if (zkServerEnabled || runAsQuorum) {
          if (StrUtils.isNotNullOrEmpty(EnvUtils.getProperty(HTTPS_PORT_PROP))) {
            // Embedded ZK and probably running with SSL
            new ClusterProperties(zkController.getZkClient())
                .setClusterProperty(ZkStateReader.URL_SCHEME, HTTPS);
          }
        }

        this.zkController = zkController;

        metricProducer =
            new SolrMetricProducer() {
              SolrMetricsContext ctx;

              @Override
              public void initializeMetrics(
                  SolrMetricsContext parentContext, Attributes attributes) {
                ctx = parentContext.getChildContext(this);

                var metricsListener = zkController.getZkClient().getMetrics();

                ctx.observableLongCounter(
                    "solr.zk.ops",
                    "Total number of ZooKeeper operations",
                    measurement -> {
                      measurement.record(
                          metricsListener.getReads(),
                          attributes.toBuilder().put(OPERATION_ATTR, "read").build());
                      measurement.record(
                          metricsListener.getDeletes(),
                          attributes.toBuilder().put(OPERATION_ATTR, "delete").build());
                      measurement.record(
                          metricsListener.getWrites(),
                          attributes.toBuilder().put(OPERATION_ATTR, "write").build());
                      measurement.record(
                          metricsListener.getMultiOps(),
                          attributes.toBuilder().put(OPERATION_ATTR, "multi").build());
                      measurement.record(
                          metricsListener.getExistsChecks(),
                          attributes.toBuilder().put(OPERATION_ATTR, "exists").build());
                    });

                ctx.observableLongCounter(
                    "solr.zk.read",
                    "Total bytes read from ZooKeeper",
                    measurement -> {
                      measurement.record(metricsListener.getBytesRead(), attributes);
                    },
                    OtelUnit.BYTES);

                ctx.observableLongCounter(
                    "solr.zk.watches_fired",
                    "Total number of ZooKeeper watches fired",
                    measurement -> {
                      measurement.record(metricsListener.getWatchesFired(), attributes);
                    });

                ctx.observableLongCounter(
                    "solr.zk.written",
                    "Total bytes written to ZooKeeper",
                    measurement -> {
                      measurement.record(metricsListener.getBytesWritten(), attributes);
                    },
                    OtelUnit.BYTES);

                ctx.observableLongCounter(
                    "solr.zk.cumulative.multi_ops.total",
                    "Total cumulative multi-operations count",
                    measurement -> {
                      measurement.record(metricsListener.getCumulativeMultiOps(), attributes);
                    });

                ctx.observableLongCounter(
                    "solr.zk.get_children.ops",
                    "Total number of ZooKeeper getChildren calls",
                    measurement -> {
                      measurement.record(metricsListener.getChildFetches(), attributes);
                    });
              }

              @Override
              public SolrMetricsContext getSolrMetricsContext() {
                return ctx;
              }
            };
      } catch (InterruptedException e) {
        // Restore the interrupted status
        Thread.currentThread().interrupt();
        log.error("", e);
        throw new ZooKeeperException(SolrException.ErrorCode.SERVER_ERROR, "", e);
      } catch (TimeoutException e) {
        log.error("Could not connect to ZooKeeper", e);
        throw new ZooKeeperException(SolrException.ErrorCode.SERVER_ERROR, "", e);
      } catch (IOException | KeeperException e) {
        log.error("", e);
        throw new ZooKeeperException(SolrException.ErrorCode.SERVER_ERROR, "", e);
      }
    }
  }

  private void startZooKeeperServerEmbedded(int port, Path zkHomeDir, Properties p)
      throws Exception {
    ensureZkMaxCnxnsConfigured();
    deleteStaleZkConfigFiles(zkHomeDir);
    zkServerEmbedded =
        ZooKeeperServerEmbedded.builder().baseDir(zkHomeDir).configuration(p).build();
    zkServerEmbedded.start();
    log.info("Started embedded ZooKeeper server on port {}", port);
  }

  private void closeEmbeddedZkServer(Exception cause) {
    final ZooKeeperServerEmbedded server = zkServerEmbedded;
    zkServerEmbedded = null;
    if (server != null) {
      try {
        server.close();
      } catch (Exception closeFailure) {
        cause.addSuppressed(closeFailure);
      }
    }
  }

  /**
   * Moves this node's ZooKeeper transaction logs and snapshots ({@code version-2}) aside, keeping
   * them as a backup rather than deleting them.
   *
   * @return where the data was moved, or null if there was none
   */
  static Path moveAsideZkData(Path zkDataDir) throws IOException {
    final Path data = zkDataDir.resolve("version-2");
    if (!Files.isDirectory(data)) {
      return null;
    }
    try (DirectoryStream<Path> contents = Files.newDirectoryStream(data)) {
      if (!contents.iterator().hasNext()) {
        return null;
      }
    }
    final Path target = zkDataDir.resolve("version-2.replaced-" + Instant.now().toEpochMilli());
    Files.move(data, target);
    return target;
  }

  /** The ensemble membership this node last committed to, as recorded by a previous run. */
  record PersistedMembership(int myId, String serverLines, Path source) {}

  /**
   * Reads the latest ensemble membership ZooKeeper recorded for this node in a previous run, paired
   * with the {@code myid} in the data dir. That is the highest-versioned {@code
   * zookeeper.configuration*.properties.dynamic.<version>} file if a reconfig happened during that
   * run, else the {@code server.*} entries of that run's {@code
   * zookeeper.configuration*.properties}.
   *
   * @return null on a first start, or when this node is no longer a member of that ensemble
   */
  static PersistedMembership readPersistedMembership(Path zkConfDir, Path zkDataDir, int zkPort)
      throws IOException {
    final Path myIdFile = zkDataDir.resolve("myid");
    if (!Files.isRegularFile(myIdFile) || !Files.isDirectory(zkConfDir)) {
      return null;
    }
    final int myId;
    try {
      myId = Integer.parseInt(Files.readString(myIdFile, StandardCharsets.UTF_8).trim());
    } catch (NumberFormatException e) {
      return null;
    }

    Path latest = null;
    long latestVersion = -1;
    try (DirectoryStream<Path> files =
        Files.newDirectoryStream(zkConfDir, "zookeeper.configuration*.properties.dynamic.*")) {
      for (Path file : files) {
        final String name = file.getFileName().toString();
        final long version;
        try {
          version = Long.parseLong(name.substring(name.lastIndexOf('.') + 1), 16);
        } catch (NumberFormatException e) {
          continue; // e.g. the uncommitted ".dynamic.next"
        }
        if (version > latestVersion) {
          latestVersion = version;
          latest = file;
        }
      }
    }
    final String contents;
    if (latest != null) {
      contents = Files.readString(latest, StandardCharsets.UTF_8);
    } else {
      latest = latestStaticConfig(zkConfDir);
      if (latest == null) {
        return null;
      }
      contents = staticServerLines(latest);
      if (contents.isEmpty()) {
        return null;
      }
    }
    final boolean stillMember =
        ZkDynamicConfig.parseLines(contents).getServers().stream()
            .anyMatch(
                server ->
                    server.serverId != null
                        && server.serverId == myId
                        && server.clientPort != null
                        && server.clientPort == zkPort);
    if (!stillMember) {
      log.info(
          "This node (myid {}) is not in the ensemble recorded in {}; joining using zkHost",
          myId,
          latest);
      return null;
    }
    final StringBuilder serverLines = new StringBuilder();
    contents
        .lines()
        .filter(line -> line.startsWith("server."))
        .forEach(line -> serverLines.append(line).append('\n'));
    return new PersistedMembership(myId, serverLines.toString(), latest);
  }

  private static Path latestStaticConfig(Path zkConfDir) throws IOException {
    Path latest = null;
    try (DirectoryStream<Path> files =
        Files.newDirectoryStream(zkConfDir, "zookeeper.configuration*.properties")) {
      for (Path file : files) {
        if (latest == null
            || Files.getLastModifiedTime(file).compareTo(Files.getLastModifiedTime(latest)) > 0) {
          latest = file;
        }
      }
    }
    return latest;
  }

  private static String staticServerLines(Path staticConfig) throws IOException {
    final Properties props = new Properties();
    try (Reader reader = Files.newBufferedReader(staticConfig, StandardCharsets.UTF_8)) {
      props.load(reader);
    }
    final StringBuilder lines = new StringBuilder();
    props.stringPropertyNames().stream()
        .filter(key -> key.startsWith("server."))
        .sorted()
        .forEach(key -> lines.append(key).append('=').append(props.getProperty(key)).append('\n'));
    return lines.toString();
  }

  /**
   * ZooKeeper's embedded server writes a new randomly named {@code
   * zookeeper.configuration*.properties} file (plus {@code .bak} and {@code .dynamic.*} siblings)
   * into its base dir on every start and never removes them. Each start builds its configuration
   * afresh, after {@link #readPersistedMembership} has read the previous run's membership, so
   * remove those left by earlier runs.
   */
  private static void deleteStaleZkConfigFiles(Path zkHomeDir) throws IOException {
    if (!Files.isDirectory(zkHomeDir)) {
      return;
    }
    try (DirectoryStream<Path> stale =
        Files.newDirectoryStream(zkHomeDir, "zookeeper.configuration*.properties*")) {
      for (Path file : stale) {
        Files.deleteIfExists(file);
      }
    }
  }

  /**
   * Starts a background task that re-logs "still waiting for a quorum" every {@link
   * #QUORUM_WAIT_LOG_INTERVAL_MS} while the blocking {@link ZkController} connect attempt is in
   * flight (see the call site above). The caller must shut the returned executor down once that
   * attempt finishes, whether it succeeded or failed.
   */
  private ScheduledExecutorService startQuorumWaitLogger(String zookeeperHost) {
    ScheduledExecutorService executor =
        Executors.newSingleThreadScheduledExecutor(
            new SolrNamedThreadFactory("zkContainer-quorumWaitLogger"));
    long startNanos = System.nanoTime();
    executor.scheduleAtFixedRate(
        () -> {
          if (isLocalZkServing()) {
            executor.shutdown();
            return;
          }
          long waitedSeconds = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - startNanos);
          log.info(
              "Zookeeper client={} (quorum mode) still waiting for a quorum after {}s.",
              zookeeperHost,
              waitedSeconds);
        },
        QUORUM_WAIT_LOG_INTERVAL_MS,
        QUORUM_WAIT_LOG_INTERVAL_MS,
        TimeUnit.MILLISECONDS);
    return executor;
  }

  /**
   * Whether the embedded ZooKeeper server in this JVM is serving requests, which it only does once
   * it is part of a quorum.
   */
  private boolean isLocalZkServing() {
    if (zkServerEmbedded == null) {
      return false;
    }
    try (Socket socket = new Socket(zkClientProbeAddress, zkServerEmbedded.getClientPort());
        BufferedReader in =
            new BufferedReader(
                new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
      socket.setSoTimeout(5000);
      socket.getOutputStream().write("mntr".getBytes(StandardCharsets.UTF_8));
      socket.getOutputStream().flush();
      String firstLine = in.readLine();
      return firstLine != null && !firstLine.contains("not currently serving requests");
    } catch (IOException e) {
      return false;
    }
  }

  /** Strips a trailing chroot (e.g. "host:2181/solr" -&gt; "host:2181") from a zkHost string. */
  private static String stripChroot(String zkHost) {
    if (zkHost == null || zkHost.trim().isEmpty() || zkHost.lastIndexOf('/') < 0) {
      return zkHost;
    }
    return zkHost.substring(0, zkHost.lastIndexOf('/'));
  }

  /** One entry parsed out of the quorum's zkHost connection string. */
  private record ZkQuorumPeer(
      String host, int clientPort, int quorumPort, int leaderPort, boolean isSelf) {}

  /**
   * How to join an already-running ensemble: the server id to run under, the {@code server.N=}
   * lines to seed our own static config with, and -- when we're a genuinely new member rather than
   * one reconnecting to a seat it already holds -- the {@code server.N=} line to ask the ensemble
   * to add via dynamic reconfiguration once our own server is up ({@code null} when rejoining an
   * existing seat, where no reconfiguration is needed).
   */
  private record ZkJoinPlan(int myId, String serverLines, String joiningServer) {}

  /**
   * Test-only hook invoked just before the {@code reconfigure()} call that actually adds us as a
   * new ensemble member -- e.g. to kill whichever peer we're connected to at that exact moment, and
   * verify the ZK client fails over to another live member instead of the join simply hanging or
   * failing. No-op (default {@code null}) outside of tests.
   */
  public static volatile Runnable testing_beforeReconfigure;

  /**
   * Attempts, in one atomic step, to detect whether any of {@code otherPeers} is part of a
   * genuinely live, already-serving ensemble and, if so, join it by asking it (via dynamic
   * reconfiguration) to add us as a new voting member. Returns {@code null} if none of {@code
   * otherPeers} is reachable, or reachable but not actually serving yet (e.g. a member waiting for
   * a majority of its persisted ensemble to return). New members take {@code preferredId} unless
   * another member holds it. Requires the existing ensemble's members to have been started with
   * {@code reconfigEnabled=true} (the default for quorum nodes started by this class).
   *
   * <p>{@code otherPeers} is given to the ZK client as a single multi-host connect string rather
   * than tried one at a time ourselves, so the client's own built-in failover transparently picks
   * another live member if the one it first connects to dies partway through the join.
   */
  private ZkJoinPlan planJoinExistingEnsemble(
      List<ZkQuorumPeer> otherPeers, ZkQuorumPeer self, int preferredId) throws Exception {
    // A single-node zkHost (seeding a 1-node quorum, meant to grow via later live joins) has no
    // other peers to check at all -- vacuously "none of otherPeers is reachable". Skipping this
    // would otherwise build an empty ZK
    // connect string below, which ZooKeeperAdmin's constructor rejects outright
    // (StaticHostProvider: "A HostProvider may not be empty!"), aborting Solr's startup entirely.
    if (otherPeers.isEmpty()) {
      return null;
    }

    final String connectString = connectString(otherPeers);
    // Bound how long we wait to find out whether this peer is reachable at all right now --
    // kept short so seeding (where siblings aren't up yet) isn't needlessly delayed; a
    // genuinely live ensemble member will typically respond almost immediately.
    final ZooKeeperAdmin admin = connectAdmin(connectString, ZK_JOIN_PROBE_TIMEOUT_MS);
    if (admin == null) {
      if (log.isInfoEnabled()) {
        log.info(
            "No ZooKeeper at {} accepted a connection within {}ms",
            connectString,
            ZK_JOIN_PROBE_TIMEOUT_MS);
      }
      return null;
    }
    try {
      final String currentConfig;
      try {
        currentConfig = new String(admin.getConfig(false, new Stat()), StandardCharsets.UTF_8);
      } catch (Exception e) {
        // Connected, but couldn't read the dynamic config -- most likely this peer is waiting
        // for a quorum and hasn't elected a leader yet, so it can't service requests.
        if (log.isInfoEnabled()) {
          log.info(
              "Peer {} is reachable but not serving yet, not joining it: {}",
              connectString,
              e.toString());
        }
        return null;
      }

      // If we're already a member of this ensemble's current config -- e.g. restarting after
      // being stopped, with the same host/ports as before -- just reconnect as that existing
      // member rather than asking to be added as a new one. Asking to be added again is
      // unnecessary (our identity hasn't changed) and can be flatly rejected by ZK with
      // NewConfigNoQuorum if not enough of the other members happen to be synced at that exact
      // moment to approve a membership change.
      Integer existingId = findExistingServerId(currentConfig, self);
      if (existingId != null) {
        log.info(
            "Rejoining existing ZK ensemble at {} as already-configured server.{}",
            connectString,
            existingId);
        return new ZkJoinPlan(existingId, extractServerLines(currentConfig), null);
      }

      // Take our position in zkHost as our id, so nodes joining at the same time get distinct
      // ids; fall back to the next free id if a different member already holds it.
      int maxId = 0;
      boolean preferredIdTaken = false;
      for (String line : currentConfig.split("\n")) {
        if (line.startsWith("server.")) {
          final int id = Integer.parseInt(line.substring(7, line.indexOf('=')));
          maxId = Math.max(maxId, id);
          preferredIdTaken |= id == preferredId;
        }
      }
      final int newId = preferredIdTaken ? maxId + 1 : preferredId;
      final String joiningServer = serverLine(newId, self);

      log.info("Joining existing ZK ensemble at {} as server.{}", connectString, newId);
      // Seed our own static config with the ensemble's current members plus ourselves; the
      // actual reconfiguration that makes us a voting member happens in
      // completeJoinExistingEnsemble, once our server is up (see the call site for why).
      return new ZkJoinPlan(
          newId, extractServerLines(currentConfig) + joiningServer + "\n", joiningServer);
    } finally {
      closeQuietly(admin);
    }
  }

  /**
   * Second half of a live join (see {@link #planJoinExistingEnsemble}): asks the ensemble, via
   * dynamic reconfiguration, to add {@code joiningServer} -- our own, already-started server -- as
   * a voting member. Each attempt is made against the config version just read, so a node that
   * joined meanwhile under the same id is detected rather than overwritten. Retries on {@code
   * NewConfigNoQuorum} for up to {@link #ZK_JOIN_CONNECT_TIMEOUT_MS}: the leader only commits a
   * reconfiguration once a quorum of the NEW config is synced with it, and right after starting we
   * may still be mid-sync as a non-voting follower -- which is the whole reason the reconfiguration
   * has to come after our server starts rather than before (growing 1-&gt;2 needs us synced to form
   * a 2-of-2 quorum).
   */
  private void completeJoinExistingEnsemble(List<ZkQuorumPeer> otherPeers, String joiningServer)
      throws Exception {
    final String connectString = connectString(otherPeers);
    final ZooKeeperAdmin admin = connectAdmin(connectString, ZK_JOIN_CONNECT_TIMEOUT_MS);
    if (admin == null) {
      throw new TimeoutException(
          "Could not connect to the ZK ensemble at " + connectString + " to complete joining it");
    }
    try {
      if (testing_beforeReconfigure != null) {
        testing_beforeReconfigure.run();
      }
      final long deadlineNanos =
          System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ZK_JOIN_CONNECT_TIMEOUT_MS);
      while (true) {
        // Re-read the config and reconfigure against its version, so a node that joined since we
        // planned (possibly under the same id) makes this attempt fail with BadVersion rather than
        // have ours silently replace its entry.
        final String current;
        try {
          current = new String(admin.getConfig(false, new Stat()), StandardCharsets.UTF_8);
        } catch (KeeperException.ConnectionLossException
            | KeeperException.RequestTimeoutException e) {
          if (System.nanoTime() >= deadlineNanos) {
            throw e;
          }
          Thread.sleep(250); // the client reconnects to a live member on its own
          continue;
        }
        final String holder = joinIdHolder(current, joiningServer);
        if (holder != null) {
          if (sameServer(holder, joiningServer)) {
            log.info("Joined ZK ensemble at {} as {}", connectString, joiningServer);
            return;
          }
          throw new IllegalStateException(
              "Another node joined the ZooKeeper ensemble as "
                  + holder
                  + " while this node was joining under the same id. Restart this node to join"
                  + " under a free id, and give every node the same zkHost list.");
        }
        if (System.nanoTime() >= deadlineNanos) {
          throw new TimeoutException(
              "Could not join the ZK ensemble at " + connectString + " as " + joiningServer);
        }
        try {
          admin.reconfigure(List.of(joiningServer), null, null, configVersion(current), new Stat());
          log.info("Joined ZK ensemble at {} as {}", connectString, joiningServer);
          return;
        } catch (KeeperException.BadVersionException e) {
          // The config changed under us; check it again.
        } catch (KeeperException.NewConfigNoQuorum
            | KeeperException.ReconfigInProgress
            | KeeperException.ConnectionLossException
            | KeeperException.RequestTimeoutException e) {
          // ReconfigInProgress: another node is joining at the same moment; ours goes next.
          // ConnectionLoss: the reconfig may have committed before the reply was lost, which
          // the next config read shows; leaving now could strand the ensemble without quorum.
          if (System.nanoTime() >= deadlineNanos) {
            throw e;
          }
          if (log.isDebugEnabled()) {
            log.debug(
                "Ensemble at {} not ready to add {} yet ({}), retrying",
                connectString,
                joiningServer,
                e.code());
          }
          Thread.sleep(250);
        }
      }
    } finally {
      closeQuietly(admin);
    }
  }

  /**
   * Waits up to {@link #ZK_JOIN_WAIT_MS} for a running ensemble to appear among {@code otherPeers},
   * for a node that must not seed one itself.
   *
   * @throws TimeoutException if none appears in time
   */
  private ZkJoinPlan awaitEnsembleToJoin(
      List<ZkQuorumPeer> otherPeers, ZkQuorumPeer self, int myId, ZkQuorumPeer seed)
      throws Exception {
    if (log.isInfoEnabled()) {
      log.info(
          "No running ZooKeeper ensemble at {} yet; waiting up to {}ms for one to join"
              + " (only {}:{}, the first host in zkHost, starts a new ensemble)",
          connectString(otherPeers),
          ZK_JOIN_WAIT_MS,
          seed.host(),
          seed.clientPort());
    }
    final long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ZK_JOIN_WAIT_MS);
    while (System.nanoTime() < deadlineNanos) {
      Thread.sleep(1000);
      final ZkJoinPlan plan = planJoinExistingEnsemble(otherPeers, self, myId);
      if (plan != null) {
        return plan;
      }
    }
    throw new TimeoutException(
        "No running ZooKeeper ensemble to join at "
            + connectString(otherPeers)
            + " after "
            + ZK_JOIN_WAIT_MS
            + "ms. Only the first host in zkHost ("
            + seed.host()
            + ":"
            + seed.clientPort()
            + ") starts a new ensemble; start it first, or raise"
            + " solr.zookeeper.server.join.wait.ms.");
  }

  /**
   * Whether a ZooKeeper server runs on any of {@code peers}' client ports, serving or not (e.g. a
   * member waiting for its persisted ensemble). Asks with {@code ruok} rather than just connecting,
   * since some other process may hold the port.
   */
  private static boolean anyPeerRunningZk(List<ZkQuorumPeer> peers) {
    for (ZkQuorumPeer peer : peers) {
      try (Socket socket = new Socket()) {
        socket.connect(
            new InetSocketAddress(peer.host(), peer.clientPort()), (int) ZK_JOIN_PROBE_TIMEOUT_MS);
        socket.setSoTimeout((int) ZK_JOIN_PROBE_TIMEOUT_MS);
        socket.getOutputStream().write("ruok".getBytes(StandardCharsets.UTF_8));
        socket.getOutputStream().flush();
        final byte[] reply = socket.getInputStream().readNBytes(4);
        if ("imok".equals(new String(reply, StandardCharsets.UTF_8))) {
          return true;
        }
      } catch (IOException e) {
        // no ZooKeeper there
      }
    }
    return false;
  }

  /**
   * The {@code server.N=} dynamic-config line for this node ({@code self}) as voting member {@code
   * id}, with its client port bound to {@link #clientBindAddress}.
   */
  private static String serverLine(int id, ZkQuorumPeer self) {
    final String bindAddress = clientBindAddress(self);
    return "server."
        + id
        + "="
        + self.host()
        + ":"
        + self.quorumPort()
        + ":"
        + self.leaderPort()
        + ":participant;"
        + (bindAddress != null ? bindAddress + ":" : "")
        + self.clientPort();
  }

  /**
   * The address this node's embedded ZK client port binds to: {@code solr.zookeeper.embedded.host}
   * if set; else its host in zkHost when that is a loopback name (such as {@code localhost}) or
   * resolves only to this machine's non-loopback addresses; else null (all interfaces). A hostname
   * that resolves to a loopback alias, as {@code /etc/hosts} maps it to 127.0.1.1 on Debian, binds
   * to all interfaces so other machines can still reach it.
   */
  static String clientBindAddress(ZkQuorumPeer self) {
    final String configured = EnvUtils.getProperty("solr.zookeeper.embedded.host");
    if (StrUtils.isNotNullOrEmpty(configured)) {
      return configured;
    }
    final String host = self.host();
    return isLoopbackName(host) || resolvesOnlyToNonLoopbackLocal(host) ? host : null;
  }

  /** The address to reach a client port bound to {@code bindAddress} (null: all interfaces). */
  private static InetAddress probeAddress(String bindAddress) {
    if (bindAddress == null) {
      return InetAddress.getLoopbackAddress();
    }
    try {
      final InetAddress address = InetAddress.getByName(bindAddress);
      return address.isAnyLocalAddress() ? InetAddress.getLoopbackAddress() : address;
    } catch (IOException | SecurityException e) {
      return InetAddress.getLoopbackAddress();
    }
  }

  /** Whether {@code host} is {@code localhost} or a loopback IP literal. */
  static boolean isLoopbackName(String host) {
    if ("localhost".equalsIgnoreCase(host)) {
      return true;
    }
    if (!host.matches("[0-9.]+|[0-9a-fA-F:]*:[0-9a-fA-F:.]*")) {
      return false; // a name, not an IP literal
    }
    try {
      return InetAddress.getByName(host).isLoopbackAddress();
    } catch (IOException | SecurityException e) {
      return false;
    }
  }

  /** Whether every address {@code host} resolves to is a non-loopback address of this machine. */
  static boolean resolvesOnlyToNonLoopbackLocal(String host) {
    try {
      final InetAddress[] addresses = InetAddress.getAllByName(host);
      for (InetAddress address : addresses) {
        if (address.isLoopbackAddress() || NetworkInterface.getByInetAddress(address) == null) {
          return false;
        }
      }
      return addresses.length > 0;
    } catch (IOException | SecurityException e) {
      return false;
    }
  }

  /** Whether {@code host} resolves to an address of this machine. */
  static boolean isLocalHost(String host) {
    try {
      for (InetAddress address : InetAddress.getAllByName(host)) {
        if (address.isLoopbackAddress()
            || address.isAnyLocalAddress()
            || NetworkInterface.getByInetAddress(address) != null) {
          return true;
        }
      }
    } catch (IOException | SecurityException e) {
      // unresolvable, or not allowed to resolve: not ours
    }
    return false;
  }

  /**
   * This node's 1-based position in zkHost: the entry naming {@code advertisedHost} and {@code
   * zkPort}, or else the only entry on {@code zkPort} whose host resolves to this machine. Returns
   * -1 if there is no such entry, or several.
   */
  static int findSelfInZkHost(
      List<String> hosts, List<Integer> ports, String advertisedHost, int zkPort) {
    for (int i = 0; i < hosts.size(); i++) {
      if (ports.get(i) == zkPort && hosts.get(i).equals(advertisedHost)) {
        return i + 1;
      }
    }
    int match = -1;
    for (int i = 0; i < hosts.size(); i++) {
      if (ports.get(i) == zkPort && isLocalHost(hosts.get(i))) {
        if (match != -1) {
          return -1;
        }
        match = i + 1;
      }
    }
    return match;
  }

  /**
   * The ZK ACL provider configured for this node (solr.xml or {@code -DzkACLProvider}), or null if
   * it uses the default, open one.
   */
  static String configuredZkAclProvider(CloudConfig config) {
    String provider = config.getZkACLProviderClass();
    if (StrUtils.isNullOrEmpty(provider)) {
      provider = EnvUtils.getProperty(SolrZkClient.ZK_ACL_PROVIDER_CLASS_NAME_VM_PARAM_NAME);
    }
    if (StrUtils.isNullOrEmpty(provider)
        || provider.equals(DefaultZkACLProvider.class.getName())
        || provider.endsWith("." + DefaultZkACLProvider.class.getSimpleName())
        || provider.equals(DefaultZkACLProvider.class.getSimpleName())) {
      return null;
    }
    return provider;
  }

  /**
   * The {@code server.N=} line in {@code config} that already holds {@code joiningServer}'s id, or
   * null if that id is free.
   */
  static String joinIdHolder(String config, String joiningServer) {
    final String id = joiningServer.substring(0, joiningServer.indexOf('=') + 1);
    return config.lines().filter(line -> line.startsWith(id)).findFirst().orElse(null);
  }

  /** Whether two {@code server.N=} lines name the same id, host and quorum/election ports. */
  static boolean sameServer(String line, String other) {
    final String prefix = line.split(";", 2)[0];
    final String otherPrefix = other.split(";", 2)[0];
    return stripRole(prefix).equals(stripRole(otherPrefix));
  }

  private static String stripRole(String serverPrefix) {
    // "server.N=host:quorumPort:electionPort[:role]"
    final String[] parts = serverPrefix.split(":");
    return parts.length > 3 ? String.join(":", parts[0], parts[1], parts[2]) : serverPrefix;
  }

  /** The {@code version=} (hex) of a ZK dynamic-config string, or -1 if it has none. */
  static long configVersion(String config) {
    return config
        .lines()
        .filter(line -> line.startsWith("version="))
        .mapToLong(line -> Long.parseLong(line.substring("version=".length()).trim(), 16))
        .findFirst()
        .orElse(-1L);
  }

  private static String connectString(List<ZkQuorumPeer> peers) {
    final StringBuilder sb = new StringBuilder();
    for (ZkQuorumPeer peer : peers) {
      if (sb.length() > 0) {
        sb.append(',');
      }
      sb.append(peer.host()).append(':').append(peer.clientPort());
    }
    return sb.toString();
  }

  /**
   * Opens a {@link ZooKeeperAdmin} client to {@code connectString} and waits up to {@code waitMs}
   * for it to connect. Returns {@code null} (with the client closed) if it doesn't connect in time.
   */
  private static ZooKeeperAdmin connectAdmin(String connectString, long waitMs)
      throws IOException, InterruptedException {
    final CountDownLatch connected = new CountDownLatch(1);
    // Bound every request to the same wait, including the close-session request close() sends:
    // by default ZooKeeper waits for it forever, so closing a client that never connected (a
    // probe that found no ensemble) could block startup indefinitely.
    final ZKClientConfig clientConfig = new ZKClientConfig();
    clientConfig.setProperty(ZKClientConfig.ZOOKEEPER_REQUEST_TIMEOUT, String.valueOf(waitMs));
    final ZooKeeperAdmin admin =
        new ZooKeeperAdmin(
            connectString,
            (int) ZK_JOIN_CONNECT_TIMEOUT_MS, // ZK session timeout, once connected
            event -> {
              if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                connected.countDown();
              }
            },
            clientConfig);
    if (connected.await(waitMs, TimeUnit.MILLISECONDS)) {
      return admin;
    }
    closeQuietly(admin);
    return null;
  }

  private static void closeQuietly(ZooKeeperAdmin admin) {
    try {
      admin.close();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  /**
   * Returns the server id {@code self} is already configured under in a ZK dynamic-config string
   * (matched by host/quorumPort/leaderPort), or {@code null} if it isn't a member yet.
   */
  private static Integer findExistingServerId(String config, ZkQuorumPeer self) {
    final String hostAndPorts = self.host() + ":" + self.quorumPort() + ":" + self.leaderPort();
    for (String line : config.split("\n")) {
      if (!line.startsWith("server.")) {
        continue;
      }
      int eq = line.indexOf('=');
      if (eq < 0) {
        continue;
      }
      // rhs is "host:quorumPort:leaderPort[:role];clientPort"
      String hostPortsSection = line.substring(eq + 1).split(";", 2)[0];
      if (hostPortsSection.equals(hostAndPorts)
          || hostPortsSection.startsWith(hostAndPorts + ":")) {
        return Integer.parseInt(line.substring(7, eq));
      }
    }
    return null;
  }

  /** Extracts just the {@code server.N=...} lines from a ZK dynamic-config string. */
  private static String extractServerLines(String config) {
    StringBuilder serverLines = new StringBuilder();
    for (String line : config.split("\n")) {
      if (line.startsWith("server.")) {
        serverLines.append(line).append('\n');
      }
    }
    return serverLines.toString();
  }

  public static void ensureZkMaxCnxnsConfigured() {
    System.getProperties().putIfAbsent(ZK_MAX_CNXNS_PROPERTY, ZK_MAX_CNXNS_DEFAULT);
  }

  public static volatile Predicate<CoreDescriptor> testing_beforeRegisterInZk;

  public void registerInZk(final SolrCore core, boolean background, boolean skipRecovery) {
    if (zkController == null) {
      return;
    }

    CoreDescriptor cd = core.getCoreDescriptor(); // save this here - the core may not have it later
    Runnable r =
        () -> {
          MDCLoggingContext.setCore(core);
          try {
            try {
              if (testing_beforeRegisterInZk != null) {
                boolean didTrigger = testing_beforeRegisterInZk.test(cd);
                if (log.isDebugEnabled()) {
                  log.debug("{} pre-zk hook", (didTrigger ? "Ran" : "Skipped"));
                }
              }
              if (!core.getCoreContainer().isShutDown()) {
                zkController.register(core.getName(), cd, skipRecovery);
              }
            } catch (InterruptedException e) {
              // Restore the interrupted status
              Thread.currentThread().interrupt();
              log.error("Interrupted", e);
            } catch (KeeperException e) {
              log.error("KeeperException registering core {}", core.getName(), e);
            } catch (IllegalStateException ignore) {

            } catch (Exception e) {
              log.error("Exception registering core {}", core.getName(), e);
              try {
                zkController.publish(cd, Replica.State.DOWN);
              } catch (InterruptedException e1) {
                Thread.currentThread().interrupt();
                log.error("Interrupted", e1);
              } catch (Exception e1) {
                log.error("Exception publishing down state for core {}", core.getName(), e1);
              }
            }
          } finally {
            MDCLoggingContext.clear();
          }
        };

    if (background) {
      coreZkRegister.execute(r);
    } else {
      r.run();
    }
  }

  public ZkController getZkController() {
    return zkController;
  }

  public void close() {

    try {
      ExecutorUtil.shutdownAndAwaitTermination(coreZkRegister);
    } finally {
      try {
        if (zkController != null) {
          zkController.close();
        }
      } finally {
        if (zkServerEmbedded != null) {
          try {
            zkServerEmbedded.close();
            // ZooKeeperServerEmbedded.close() is asynchronous: this server's QuorumCnxManager
            // WorkerSender/WorkerReceiver threads may still be running. Wait up to 5s for them
            // (not for other servers' threads sharing this JVM, as in tests).
            final int serverId = zkServerId;
            final Set<String> ownThreads =
                serverId < 0
                    ? Set.of()
                    : Set.of(
                        "WorkerSender[myid=" + serverId + "]",
                        "WorkerReceiver[myid=" + serverId + "]");
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!ownThreads.isEmpty() && System.nanoTime() < deadline) {
              boolean quorumThreadsRunning =
                  Thread.getAllStackTraces().keySet().stream()
                      .anyMatch(t -> ownThreads.contains(t.getName()));
              if (!quorumThreadsRunning) break;
              try {
                Thread.sleep(100);
              } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                break;
              }
            }
            log.info("Closed embedded ZooKeeper server");
          } catch (Exception e) {
            log.error("Error closing embedded ZooKeeper server", e);
          }
        }
      }
      IOUtils.closeQuietly(metricProducer);
    }
  }

  public ExecutorService getCoreZkRegisterExecutorService() {
    return coreZkRegister;
  }

  public SolrMetricProducer getZkMetricsProducer() {
    return this.metricProducer;
  }
}
