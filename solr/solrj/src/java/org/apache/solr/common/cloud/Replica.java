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
package org.apache.solr.common.cloud;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.params.CollectionAdminParams;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class Replica extends ZkNodeProps implements MapWriter {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * The replica's state. In general, if the node the replica is hosted on is not under {@code
   * /live_nodes} in ZK, the replica's state should be discarded.
   */
  public enum State {

    /**
     * The replica is ready to receive updates and queries.
     *
     * <p><b>NOTE</b>: when the node the replica is hosted on crashes, the replica's state may
     * remain ACTIVE in ZK. To determine if the replica is truly active, you must also verify that
     * its {@link Replica#getNodeName() node} is under {@code /live_nodes} in ZK (or use {@link
     * ClusterState#liveNodesContain(String)}).
     */
    ACTIVE("A"),

    /**
     * The first state before {@link State#RECOVERING}. A node in this state should be actively
     * trying to move to {@link State#RECOVERING}.
     *
     * <p><b>NOTE</b>: a replica's state may appear DOWN in ZK also when the node it's hosted on
     * gracefully shuts down. This is a "best effort" though, and should not be relied on.
     */
    DOWN("D"),

    /**
     * The node is recovering from the leader. This might involve peer-sync, full replication or
     * finding out things are already in sync.
     */
    RECOVERING("R"),

    /**
     * Recovery attempts has not worked, something is not right.
     *
     * <p><b>NOTE</b>: This state doesn't matter if the node is not part of {@code /live_nodes} in
     * ZK; in that case the node is not part of the cluster, and it's state should be discarded.
     */
    RECOVERY_FAILED("F");

    /**
     * short name for a state. Used to encode this in the state node see {@link
     * PerReplicaStates.State}
     */
    public final String shortName;

    public final String longName;

    State(String c) {
      this.shortName = c;
      this.longName = super.toString().toLowerCase(Locale.ROOT);
    }

    @Override
    public String toString() {
      return longName;
    }

    /** Converts the state string to a State instance. */
    public static State getState(String stateStr) {
      return stateStr == null ? null : State.valueOf(stateStr.toUpperCase(Locale.ROOT));
    }
  }

  public enum Type {
    /**
     * Writes updates to transaction log and indexes locally. Replicas of type {@link Type#NRT}
     * support NRT (soft commits) and RTG. Any {@link Type#NRT} replica can become a leader. A shard
     * leader will forward updates to all active {@link Type#NRT} and {@link Type#TLOG} replicas.
     */
    NRT(true, true, false, CollectionAdminParams.NRT_REPLICAS),
    /**
     * Writes to transaction log, but not to index, uses replication. Any {@link Type#TLOG} replica
     * can become leader (by first applying all local transaction log elements). If a replica is of
     * type {@link Type#TLOG} but is also the leader, it will behave as a {@link Type#NRT}. A shard
     * leader will forward updates to all active {@link Type#NRT} and {@link Type#TLOG} replicas.
     */
    TLOG(true, true, true, CollectionAdminParams.TLOG_REPLICAS),
    /**
     * Does not index or writes to transaction log. Just replicates from {@link Type#NRT} or {@link
     * Type#TLOG} replicas. {@link Type#PULL} replicas can’t become shard leaders (i.e., if there
     * are only pull replicas in the collection at some point, updates will fail same as if there is
     * no leaders, queries continue to work), so they don’t even participate in elections.
     */
    PULL(false, false, true, CollectionAdminParams.PULL_REPLICAS);

    /** Whether replicas of this type join the leader election and can be elected. */
    public final boolean leaderEligible;

    /**
     * Whether replicas of this type require a transaction log. A transaction log will be created
     * only if this is {@code true}.
     */
    public final boolean requireTransactionLog;

    /**
     * Whether replicas of this type continuously replicate from the leader, if they are not
     * themselves the leader.
     */
    public final boolean replicateFromLeader;

    /** Name of the property in messages that contains the number of replicas of this type. */
    public final String numReplicasPropertyName;

    Type(
        boolean leaderEligible,
        boolean requireTransactionLog,
        boolean replicateFromLeader,
        String numReplicasPropertyName) {
      this.leaderEligible = leaderEligible;
      this.requireTransactionLog = requireTransactionLog;
      this.replicateFromLeader = replicateFromLeader;
      this.numReplicasPropertyName = numReplicasPropertyName;
    }

    /**
     * Whether a replica of this type can serve RealTimeGet (RTG), i.e. the latest data including
     * uncommitted updates. That is an {@link #NRT} replica or the shard leader.
     */
    public boolean isRtgCapable(boolean isLeader) {
      return this == NRT || isLeader;
    }

    public static Type get(String name) {
      return StrUtils.isNullOrEmpty(name) ? NRT : Type.valueOf(name.toUpperCase(Locale.ROOT));
    }

    /**
     * Returns a default replica type. It is most notably used by the replica factor, which maps
     * onto this replica type. This replica type needs to be leader-eligible.
     */
    public static Type defaultType() {
      return NRT;
    }
  }

  // immutable
  public final String name; // coreNode name
  public final String node;
  public final String core;
  public final Type type;
  public final String shard, collection;
  private final State state;
  private String baseUrl, coreUrl; // Derived values
  private AtomicReference<PerReplicaStates> perReplicaStatesRef;

  void setPerReplicaStatesRef(AtomicReference<PerReplicaStates> perReplicaStatesRef) {
    this.perReplicaStatesRef = perReplicaStatesRef;
  }

  public Replica(String name, Map<String, Object> map, String collection, String shard) {
    super(new HashMap<>());
    propMap.putAll(map);
    this.collection = collection;
    this.shard = shard;
    this.name = name;
    this.node = (String) propMap.get(ReplicaStateProps.NODE_NAME);
    this.core = (String) propMap.get(ReplicaStateProps.CORE_NAME);
    this.type = Type.get((String) propMap.get(ReplicaStateProps.TYPE));
    // default to ACTIVE
    this.state =
        State.getState(
            String.valueOf(propMap.getOrDefault(ReplicaStateProps.STATE, State.ACTIVE.toString())));
    validate();
  }

  // clone constructor
  public Replica(
      String name,
      String node,
      String collection,
      String shard,
      String core,
      State state,
      Type type,
      Map<String, Object> props) {
    super(new HashMap<>());
    this.name = name;
    this.node = node;
    this.state = state;
    this.type = type;
    this.collection = collection;
    this.shard = shard;
    this.core = core;
    if (props != null) {
      this.propMap.putAll(props);
    }
    validate();
  }

  /**
   * This constructor uses a map with one key (coreNode name) and a value that is a map containing
   * all replica properties.
   *
   * @param nestedMap nested map containing replica properties
   */
  @SuppressWarnings("unchecked")
  public Replica(Map<String, Object> nestedMap) {
    this.name = nestedMap.keySet().iterator().next();
    Map<String, Object> details = (Map<String, Object>) nestedMap.get(name);
    Objects.requireNonNull(details);
    details = Utils.getDeepCopy(details, 4);
    this.collection = String.valueOf(details.get("collection"));
    this.shard = String.valueOf(details.get("shard"));
    this.core = String.valueOf(details.get("core"));
    this.node = String.valueOf(details.get("node_name"));

    this.propMap.putAll(details);
    type =
        Replica.Type.valueOf(String.valueOf(propMap.getOrDefault(ReplicaStateProps.TYPE, "NRT")));
    state = State.getState(String.valueOf(propMap.getOrDefault(ReplicaStateProps.STATE, "active")));
    validate();
  }

  private final void validate() {
    Objects.requireNonNull(this.name, "'name' must not be null");
    Objects.requireNonNull(this.core, "'core' must not be null");
    Objects.requireNonNull(this.collection, "'collection' must not be null");
    Objects.requireNonNull(this.shard, "'shard' must not be null");
    Objects.requireNonNull(this.type, "'type' must not be null");
    if (perReplicaStatesRef == null) { // PRS collection
      Objects.requireNonNull(this.state, "'state' must not be null");
    }
    Objects.requireNonNull(this.node, "'node' must not be null");

    baseUrl = (String) propMap.get(ReplicaStateProps.BASE_URL);
    Objects.requireNonNull(baseUrl, "'base_url' must not be null");
    coreUrl = ZkCoreNodeProps.getCoreUrl(baseUrl, core);

    // make sure all declared props are in the propMap
    propMap.put(ReplicaStateProps.NODE_NAME, node);
    propMap.put(ReplicaStateProps.CORE_NAME, core);
    propMap.put(ReplicaStateProps.TYPE, type.toString());
    if (perReplicaStatesRef == null) { // PRS collection
      propMap.put(ReplicaStateProps.STATE, state.toString());
    }
  }

  public String getCollection() {
    return collection;
  }

  public String getShard() {
    return shard;
  }

  @Override
  public Map<String, Object> getProperties() {
    return super.getProperties();
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) return true;
    if (!(o instanceof Replica other)) return false;
    if (!super.equals(o)) return false;

    return name.equals(other.name);
  }

  @Override
  public int hashCode() {
    return Objects.hash(name);
  }

  /**
   * The replica's name in cluster state, unique within its collection, e.g. {@code core_node3}.
   * Also known as coreNodeName. Not to be confused with {@link #getCoreName()}.
   */
  public String getName() {
    return name;
  }

  public String getCoreUrl() {
    return coreUrl;
  }

  public String getBaseUrl() {
    return baseUrl;
  }

  /**
   * The SolrCore name, unique within its node, e.g. {@code techproducts_shard1_replica_n1}. Not to
   * be confused with {@link #getName()}.
   */
  public String getCoreName() {
    return core;
  }

  /** The name of the node this replica resides on */
  public String getNodeName() {
    return node;
  }

  /** Returns the {@link State} of this replica. */
  public State getState() {
    if (perReplicaStatesRef != null) {
      PerReplicaStates.State s = perReplicaStatesRef.get().get(name);
      if (s != null) {
        return s.state;
      } else {
        return State.DOWN;
      }
    }
    return state;
  }

  public boolean isActive(Set<String> liveNodes) {
    return this.node != null && liveNodes.contains(this.node) && getState() == State.ACTIVE;
  }

  public Type getType() {
    return this.type;
  }

  public boolean isLeader() {
    if (perReplicaStatesRef != null) {
      PerReplicaStates.State st = perReplicaStatesRef.get().get(name);
      return st == null ? false : st.isLeader;
    }
    return getBool(ReplicaStateProps.LEADER, false);
  }

  public Object get(String key, Object defValue) {
    Object o = get(key);
    if (o != null) {
      return o;
    } else {
      return defValue;
    }
  }

  public String getProperty(String propertyName) {
    final String propertyKey;
    if (!propertyName.startsWith(ReplicaStateProps.PROPERTY_PREFIX)) {
      propertyKey = ReplicaStateProps.PROPERTY_PREFIX + propertyName;
    } else {
      propertyKey = propertyName;
    }
    final String propertyValue = getStr(propertyKey);
    return propertyValue;
  }

  public Replica copyWith(PerReplicaStates.State state) {
    log.debug("A replica is updated with new PRS state : {}", state);
    Map<String, Object> props = new LinkedHashMap<>(propMap);
    if (state == null) {
      props.put(ReplicaStateProps.STATE, State.DOWN.toString());
      props.remove(ReplicaStateProps.LEADER);
    } else {
      props.put(ReplicaStateProps.STATE, state.state.toString());
      if (state.isLeader) props.put(ReplicaStateProps.LEADER, "true");
    }
    Replica r = new Replica(name, props, collection, shard);
    return r;
  }

  public Replica copyWith(State state) {
    Map<String, Object> newProps = new LinkedHashMap<>(propMap);
    newProps.put(ReplicaStateProps.STATE, state.toString());
    return new Replica(name, newProps, collection, shard);
  }

  public PerReplicaStates.State getReplicaState() {
    if (perReplicaStatesRef != null) {
      return perReplicaStatesRef.get().get(name);
    }
    return null;
  }

  @Override
  public Object clone() {
    return new Replica(name, node, collection, shard, core, getState(), type, propMap);
  }

  private static final Map<String, State> STATES = new HashMap<>();

  static {
    STATES.put(Replica.State.ACTIVE.shortName, Replica.State.ACTIVE);
    STATES.put(Replica.State.DOWN.shortName, Replica.State.DOWN);
    STATES.put(Replica.State.RECOVERING.shortName, Replica.State.RECOVERING);
    STATES.put(Replica.State.RECOVERY_FAILED.shortName, Replica.State.RECOVERY_FAILED);
  }

  public static State getState(String shortName) {
    return STATES.get(shortName);
  }

  @Override
  public void writeMap(MapWriter.EntryWriter ew) throws IOException {
    ew.putIfNotNull(ReplicaStateProps.CORE_NAME, core)
        .putIfNotNull(ReplicaStateProps.NODE_NAME, node)
        .putIfNotNull(ReplicaStateProps.TYPE, type.toString())
        .putIfNotNull(
            ReplicaStateProps.STATE,
            () -> perReplicaStatesRef == null ? getState().toString() : null)
        .putIfNotNull(
            ReplicaStateProps.LEADER,
            () -> perReplicaStatesRef != null || !isLeader() ? null : "true")
        .putIfNotNull(
            ReplicaStateProps.FORCE_SET_STATE, propMap.get(ReplicaStateProps.FORCE_SET_STATE))
        .putIfNotNull(ReplicaStateProps.BASE_URL, propMap.get(ReplicaStateProps.BASE_URL));
    for (Map.Entry<String, Object> e : propMap.entrySet()) {
      if (!ReplicaStateProps.WELL_KNOWN_PROPS.contains(e.getKey())) {
        ew.putIfNotNull(e.getKey(), e.getValue());
      }
    }
  }

  @Override
  public String toString() {
    return name
        + ':'
        + Utils.toJSONString(propMap); // small enough, keep it on one line (i.e. no indent)
  }

  /** JSON properties related to a replica's state. */
  public interface ReplicaStateProps {
    String COLLECTION = "collection";
    String SHARD_ID = "shard";
    String REPLICA_ID = "replica";
    String LEADER = "leader";
    String STATE = "state";
    String CORE_NAME = "core";
    String CORE_NODE_NAME = "core_node_name";
    String TYPE = "type";
    String NODE_NAME = "node_name";
    String BASE_URL = "base_url";
    String PROPERTY_PREFIX = "property.";
    String FORCE_SET_STATE = "force_set_state";
    Set<String> WELL_KNOWN_PROPS =
        Set.of(
            LEADER, STATE, CORE_NAME, CORE_NODE_NAME, TYPE, NODE_NAME, BASE_URL, FORCE_SET_STATE);
  }

  public ZkNodeProps toFullProps() {
    return new ZkNodeProps()
        .plus(propMap)
        .plus(ReplicaStateProps.COLLECTION, getCollection())
        .plus(ReplicaStateProps.SHARD_ID, getShard())
        .plus(ReplicaStateProps.REPLICA_ID, getName());
  }
}
