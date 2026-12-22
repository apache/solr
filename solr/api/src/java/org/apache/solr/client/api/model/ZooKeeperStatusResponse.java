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
package org.apache.solr.client.api.model;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Response of {@link org.apache.solr.client.api.endpoint.ZooKeeperStatusApi#getZooKeeperStatus()}.
 *
 * <p>The corresponding v1 API nests these fields under {@code zkStatus} and reports {@link #health}
 * as {@code status} and {@link #problems} as {@code errors}.
 */
public class ZooKeeperStatusResponse extends SolrJerseyResponse {

  /** The ZooKeeper connection string Solr was configured with. */
  @JsonProperty public String zkHost;

  /** The number of ZooKeeper servers Solr checked. */
  @JsonProperty public Integer ensembleSize;

  /** "standalone" or "ensemble"; absent when the servers' modes could not be determined. */
  @JsonProperty public String mode;

  /** Whether the server list came from ZooKeeper's dynamic reconfiguration config. */
  @JsonProperty public Boolean dynamicReconfig;

  /** Overall health of the ensemble: "green", "yellow" or "red". */
  @JsonProperty public String health;

  /**
   * Problems found with the ensemble; absent when there are none. Unlike {@link #error}, these do
   * not mean the request failed.
   */
  @JsonProperty public List<String> problems;

  /** One entry per ZooKeeper server checked. */
  @JsonProperty public List<ZooKeeperServerStatus> details;

  /**
   * Status of a single ZooKeeper server. Besides the fields below, each entry carries the key/value
   * pairs the server reported for its 'mntr' and 'conf' commands (e.g. {@code zk_server_state},
   * {@code zk_version}, {@code clientPort}), which vary by ZooKeeper version.
   */
  public static class ZooKeeperServerStatus {
    /** host:port of the ZooKeeper server's client port. */
    @JsonProperty public String host;

    /** Whether the server answered 'ruok' with 'imok'. */
    @JsonProperty public Boolean ok;

    /** The server's role from the dynamic reconfiguration config, e.g. "participant". */
    @JsonProperty public String role;

    private Map<String, Object> unknownFields = new HashMap<>();

    @JsonAnyGetter
    public Map<String, Object> unknownProperties() {
      return unknownFields;
    }

    @JsonAnySetter
    public void setUnknownProperty(String field, Object value) {
      unknownFields.put(field, value);
    }
  }
}
