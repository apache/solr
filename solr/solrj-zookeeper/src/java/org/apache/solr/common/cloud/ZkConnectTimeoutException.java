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

import java.util.Locale;
import java.util.concurrent.TimeoutException;

/**
 * Thrown (wrapped in a {@link org.apache.solr.common.SolrException}) when {@link SolrZkClient}
 * cannot connect to ZooKeeper within its connection timeout. Carries a hint when mismatched TLS
 * settings explain the failure.
 */
public class ZkConnectTimeoutException extends TimeoutException {
  private final String timeout;
  private final String hint;

  public ZkConnectTimeoutException(long timeoutMs, String hint) {
    this(
        String.format(
            Locale.ROOT, "Timeout while waiting for Zookeeper Client to connect: %d ms", timeoutMs),
        hint);
  }

  private ZkConnectTimeoutException(String timeout, String hint) {
    super(hint == null ? timeout : timeout + ". " + hint);
    this.timeout = timeout;
    this.hint = hint;
  }

  /** The timeout alone, without the hint. */
  public String getTimeout() {
    return timeout;
  }

  /** What explains the timeout, such as a TLS mismatch, or {@code null} if nothing is known. */
  public String getHint() {
    return hint;
  }
}
