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

package org.apache.solr.cloud;

import static org.apache.solr.cloud.ThreadBoundLock.TIMEOUT_MS;
import static org.apache.solr.cloud.ThreadBoundLock.awaitAcquired;

import java.util.IdentityHashMap;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.cloud.SolrZkClient;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

/**
 * Shared ZooKeeper setup and thread-bound lock helpers for the lock tests. One ZooKeeper server is
 * started per class, and each test gets its own {@link #lockRoot}.
 */
public abstract class ApiLockingTestBase extends SolrTestCaseJ4 {

  private static ZkTestServer server;
  protected static SolrZkClient zkClient;

  private final IdentityHashMap<Object, ThreadBoundLock> boundLocks = new IdentityHashMap<>();
  protected String lockRoot;

  @BeforeClass
  public static void startZk() throws Exception {
    server = new ZkTestServer(createTempDir("zkData"));
    server.run();
    zkClient =
        new SolrZkClient.Builder()
            .withUrl(server.getZkHost())
            .withTimeout(TIMEOUT_MS, TimeUnit.MILLISECONDS)
            .build();
  }

  @AfterClass
  public static void stopZk() throws Exception {
    zkClient.close();
    server.shutdown();
  }

  @Before
  public void setLockRoot() {
    lockRoot = "/" + getTestName();
  }

  @After
  public void closeBoundLocks() {
    boundLocks.values().forEach(ThreadBoundLock::close);
  }

  protected static boolean isContainer(String path) {
    return server.getZKDatabase().getDataTree().getContainers().contains(path);
  }

  protected ThreadBoundLock bound(DistributedLock lock) {
    return boundLocks.computeIfAbsent(
        lock, l -> new ThreadBoundLock(lock::waitUntilAcquired, lock::release));
  }

  protected ThreadBoundLock bound(DistributedMultiLock lock) {
    return boundLocks.computeIfAbsent(
        lock, l -> new ThreadBoundLock(lock::waitUntilAcquired, lock::release));
  }

  protected void assertAcquired(String message, DistributedMultiLock lock) throws Exception {
    awaitAcquired(message, bound(lock).acquire());
  }

  protected void release(DistributedMultiLock lock) throws Exception {
    bound(lock).release();
  }
}
