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

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.annotation.ElementType;
import java.lang.annotation.Inherited;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.invoke.MethodHandles;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Random;
import org.apache.solr.SolrTestCase;
import org.apache.solr.util.configuration.ZookeeperSSLConfigurations;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.server.NettyServerCnxnFactory;
import org.apache.zookeeper.server.ServerCnxnFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Randomly runs a test class's {@link ZkTestServer} and its ZooKeeper clients over TLS, the way a
 * Solr node with {@code -Dzookeeper.client.secure=true} talks to a TLS-only ZooKeeper.
 *
 * <p>Set {@code tests.zk.tls} to {@code true} or {@code false} to force it; leave it unset to
 * randomize. Classes annotated with {@link SuppressZkTls} always use plaintext.
 */
public final class ZkTestTls {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /** Forces ZooKeeper TLS on or off for all test classes; randomized when unset. */
  public static final String TESTS_ZK_TLS = "tests.zk.tls";

  /** Records the decision for the running test class. */
  private static final String ENABLED = "solr.tests.zk.tls.enabled";

  /** The test keystore covers {@code 127.0.0.1}, the address test clusters use for ZooKeeper. */
  private static final String KEYSTORE_RESOURCE = "SSLTestConfig.testing.keystore";

  private static final String KEYSTORE_PASSWORD = "secret";

  /** Keeps a test class's ZooKeeper and its clients on plaintext. */
  @Inherited
  @Retention(RetentionPolicy.RUNTIME)
  @Target(ElementType.TYPE)
  public @interface SuppressZkTls {
    /** Point to a JIRA entry. */
    String bugUrl() default "None";
  }

  private ZkTestTls() {}

  /** Whether the running test class uses ZooKeeper over TLS. */
  public static boolean isEnabled() {
    return Boolean.getBoolean(ENABLED);
  }

  /**
   * Decides whether {@code testClass} uses ZooKeeper over TLS and, if so, configures this JVM's
   * ZooKeeper clients for it. Call it during class setup, before any ZooKeeper server or client
   * starts; the system properties it sets are restored after the class.
   */
  public static void randomize(Random random, Class<?> testClass) {
    if (testClass.isAnnotationPresent(SuppressZkTls.class)) {
      return;
    }
    String forced = System.getProperty(TESTS_ZK_TLS);
    boolean enabled = forced == null ? random.nextInt(4) == 0 : Boolean.parseBoolean(forced);
    if (enabled) {
      enable();
    }
  }

  private static void enable() {
    Path store = SolrTestCase.createTempDir("zk-tls").resolve("keystore.jks");
    try (InputStream in = ZkTestTls.class.getClassLoader().getResourceAsStream(KEYSTORE_RESOURCE)) {
      Files.copy(in, store);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    for (String kind : new String[] {"keyStore", "trustStore"}) {
      System.setProperty("javax.net.ssl." + kind, store.toString());
      System.setProperty("javax.net.ssl." + kind + "Type", "JKS");
      System.setProperty("javax.net.ssl." + kind + "Password", KEYSTORE_PASSWORD);
    }
    System.setProperty(ZKClientConfig.SECURE_CLIENT, "true");
    System.setProperty(
        ServerCnxnFactory.ZOOKEEPER_SERVER_CNXN_FACTORY, NettyServerCnxnFactory.class.getName());
    // Like Solr's embedded ZooKeeper, the test server does not ask clients for certificates.
    System.setProperty("zookeeper.ssl.clientAuth", "none");
    // Derive the ZooKeeper client TLS settings the way a Solr node does at startup.
    ZookeeperSSLConfigurations.initClient();
    System.setProperty(ENABLED, "true");
    log.info("Using ZooKeeper over TLS for this test class (randomized; see {})", TESTS_ZK_TLS);
  }
}
