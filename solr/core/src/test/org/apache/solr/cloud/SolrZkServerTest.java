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

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Collections;
import java.util.Locale;
import org.apache.solr.SolrTestCase;
import org.apache.solr.util.configuration.ZookeeperSSLConfigurations;
import org.apache.zookeeper.ClientCnxnSocketNetty;
import org.apache.zookeeper.server.NettyServerCnxnFactory;
import org.eclipse.jetty.util.security.Password;
import org.junit.Test;

/** Tests embedded ZooKeeper listener selection and automatic TLS configuration. */
public class SolrZkServerTest extends SolrTestCase {
  private SolrZkServer server(String configuration) throws Exception {
    Path home = createTempDir();
    Path cfg = home.resolve("zoo.cfg");
    Files.writeString(cfg, "tickTime=2000\n" + configuration);
    SolrZkServer server = new SolrZkServer(true, null, home.resolve("data"), home.toString(), 8983);
    server.parseConfig();
    // TLS settings are applied in memory only; the zoo.cfg on disk is left untouched.
    assertEquals("tickTime=2000\n" + configuration, Files.readString(cfg));
    return server;
  }

  private void enableHttps() throws Exception {
    enableHttps("PKCS12");
  }

  /** Enables HTTPS with the test keystore, stored as {@code storeType}, as key and trust store. */
  private void enableHttps(String storeType) throws Exception {
    KeyStore keyStore = KeyStore.getInstance("JKS");
    try (var in = getClass().getResourceAsStream("/SSLTestConfig.testing.keystore")) {
      keyStore.load(in, "secret".toCharArray());
    }
    KeyStore converted = KeyStore.getInstance(storeType);
    converted.load(null, null);
    for (String alias : Collections.list(keyStore.aliases())) {
      converted.setEntry(
          alias,
          keyStore.getEntry(alias, new KeyStore.PasswordProtection("secret".toCharArray())),
          new KeyStore.PasswordProtection("secret".toCharArray()));
    }
    Path store = createTempDir().resolve("keystore." + storeType.toLowerCase(Locale.ROOT));
    try (var out = Files.newOutputStream(store)) {
      converted.store(out, "secret".toCharArray());
    }
    System.setProperty("solr.jetty.https.port", "8983");
    System.setProperty("solr.jetty.keystore", store.toString());
    System.setProperty("solr.jetty.keystore.type", storeType);
    System.setProperty("solr.jetty.keystore.password", "secret");
    System.setProperty("solr.jetty.truststore", store.toString());
    System.setProperty("solr.jetty.truststore.type", storeType);
    System.setProperty("solr.jetty.truststore.password", "secret");
  }

  @Test
  public void testPlaintextDefault() throws Exception {
    SolrZkServer server = server("");
    assertEquals("127.0.0.1:9983", server.getClientString());
    assertNull(server.zkProps.getSecureClientPortAddress());
  }

  @Test
  public void testHttpsAutomaticallyUsesTls() throws Exception {
    enableHttps();
    SolrZkServer server = server("");
    assertNull(server.zkProps.getClientPortAddress());
    assertEquals(9983, server.zkProps.getSecureClientPortAddress().getPort());
    assertEquals("127.0.0.1:9983", server.getClientString());
    assertEquals("none", System.getProperty("zookeeper.ssl.clientAuth"));
    assertEquals("secret", System.getProperty("zookeeper.ssl.keyStore.password"));
  }

  @Test
  public void testHttpsUsesPkcs12StoresByDefault() throws Exception {
    enableHttps();
    server("");
    assertEquals("PKCS12", System.getProperty("zookeeper.ssl.keyStore.type"));
    assertEquals("PKCS12", System.getProperty("zookeeper.ssl.trustStore.type"));
  }

  /** JKS is a legacy store type whose support may be removed; it still works for now. */
  @Test
  public void testHttpsWithLegacyJksStores() throws Exception {
    enableHttps("JKS");
    SolrZkServer server = server("");
    assertEquals(9983, server.zkProps.getSecureClientPortAddress().getPort());
    assertEquals("JKS", System.getProperty("zookeeper.ssl.keyStore.type"));
    assertEquals("JKS", System.getProperty("zookeeper.ssl.trustStore.type"));
    assertEquals(
        System.getProperty("solr.jetty.keystore"),
        System.getProperty("zookeeper.ssl.keyStore.location"));
  }

  @Test
  public void testHttpsUpgradesExistingClientPort() throws Exception {
    enableHttps();
    SolrZkServer server = server("clientPort=2181\n");
    assertNull(server.zkProps.getClientPortAddress());
    assertEquals("127.0.0.1:2181", server.getClientString());
  }

  @Test
  public void testSecureClientSelectsSecurePortWhenBothExist() throws Exception {
    System.setProperty("zookeeper.client.secure", "true");
    SolrZkServer server = server("clientPort=2181\nsecureClientPort=2281\n");
    assertEquals("127.0.0.1:2281", server.getClientString());
  }

  @Test
  public void testPlaintextClientSelectsPlaintextPortWhenBothExist() throws Exception {
    SolrZkServer server = server("clientPort=2181\nsecureClientPort=2281\n");
    assertEquals("127.0.0.1:2181", server.getClientString());
  }

  @Test
  public void testSecureOnlyConfiguration() throws Exception {
    SolrZkServer server = server("secureClientPort=2281\n");
    assertNull(server.zkProps.getClientPortAddress());
    assertEquals("127.0.0.1:2281", server.getClientString());
  }

  @Test
  public void testHttpsOverwritesZooKeeperTlsSettings() throws Exception {
    enableHttps();
    System.setProperty("solr.ssl.check.peer.name.enabled", "false");
    SolrZkServer server =
        server(
            "secureClientPort=2281\n"
                + "ssl.clientAuth=need\n"
                + "ssl.hostnameVerification=true\n"
                + "serverCnxnFactory=org.apache.zookeeper.server.NIOServerCnxnFactory\n");
    assertEquals("127.0.0.1:2281", server.getClientString());
    assertEquals("none", System.getProperty("zookeeper.ssl.clientAuth"));
    assertEquals("false", System.getProperty("zookeeper.ssl.hostnameVerification"));
    assertEquals(
        NettyServerCnxnFactory.class.getName(), System.getProperty("zookeeper.serverCnxnFactory"));
  }

  @Test
  public void testHttpsDecodesJettyObfuscatedPasswords() throws Exception {
    enableHttps();
    System.setProperty("solr.jetty.keystore.password", Password.obfuscate("secret"));
    server("");
    assertEquals("secret", System.getProperty("zookeeper.ssl.keyStore.password"));
  }

  @Test
  public void testEmbeddedClientUsesServerTlsSettings() throws Exception {
    // Client setup runs first, at startup; the embedded server's settings must replace its stores.
    System.setProperty("zookeeper.client.secure", "true");
    System.setProperty("javax.net.ssl.keyStore", "/client/keystore.p12");
    System.setProperty("javax.net.ssl.trustStore", "/client/truststore.p12");
    ZookeeperSSLConfigurations.initClient();
    enableHttps();
    server("");
    assertEquals("true", System.getProperty("zookeeper.client.secure"));
    assertEquals(
        ClientCnxnSocketNetty.class.getName(), System.getProperty("zookeeper.clientCnxnSocket"));
    assertEquals(
        System.getProperty("solr.jetty.keystore"),
        System.getProperty("zookeeper.ssl.keyStore.location"));
    assertEquals(
        System.getProperty("solr.jetty.truststore"),
        System.getProperty("zookeeper.ssl.trustStore.location"));
  }

  @Test
  public void testSecureListenerBindsToEmbeddedHost() throws Exception {
    SolrZkServer server = server("secureClientPort=2281\nsecureClientPortAddress=0.0.0.0\n");
    assertTrue(server.zkProps.getSecureClientPortAddress().getAddress().isLoopbackAddress());

    System.setProperty("solr.zookeeper.embedded.host", "0.0.0.0");
    server = server("secureClientPort=2281\n");
    assertTrue(server.zkProps.getSecureClientPortAddress().getAddress().isAnyLocalAddress());
  }

  @Test
  public void testHttpsSelectsSecurePortWhenBothExist() throws Exception {
    enableHttps();
    SolrZkServer server = server("clientPort=2181\nsecureClientPort=2281\n");
    assertNotNull(server.zkProps.getClientPortAddress());
    assertEquals("127.0.0.1:2281", server.getClientString());
  }
}
