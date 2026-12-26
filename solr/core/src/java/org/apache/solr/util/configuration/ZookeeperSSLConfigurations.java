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
package org.apache.solr.util.configuration;

import java.security.KeyStore;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.solr.client.solrj.impl.SolrHttpConstants;
import org.apache.solr.common.util.EnvUtils;
import org.apache.zookeeper.ClientCnxnSocketNetty;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.server.NettyServerCnxnFactory;
import org.eclipse.jetty.util.security.Password;

/**
 * Derives ZooKeeper TLS settings from Solr's SSL settings. Solr owns these settings: it overwrites
 * any {@code ssl.*} values in {@code zoo.cfg} and any {@code zookeeper.ssl.*} system properties.
 *
 * <p>ZooKeeper's server and client both read their TLS settings from {@code zookeeper.ssl.*} system
 * properties, so within one JVM they share a single set.
 */
public final class ZookeeperSSLConfigurations {
  private ZookeeperSSLConfigurations() {}

  /**
   * Configures an embedded server's TLS listener without changing its configuration file. Unless
   * {@code secureClientPort} is already set, the plaintext {@code clientPort} becomes the secure
   * one. ZooKeeper publishes these settings as {@code zookeeper.}-prefixed system properties when
   * it parses them, which the server and this node's client then read.
   *
   * <p>Only client connections are secured. TODO SOLR-18094: an embedded ensemble also needs quorum
   * TLS ({@code sslQuorum=true}, {@code ssl.quorum.*} from the same stores, and {@code
   * ssl.quorum.hostnameVerification} from {@code SOLR_SSL_CHECK_PEER_NAME}), derived here.
   */
  public static void configureServer(Properties props) {
    String clientPort = props.getProperty("clientPort");
    if (props.getProperty("secureClientPort") == null && clientPort != null) {
      props.setProperty("secureClientPort", clientPort);
      props.remove("clientPort");
      props.remove("clientPortAddress");
    }
    SSLConfigurations ssl = SSLConfigurationsFactory.current();
    // TODO: these defaults mirror jetty-ssl.xml, whose default store path ends in ".jks" although
    //  the default type is PKCS12 (JKS is legacy). Rename to ".p12" there and here together.
    Map<String, String> settings =
        tlsSettings(
            EnvUtils.getProperty("solr.jetty.keystore", "./etc/solr-ssl.keystore.jks"),
            EnvUtils.getProperty("solr.jetty.keystore.type", "PKCS12"),
            ssl.getKeyStorePassword(),
            EnvUtils.getProperty("solr.jetty.truststore", "./etc/solr-ssl.keystore.jks"),
            EnvUtils.getProperty("solr.jetty.truststore.type", "PKCS12"),
            ssl.getTrustStorePassword());
    settings.put("serverCnxnFactory", NettyServerCnxnFactory.class.getName());
    settings.put("ssl.clientAuth", "none");
    settings.forEach(
        (key, value) -> {
          if (value == null) {
            props.remove(key);
            System.clearProperty("zookeeper." + key);
          } else {
            props.setProperty(key, value);
          }
        });
  }

  /**
   * Enables TLS for this node's client to the embedded server, using the TLS settings the server
   * already published.
   */
  public static void configureEmbeddedClient() {
    System.setProperty(ZKClientConfig.SECURE_CLIENT, "true");
    System.setProperty(
        ZKClientConfig.ZOOKEEPER_CLIENT_CNXN_SOCKET, ClientCnxnSocketNetty.class.getName());
  }

  /**
   * Prepares this process's ZooKeeper clients: resolves Solr's outbound SSL settings and, when
   * {@code zookeeper.client.secure} is set, derives the ZooKeeper client TLS settings from them.
   * Call it once, before any ZooKeeper client is created. On a node running the embedded server,
   * the server's own settings replace these when it starts.
   */
  public static void initClient() {
    initClient(SSLConfigurationsFactory.current());
  }

  static void initClient(SSLConfigurations ssl) {
    ssl.init();
    configureClient();
  }

  /**
   * When {@code zookeeper.client.secure} is set, configures the ZooKeeper client's TLS settings
   * from the {@code javax.net.ssl.*} client settings.
   */
  private static void configureClient() {
    if (!EnvUtils.getPropertyAsBool(ZKClientConfig.SECURE_CLIENT, false)) {
      return;
    }
    Map<String, String> settings =
        tlsSettings(
            EnvUtils.getProperty("javax.net.ssl.keyStore"),
            EnvUtils.getProperty("javax.net.ssl.keyStoreType", KeyStore.getDefaultType()),
            EnvUtils.getProperty("javax.net.ssl.keyStorePassword"),
            EnvUtils.getProperty("javax.net.ssl.trustStore"),
            EnvUtils.getProperty("javax.net.ssl.trustStoreType", KeyStore.getDefaultType()),
            EnvUtils.getProperty("javax.net.ssl.trustStorePassword"));
    settings.put("clientCnxnSocket", ClientCnxnSocketNetty.class.getName());
    settings.forEach(
        (key, value) -> {
          if (value == null) {
            System.clearProperty("zookeeper." + key);
          } else {
            System.setProperty("zookeeper." + key, value);
          }
        });
  }

  /**
   * The TLS settings shared by the embedded server and the client; a {@code null} value means the
   * setting must be cleared.
   */
  private static Map<String, String> tlsSettings(
      String keyStore,
      String keyStoreType,
      String keyStorePassword,
      String trustStore,
      String trustStoreType,
      String trustStorePassword) {
    Map<String, String> settings = new LinkedHashMap<>();
    putStore(settings, "keyStore", keyStore, keyStoreType, keyStorePassword);
    putStore(settings, "trustStore", trustStore, trustStoreType, trustStorePassword);
    settings.put("ssl.context.supplier.class", ZookeeperSSLContextSupplier.class.getName());
    settings.put("ssl.hostnameVerification", peerNameVerification());
    return settings;
  }

  /**
   * Adds a store's settings; a {@code null} value means the setting must be cleared. Like Jetty,
   * this accepts passwords obfuscated with Jetty's {@code OBF:} prefix; ZooKeeper gets them
   * decoded.
   */
  private static void putStore(
      Map<String, String> settings, String store, String location, String type, String password) {
    String prefix = "ssl." + store + ".";
    settings.put(prefix + "location", location);
    settings.put(prefix + "type", location == null ? null : type);
    settings.put(
        prefix + "password",
        location == null || password == null ? null : new Password(password).toString());
  }

  private static String peerNameVerification() {
    return Boolean.toString(
        EnvUtils.getPropertyAsBool(SolrHttpConstants.SYS_PROP_CHECK_PEER_NAME, true));
  }
}
