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

import com.google.common.net.InetAddresses;
import java.io.BufferedReader;
import java.io.Closeable;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.lang.invoke.MethodHandles;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLSocket;
import org.apache.solr.client.solrj.impl.SolrZkClientTimeout;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.EnvUtils;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.common.ClientX509Util;
import org.apache.zookeeper.common.X509Exception;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Sends ZooKeeper four-letter-word commands (e.g. 'ruok', 'mntr', 'conf') to a single server and
 * validates the replies. Uses TLS when {@code zookeeper.client.secure} is set, and bounds both
 * connecting and reading with {@code solr.zookeeper.client.connect.timeout} and {@code
 * solr.zookeeper.client.timeout}.
 *
 * <p>Instances cache the TLS context they build, so keep one for reuse and close it when done.
 */
public class ZkFourLetterWordClient implements Closeable {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final int ZOOKEEPER_DEFAULT_PORT = 2181;

  // Reused across requests: it caches the SSLContext it builds, so the truststore is read and
  // parsed once rather than for every four-letter-word command.
  // TODO: that cached context is never rebuilt, so after a keystore or truststore is replaced on
  // disk this client keeps using the old one until Solr restarts, while ZooKeeper's own client
  // builds a fresh context for each connection and picks up the new files.
  private final ClientX509Util x509Util = new ClientX509Util();

  /**
   * Sends a four-letter-word command to one ZooKeeper server and returns its validated reply.
   *
   * @param zkHostPort the host:port of the ZooKeeper server's client port
   * @param fourLetterWordCommand the four-letter-word command to send
   * @return the lines of the reply
   * @throws SolrException if the server can't be reached, or its reply is empty or a refusal
   */
  public List<String> send(String zkHostPort, String fourLetterWordCommand) {
    final List<String> response = fetch(zkHostPort, fourLetterWordCommand);
    validate(response, zkHostPort, fourLetterWordCommand);
    return response;
  }

  /** Sends a four-letter-word command and returns the raw reply lines, without validating them. */
  List<String> fetch(String zkHostPort, String fourLetterWordCommand) {
    String[] hostPort = zkHostPort.split(":");
    String host = hostPort[0];
    int port = ZOOKEEPER_DEFAULT_PORT;
    if (hostPort.length > 1) {
      port = Integer.parseInt(hostPort[1]);
    }

    boolean zkClientSecure = EnvUtils.getPropertyAsBool(ZKClientConfig.SECURE_CLIENT, false);
    try (Socket socket = zkClientSecure ? createSecureSocket() : new Socket()) {
      socket.setSoTimeout(
          EnvUtils.getPropertyAsInteger(
              "solr.zookeeper.client.timeout", SolrZkClientTimeout.DEFAULT_ZK_CLIENT_TIMEOUT));
      // TODO: SNIHostName rejects names the JDK doesn't consider valid DNS names, such as ones
      // with "_" (e.g. "zoo_1"); that IllegalArgumentException isn't caught below, so such hosts
      // fail this request instead of connecting without SNI.
      if (socket instanceof SSLSocket sslSocket && !InetAddresses.isInetAddress(host)) {
        var parameters = sslSocket.getSSLParameters();
        parameters.setServerNames(List.of(new SNIHostName(host)));
        sslSocket.setSSLParameters(parameters);
      }
      socket.connect(
          new InetSocketAddress(host, port),
          EnvUtils.getPropertyAsInteger(
              "solr.zookeeper.client.connect.timeout",
              SolrZkClientTimeout.DEFAULT_ZK_CONNECT_TIMEOUT));
      if (socket instanceof SSLSocket sslSocket) {
        sslSocket.startHandshake();
      }
      try (Writer out = new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8);
          BufferedReader in =
              new BufferedReader(
                  new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8))) {
        out.write(fourLetterWordCommand);
        out.flush();
        List<String> response = new ArrayList<>();
        String line;
        while ((line = in.readLine()) != null) {
          response.add(line);
        }
        if (log.isDebugEnabled()) {
          log.debug("Got response from ZK on host {} and port {}: {}", host, port, response);
        }
        return response;
      }
    } catch (IOException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Failed talking to Zookeeper " + zkHostPort, e);
    }
  }

  /**
   * Creates a TLS socket using the same {@code zookeeper.ssl.*} trust material {@code
   * -Dzookeeper.client.secure=true} already configures for the regular ZooKeeper client (see {@link
   * ClientX509Util}), rather than Solr's own HTTPS keystore/truststore system properties.
   */
  private SSLSocket createSecureSocket() throws IOException {
    try {
      return x509Util.getDefaultSSLContextAndOptions().createSSLSocket();
    } catch (X509Exception e) {
      throw new IOException("Failed to create a secure ZooKeeper socket", e);
    }
  }

  /**
   * Rejects replies that carry no data: empty ones, and ZooKeeper's refusals when the command isn't
   * whitelisted or the server isn't serving requests.
   *
   * @throws SolrException if validation fails
   */
  static void validate(List<String> response, String zkHostPort, String fourLetterWordCommand) {
    if (response == null
        || response.isEmpty()
        || (response.size() == 1 && response.get(0).isBlank())) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Empty response from Zookeeper " + zkHostPort);
    }
    if (response.size() == 1 && response.get(0).contains("not in the whitelist")) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Could not execute "
              + fourLetterWordCommand
              + " towards ZK host "
              + zkHostPort
              + ". Add this line to the 'zoo.cfg' "
              + "configuration file on each zookeeper node: '4lw.commands.whitelist=mntr,conf,ruok'. See also chapter "
              + "'Setting Up an External ZooKeeper Ensemble' in the Solr Reference Guide.");
    }
    if (response.size() == 1 && response.get(0).contains("not currently serving requests")) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Zookeeper " + zkHostPort + " is not currently serving requests.");
    }
  }

  @Override
  public void close() {
    x509Util.close();
  }
}
