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
import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLServerSocket;
import javax.net.ssl.SSLSocket;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.SolrNamedThreadFactory;
import org.apache.solr.util.SSLTestConfig;
import org.junit.After;
import org.junit.Before;

/** Tests {@link ZkTlsDiagnosis} against local plaintext and TLS servers. */
public class ZkTlsDiagnosisTest extends SolrTestCase {
  private static final int TIMEOUT_MS = 2000;

  private ExecutorService executor;

  @Before
  public void startExecutor() {
    executor =
        ExecutorUtil.newMDCAwareSingleThreadExecutor(new SolrNamedThreadFactory("zk-tls-probe"));
  }

  @After
  public void stopExecutor() throws InterruptedException {
    executor.shutdownNow();
    assertTrue(executor.awaitTermination(TIMEOUT_MS * 5L, TimeUnit.MILLISECONDS));
  }

  public void testPlaintextClientAgainstTlsServer() throws Exception {
    System.setProperty("zookeeper.client.secure", "false");
    try (SSLServerSocket server = newTlsServer()) {
      Future<?> peer = serveTls(server);
      String hint = ZkTlsDiagnosis.explain("localhost:" + server.getLocalPort(), TIMEOUT_MS);
      assertNotNull(hint);
      assertTrue(hint, hint.contains("requires TLS"));
      assertTrue(hint, hint.contains("-Dzookeeper.client.secure=true"));
      peer.get(TIMEOUT_MS * 5L, TimeUnit.MILLISECONDS);
    }
  }

  public void testSecureClientAgainstPlaintextServer() throws Exception {
    System.setProperty("zookeeper.client.secure", "true");
    try (ServerSocket server = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      Future<?> peer =
          executor.submit(
              () -> {
                try (var socket = server.accept()) {
                  // A plaintext ZooKeeper reads the ClientHello as garbage and hangs up.
                  socket.getInputStream().readNBytes(8);
                }
                return null;
              });
      String hint = ZkTlsDiagnosis.explain("localhost:" + server.getLocalPort(), TIMEOUT_MS);
      assertNotNull(hint);
      assertTrue(hint, hint.contains("did not complete a TLS handshake"));
      peer.get(TIMEOUT_MS * 5L, TimeUnit.MILLISECONDS);
    }
  }

  public void testSecureClientRejectsUntrustedCertificate() throws Exception {
    // No ZooKeeper truststore is configured, so the JVM's default one rejects the test certificate.
    System.setProperty("zookeeper.client.secure", "true");
    try (SSLServerSocket server = newTlsServer()) {
      Future<?> peer = serveTls(server);
      String hint = ZkTlsDiagnosis.explain("localhost:" + server.getLocalPort(), TIMEOUT_MS);
      assertNotNull(hint);
      assertTrue(hint, hint.contains("was rejected"));
      peer.get(TIMEOUT_MS * 5L, TimeUnit.MILLISECONDS);
    }
  }

  public void testNothingListening() throws Exception {
    int port;
    try (ServerSocket socket = new ServerSocket(0, 1, InetAddress.getLoopbackAddress())) {
      port = socket.getLocalPort();
    }
    for (String secure : new String[] {"false", "true"}) {
      System.setProperty("zookeeper.client.secure", secure);
      assertNull(ZkTlsDiagnosis.explain("localhost:" + port + ",localhost:1", TIMEOUT_MS));
    }
  }

  private static SSLServerSocket newTlsServer() throws Exception {
    return (SSLServerSocket)
        new SSLTestConfig(true, false)
            .buildServerSSLConfig()
            .createContextFactory()
            .getSslContext()
            .getServerSocketFactory()
            .createServerSocket(0, 1, InetAddress.getLoopbackAddress());
  }

  /** Accepts one connection and attempts the server side of the handshake. */
  private Future<?> serveTls(SSLServerSocket server) {
    return executor.submit(
        () -> {
          server.setSoTimeout(TIMEOUT_MS * 5);
          try (SSLSocket socket = (SSLSocket) server.accept()) {
            socket.setSoTimeout(TIMEOUT_MS * 5);
            socket.startHandshake();
          } catch (IOException expected) {
            // The client aborts the handshake.
          }
          return null;
        });
  }
}
