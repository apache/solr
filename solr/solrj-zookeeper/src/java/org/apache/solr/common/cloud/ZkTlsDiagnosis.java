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
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.SocketTimeoutException;
import java.security.GeneralSecurityException;
import java.security.cert.CertificateException;
import java.security.cert.X509Certificate;
import java.util.Locale;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import org.apache.solr.common.util.EnvUtils;
import org.apache.zookeeper.client.ZKClientConfig;
import org.apache.zookeeper.common.ClientX509Util;
import org.apache.zookeeper.common.X509Exception;

/**
 * Explains a failed ZooKeeper connection caused by mismatched TLS settings. ZooKeeper's client
 * treats such failures as retryable, so a connection just times out; this probes the first server
 * once, after the timeout, to say what is wrong.
 */
final class ZkTlsDiagnosis {
  private static final int DEFAULT_PORT = 2181;

  private ZkTlsDiagnosis() {}

  /**
   * Returns a hint for a TLS mismatch with the first server in {@code zkHost}, or {@code null} if
   * TLS doesn't explain the failure.
   *
   * @param zkHost the connect string, without a chroot
   * @param timeoutMs how long to wait for the probe to connect and for each read
   */
  static String explain(String zkHost, int timeoutMs) {
    String hostPort = zkHost.split(",")[0].trim();
    int colon = hostPort.lastIndexOf(':');
    String host = colon < 0 ? hostPort : hostPort.substring(0, colon);
    int port = colon < 0 ? DEFAULT_PORT : Integer.parseInt(hostPort.substring(colon + 1));
    InetSocketAddress address = new InetSocketAddress(host, port);
    try {
      return EnvUtils.getPropertyAsBool(ZKClientConfig.SECURE_CLIENT, false)
          ? explainSecureClient(address, hostPort, timeoutMs)
          : explainPlaintextClient(address, hostPort, timeoutMs);
    } catch (GeneralSecurityException | X509Exception | RuntimeException e) {
      return null;
    }
  }

  /** A plaintext client fails against a server that requires TLS. */
  private static String explainPlaintextClient(
      InetSocketAddress address, String hostPort, int timeoutMs) throws GeneralSecurityException {
    TlsDetector detector = new TlsDetector();
    SSLContext context = SSLContext.getInstance("TLS");
    context.init(null, new TrustManager[] {detector}, null);
    try (Socket socket = context.getSocketFactory().createSocket()) {
      connect(socket, address, timeoutMs);
      ((SSLSocket) socket).startHandshake();
    } catch (IOException e) {
      // Expected: the detector rejects the certificate once it has seen one.
    }
    return detector.sawCertificate
        ? String.format(
            Locale.ROOT,
            "ZooKeeper at %s requires TLS. Add -Dzookeeper.client.secure=true to SOLR_TOOL_OPTS"
                + " for command-line tools, or to SOLR_OPTS for Solr nodes.",
            hostPort)
        : null;
  }

  /** A TLS client fails against a plaintext server, or one whose certificate it rejects. */
  private static String explainSecureClient(
      InetSocketAddress address, String hostPort, int timeoutMs) throws X509Exception {
    try (ClientX509Util x509 = new ClientX509Util();
        SSLSocket socket = x509.getDefaultSSLContextAndOptions().createSSLSocket()) {
      try {
        connect(socket, address, timeoutMs);
      } catch (IOException e) {
        return null; // unreachable, which TLS doesn't explain
      }
      socket.startHandshake();
      return null;
    } catch (IOException e) {
      if (e instanceof SocketTimeoutException) {
        return null; // no answer at all, which TLS doesn't explain
      }
      // Connected, but the handshake failed: a plaintext server hangs up, or the certificate is
      // rejected.
      CertificateException rejected = findCause(e, CertificateException.class);
      if (rejected != null) {
        return String.format(
            Locale.ROOT,
            "The certificate of ZooKeeper at %s was rejected (%s). Check that the client"
                + " truststore (SOLR_SSL_CLIENT_TRUST_STORE) trusts it and that it matches %s.",
            hostPort,
            rejected.getMessage(),
            address.getHostString());
      }
      return String.format(
          Locale.ROOT,
          "ZooKeeper at %s did not complete a TLS handshake. If it does not use TLS, remove"
              + " -Dzookeeper.client.secure=true.",
          hostPort);
    }
  }

  private static void connect(Socket socket, InetSocketAddress address, int timeoutMs)
      throws IOException {
    socket.setSoTimeout(timeoutMs);
    socket.connect(address, timeoutMs);
  }

  private static <T extends Throwable> T findCause(Throwable t, Class<T> type) {
    for (Throwable cause = t; cause != null; cause = cause.getCause()) {
      if (type.isInstance(cause)) {
        return type.cast(cause);
      }
    }
    return null;
  }

  /** Records that the server presented a certificate, then aborts the handshake. */
  private static final class TlsDetector implements X509TrustManager {
    private volatile boolean sawCertificate;

    @Override
    public void checkServerTrusted(X509Certificate[] chain, String authType)
        throws CertificateException {
      sawCertificate = true;
      throw new CertificateException("Only probing whether the server speaks TLS");
    }

    @Override
    public void checkClientTrusted(X509Certificate[] chain, String authType)
        throws CertificateException {
      throw new CertificateException("Not a server");
    }

    @Override
    public X509Certificate[] getAcceptedIssuers() {
      return new X509Certificate[0];
    }
  }
}
