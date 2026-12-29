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

package org.apache.solr.shell;

import java.nio.file.Path;
import java.time.Duration;
import org.apache.solr.cats.session.HttpsRequest;
import org.junit.Test;

/**
 * Tests that two SSL-enabled Solr nodes pick up a replaced keystore without a restart.
 *
 * <p>This test is kept out of {@link SslTest} because of its running time: each {@code bin/solr}
 * call starts a JVM, which on Windows costs seconds. For the same reason, requests that only check
 * a node's response go from the test JVM rather than through {@code solr api}.
 */
public class SslKeystoreReloadTest extends SolrCatsTestCase {

  private static final String SECRET = "secret";

  // Scan for keystore changes every second. The 20s socket timeout is short enough that a request
  // to a node serving the wrong certificate fails quickly, and long enough to create a collection
  // across two nodes on a busy machine.
  private static final String RELOAD_JVM_OPTS =
      "-Dsolr.jetty.ssl.context.reload.scan.interval.secs=1 -DsocketTimeout=20000";

  @Test
  public void testKeystoreReload() {
    // Two keystores, each holding its own certificate. Both nodes start with cert1.
    Path cert1 = SslTest.createKeystore(this, "cert1", "cert1", "localhost", "127.0.0.1");
    Path cert2 = SslTest.createKeystore(this, "cert2", "cert2", "localhost", "127.0.0.1");

    copy("ssl/cert1.keystore.p12", "ssl/server1.keystore.p12");
    copy("ssl/cert1.keystore.p12", "ssl/server2.keystore.p12");
    Path server1 = path("ssl/server1.keystore.p12");
    Path server2 = path("ssl/server2.keystore.p12");

    // Configure Solr to use SSL with client authentication
    env("SOLR_SSL_ENABLED", "true");
    env("SOLR_SSL_KEY_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_TRUST_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_NEED_CLIENT_AUTH", "true");
    env("SOLR_SSL_WANT_CLIENT_AUTH", "false");
    env("SOLR_HOST_ADVERTISE", "localhost");

    // server1 runs on $SOLR_PORT and uses server1.keystore
    env("SOLR_SSL_KEY_STORE", server1.toString());
    env("SOLR_SSL_TRUST_STORE", server1.toString());
    run("solr start --jvm-opts \"" + RELOAD_JVM_OPTS + "\"");
    run("solr assert --started https://localhost:${SOLR_PORT} --timeout 5000");

    // server2 runs on $SOLR2_PORT and uses server2.keystore, which starts as a copy of
    // server1.keystore
    env("SOLR_SSL_KEY_STORE", server2.toString());
    env("SOLR_SSL_TRUST_STORE", server2.toString());

    run(
        "solr start -z localhost:${ZK_PORT} -p ${SOLR2_PORT} --jvm-opts \""
            + RELOAD_JVM_OPTS
            + "\"");
    run("solr assert --started https://localhost:${SOLR2_PORT} --timeout 5000");

    // "test" has two shards, so queries require communication between shards (handled by the
    // HTTP shard handler factory)
    run("solr create -c test --shards 2").assertContains("Created collection 'test'");

    // "test-single-shard" has one shard and one replica, so one node must forward requests to the
    // other
    run("solr create -c test-single-shard --shards 1")
        .assertContains("Created collection 'test-single-shard'");

    // One request of each kind through the CLI, so its mTLS client is covered. The rest go from
    // this JVM, since on Windows each CLI call costs seconds of JVM start-up.
    run("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"")
        .assertContains("\"numFound\":0");
    assertNumFound(ports().solr2(), cert1, "/solr/test/select?q=*:*", 0);

    assertNumFound(ports().solr(), cert1, "/solr/test-single-shard/select?q=*:*", 0);
    assertNumFound(ports().solr2(), cert1, "/solr/test-single-shard/select?q=*:*", 0);

    https("/solr/test/select?q=*:*").get().assertConnectionFailed();
    https(ports().solr2(), "/solr/test/select?q=*:*").get().assertConnectionFailed();

    https("/solr/test-single-shard/select?q=*:*").get().assertConnectionFailed();
    https(ports().solr2(), "/solr/test-single-shard/select?q=*:*").get().assertConnectionFailed();

    // The client now presents cert2, which neither node trusts yet
    env("SOLR_SSL_KEY_STORE", cert2.toString());
    env("SOLR_SSL_TRUST_STORE", cert2.toString());

    runFail("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"");

    // Give server1 the client's keystore
    copy("ssl/cert2.keystore.p12", "ssl/server1.keystore.p12");

    awaitNewCertificate("the first node", ports().solr(), cert2);

    run("solr healthcheck -c test --solr-url https://localhost:${SOLR_PORT}");

    // server2 still uses cert1, so this request fails
    withClientCert(https(ports().solr2(), "/solr/test/select?q=query2"), cert2)
        .get()
        .assertConnectionFailed();

    runFail("solr healthcheck -c test --solr-url https://localhost:${SOLR2_PORT}");

    // Give server2 the client's keystore
    copy("ssl/cert2.keystore.p12", "ssl/server2.keystore.p12");

    awaitNewCertificate("the second node", ports().solr2(), cert2);

    run("solr healthcheck -c test --solr-url https://localhost:${SOLR_PORT}");
    run("solr healthcheck -c test --solr-url https://localhost:${SOLR2_PORT}");

    assertNumFound(ports().solr(), cert2, "/solr/test/select?q=query3", 0);
    assertNumFound(ports().solr2(), cert2, "/solr/test/select?q=query3", 0);

    assertNumFound(ports().solr(), cert2, "/solr/test-single-shard/select?q=query4", 0);
    assertNumFound(ports().solr2(), cert2, "/solr/test-single-shard/select?q=query4", 0);

    run(
        "solr post --solr-url https://localhost:${SOLR_PORT} -c test"
            + " \"${SOLR_TIP}/example/exampledocs/books.csv\"");

    assertNumFound(ports().solr(), cert2, "/solr/test/select?q=*:*", 10);
  }

  /** Has {@code request} trust and present {@code keystore}, as the CLI does with it set. */
  private static HttpsRequest withClientCert(HttpsRequest request, Path keystore) {
    return request.trustStore(keystore, SECRET).clientKeyStore(keystore, SECRET);
  }

  /** Asserts that {@code path} on the node at {@code port} finds {@code numFound} docs. */
  private void assertNumFound(int port, Path keystore, String path, int numFound) {
    withClientCert(https(port, path), keystore)
        .get()
        .assertStatus(200)
        .assertContains("\"numFound\":" + numFound);
  }

  /**
   * Waits for Jetty's keystore-reload scan to make the node at {@code port} accept the new cert.
   */
  private void awaitNewCertificate(String node, int port, Path keystore) {
    awaitOrFail(
        node + " to serve the new certificate",
        Duration.ofSeconds(30),
        Duration.ofSeconds(1),
        () ->
            withClientCert(https(port, "/solr/admin/info/system"), keystore).get().status() == 200);
  }
}
