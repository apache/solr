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
import org.junit.Test;

/**
 * Tests that two SSL-enabled Solr nodes pick up a replaced keystore without a restart.
 *
 * <p>This test is kept out of {@link SslTest} because of its running time. Each {@code solr api}
 * call starts a JVM, and on Windows the test's two dozen calls take up to three minutes of a
 * suite's five-minute limit.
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
    SslTest.createKeystore(this, "cert1", "cert1", "localhost", "127.0.0.1");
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

    run("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"")
        .assertContains("\"numFound\":0");
    run("solr api --solr-url \"https://localhost:${SOLR2_PORT}/solr/test/select?q=*:*\"")
        .assertContains("\"numFound\":0");

    run("solr api --solr-url"
            + " \"https://localhost:${SOLR_PORT}/solr/test-single-shard/select?q=*:*\"")
        .assertContains("\"numFound\":0");
    run("solr api --solr-url"
            + " \"https://localhost:${SOLR2_PORT}/solr/test-single-shard/select?q=*:*\"")
        .assertContains("\"numFound\":0");

    https("/solr/test/select?q=*:*").get().assertConnectionFailed();
    https(ports().solr2(), "/solr/test/select?q=*:*").get().assertConnectionFailed();

    https("/solr/test-single-shard/select?q=*:*").get().assertConnectionFailed();
    https(ports().solr2(), "/solr/test-single-shard/select?q=*:*").get().assertConnectionFailed();

    // The client now presents cert2, which neither node trusts yet
    env("SOLR_SSL_KEY_STORE", cert2.toString());
    env("SOLR_SSL_KEY_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_TRUST_STORE", cert2.toString());
    env("SOLR_SSL_TRUST_STORE_PASSWORD", SECRET);

    runFail("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"");

    // Give server1 the client's keystore
    copy("ssl/cert2.keystore.p12", "ssl/server1.keystore.p12");

    // Wait for Jetty's keystore-reload scan to pick up the new certificate
    awaitOrFail(
        "the first node to serve the new certificate",
        Duration.ofSeconds(30),
        Duration.ofSeconds(1),
        () ->
            tryRun(
                    "solr api --solr-url"
                        + " \"https://localhost:${SOLR_PORT}/solr/admin/info/system\"")
                .succeeded());

    run("solr healthcheck -c test --solr-url https://localhost:${SOLR_PORT}");

    // server2 still uses cert1, so this request fails
    runFail("solr api --solr-url \"https://localhost:${SOLR2_PORT}/solr/test/select?q=query2\"");

    runFail("solr healthcheck -c test --solr-url https://localhost:${SOLR2_PORT}");

    // Give server2 the client's keystore
    copy("ssl/cert2.keystore.p12", "ssl/server2.keystore.p12");

    // Wait for Jetty's keystore-reload scan to pick up the new certificate
    awaitOrFail(
        "the second node to serve the new certificate",
        Duration.ofSeconds(30),
        Duration.ofSeconds(1),
        () ->
            tryRun(
                    "solr api --solr-url"
                        + " \"https://localhost:${SOLR2_PORT}/solr/admin/info/system\"")
                .succeeded());

    run("solr healthcheck -c test --solr-url https://localhost:${SOLR_PORT}");
    run("solr healthcheck -c test --solr-url https://localhost:${SOLR2_PORT}");

    run("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=query3\"")
        .assertContains("\"numFound\":0");

    run("solr api --solr-url \"https://localhost:${SOLR2_PORT}/solr/test/select?q=query3\"")
        .assertContains("\"numFound\":0");

    run("solr api --solr-url"
            + " \"https://localhost:${SOLR_PORT}/solr/test-single-shard/select?q=query4\"")
        .assertContains("\"numFound\":0");

    run("solr api --solr-url"
            + " \"https://localhost:${SOLR2_PORT}/solr/test-single-shard/select?q=query4\"")
        .assertContains("\"numFound\":0");

    run(
        "solr post --solr-url https://localhost:${SOLR_PORT} -c test"
            + " \"${SOLR_TIP}/example/exampledocs/books.csv\"");

    run("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"")
        .assertContains("\"numFound\":10");
  }
}
