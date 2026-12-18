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
 * Port of the keystore-reload case of {@code test_ssl.bats}: two nodes pick up a replaced keystore
 * without a restart.
 *
 * <p>Separate from {@link SslTest} for its running time: every {@code solr api} call is a JVM
 * start, and on Windows its two dozen of them take up to three of the suite's five minutes.
 */
public class SslKeystoreReloadTest extends SolrCatsTestCase {

  private static final String SECRET = "secret";

  private static final String RELOAD_JVM_OPTS =
      "-Dsolr.jetty.ssl.context.reload.scan.interval.secs=1 -DsocketTimeout=20000";

  @Test
  public void testKeystoreReload() {
    // cert and keystore 1, cert and keystore 2. No PEM export is needed with
    // openssl; nothing in the test used them.
    SslTest.createKeystore(this, "cert1", "cert1", "localhost", "127.0.0.1");
    Path cert2 = SslTest.createKeystore(this, "cert2", "cert2", "localhost", "127.0.0.1");

    copy("ssl/cert1.keystore.p12", "ssl/server1.keystore.p12");
    copy("ssl/cert1.keystore.p12", "ssl/server2.keystore.p12");
    Path server1 = path("ssl/server1.keystore.p12");
    Path server2 = path("ssl/server2.keystore.p12");

    // Set ENV_VARs so that Solr uses this keystore
    env("SOLR_SSL_ENABLED", "true");
    env("SOLR_SSL_KEY_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_TRUST_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_NEED_CLIENT_AUTH", "true");
    env("SOLR_SSL_WANT_CLIENT_AUTH", "false");
    env("SOLR_HOST_ADVERTISE", "localhost");

    // server1 will run on $SOLR_PORT and will use server1.keystore
    env("SOLR_SSL_KEY_STORE", server1.toString());
    env("SOLR_SSL_TRUST_STORE", server1.toString());
    // It only has to be short enough that a request to a node
    // serving the wrong certificate gives up quickly, and 5s is not enough to create a collection
    // across two nodes while the other suites have the machine busy.
    run("solr start --jvm-opts \"" + RELOAD_JVM_OPTS + "\"");
    run("solr assert --started https://localhost:${SOLR_PORT} --timeout 5000");

    // server2 will run on $SOLR2_PORT and will use server2.keystore. Initially, this is the same
    // as server1.keystore
    env("SOLR_SSL_KEY_STORE", server2.toString());
    env("SOLR_SSL_TRUST_STORE", server2.toString());

    run(
        "solr start -z localhost:${ZK_PORT} -p ${SOLR2_PORT} --jvm-opts \""
            + RELOAD_JVM_OPTS
            + "\"");
    run("solr assert --started https://localhost:${SOLR2_PORT} --timeout 5000");

    // "test" collection is two shards, meaning there must be communication between shards for
    // queries (handled by http shard handler factory)
    run("solr create -c test --shards 2").assertContains("Created collection 'test'");

    // "test-single-shard" is one shard and one replica, this means that one of the nodes will
    // have to forward requests to the other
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

    env("SOLR_SSL_KEY_STORE", cert2.toString());
    env("SOLR_SSL_KEY_STORE_PASSWORD", SECRET);
    env("SOLR_SSL_TRUST_STORE", cert2.toString());
    env("SOLR_SSL_TRUST_STORE_PASSWORD", SECRET);

    runFail("solr api --solr-url \"https://localhost:${SOLR_PORT}/solr/test/select?q=*:*\"");

    // Replace server1 keystore with client's
    copy("ssl/cert2.keystore.p12", "ssl/server1.keystore.p12");

    // Wait for Jetty keystore-reload scan to pick up the new certificate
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

    // Server 2 still uses the cert1, so this request should fail
    runFail("solr api --solr-url \"https://localhost:${SOLR2_PORT}/solr/test/select?q=query2\"");

    runFail("solr healthcheck -c test --solr-url https://localhost:${SOLR2_PORT}");

    // Replace server2 keystore with client's
    copy("ssl/cert2.keystore.p12", "ssl/server2.keystore.p12");

    // Wait for Jetty keystore-reload scan to pick up the new certificate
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
