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

import java.time.Duration;
import org.apache.solr.cats.exec.BackgroundCommand;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Starts the packaged CrossDC Consumer through {@code cross-dc-manager/bin/cross-dc-manager} (or
 * {@code .cmd}), whose class path is assembled by the script rather than by Gradle.
 *
 * <p>The node started here provides the embedded ZooKeeper the consumer connects to. There is no
 * Kafka broker, so the consumer cannot finish starting; the test only follows it until it creates
 * its Kafka client, by which point its metrics, Solr and Kafka classes have all loaded.
 */
public class CrossDcManagerTest extends SolrCatsTestCase {

  @BeforeClass
  public static void startSolr() {
    classCli.run("solr start");
  }

  @Test
  public void consumerLoadsItsClassesFromTheDistribution() {
    addPath(harnessEnv.solrTip().resolve("cross-dc-manager").resolve("bin"));
    env(
        "JAVA_OPTS",
        "-Dsolr.crossdc.zkConnectString=localhost:"
            + ports().zk()
            + " -Dsolr.crossdc.bootstrapServers=127.0.0.1:1"
            + " -Dsolr.crossdc.topicName=cats-crossdc");

    BackgroundCommand consumer = runInBackground("cross-dc-manager");
    // Logged by the KafkaCrossDcConsumer constructor, which runs after OtelMetrics is set up.
    String reachedKafka = "Creating Kafka consumer with configuration";
    // A startup failure kills only the main thread; other non-daemon threads keep the JVM alive.
    String mainDied = "Exception in thread \"main\"";
    awaitOrFail(
        "the consumer to create its Kafka client, or fail",
        Duration.ofSeconds(60),
        Duration.ofSeconds(1),
        () -> {
          String output = consumer.output();
          return consumer.hasEnded() || output.contains(reachedKafka) || output.contains(mainDied);
        });
    consumer.kill();

    String output = consumer.output();
    assertFalse(output, output.contains(mainDied));
    assertTrue(output, output.contains(reachedKafka));
  }
}
