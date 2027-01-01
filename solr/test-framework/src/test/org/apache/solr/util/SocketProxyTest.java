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
package org.apache.solr.util;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.URI;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.TimeSource;
import org.junit.Test;

/** Tests {@link SocketProxy} against plain sockets, without a Solr node. */
public class SocketProxyTest extends SolrTestCase {

  @Test
  public void testCloseWhilePausedEndsPumps() throws Exception {
    InetAddress loopback = InetAddress.getLoopbackAddress();
    SocketProxy proxy = new SocketProxy();
    try (ServerSocket target = new ServerSocket(0, 1, loopback)) {
      proxy.open(
          new URI(
              "http", null, loopback.getHostAddress(), target.getLocalPort(), null, null, null));
      try (Socket client = new Socket(loopback, proxy.getListenPort())) {
        String pumpName =
            "SocketProxy-Request-" + client.getLocalPort() + ":" + target.getLocalPort();
        waitFor("the proxy did not bridge the connection", () -> findThread(pumpName) != null);
        Thread pump = findThread(pumpName);

        proxy.pause();
        client.getOutputStream().write(1);
        client.getOutputStream().flush();
        waitFor("the pump did not hold the byte", () -> pump.getState() == Thread.State.WAITING);

        proxy.close();
        pump.join(TimeUnit.SECONDS.toMillis(10));
        assertFalse("pump still parked after close()", pump.isAlive());
      }
    } finally {
      proxy.close();
    }
  }

  private static void waitFor(String what, Supplier<Boolean> condition) throws Exception {
    new TimeOut(10, TimeUnit.SECONDS, TimeSource.NANO_TIME).waitFor(what, condition);
  }

  private static Thread findThread(String name) {
    return Thread.getAllStackTraces().keySet().stream()
        .filter(t -> t.getName().equals(name))
        .findFirst()
        .orElse(null);
  }
}
