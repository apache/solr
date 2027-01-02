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
package org.apache.solr.jetty;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Function;
import org.eclipse.jetty.http.HttpFields;
import org.eclipse.jetty.server.Request;
import org.eclipse.jetty.server.handler.EventsHandler;
import org.eclipse.jetty.util.thread.QueuedThreadPool;

/** Counts HTTP requests independently of the Solr web application's lifecycle. */
public class JettyMetricsHandler extends EventsHandler
    implements Function<String, Map<String, Long>> {
  private final Map<String, LongAdder> methods = new LinkedHashMap<>();
  private final LongAdder methodOther = new LongAdder();
  private final LongAdder[] responses = adders(5);
  private final LongAdder active = new LongAdder();

  /** Creates the fixed set of method counters. */
  public JettyMetricsHandler() {
    for (String method :
        new String[] {
          "GET", "POST", "HEAD", "PUT", "DELETE", "OPTIONS", "TRACE", "CONNECT", "MOVE"
        }) {
      methods.put(method, new LongAdder());
    }
    methods.put("OTHER", methodOther);
  }

  private static LongAdder[] adders(int count) {
    LongAdder[] result = new LongAdder[count];
    for (int i = 0; i < count; i++) result[i] = new LongAdder();
    return result;
  }

  @Override
  protected void onBeforeHandling(Request request) {
    methods.getOrDefault(request.getMethod(), methodOther).increment();
    active.increment();
  }

  @Override
  protected void onComplete(Request request, int status, HttpFields headers, Throwable failure) {
    int statusClass = status / 100;
    if (statusClass >= 1 && statusClass <= 5) responses[statusClass - 1].increment();
    active.decrement();
  }

  @Override
  public Map<String, Long> apply(String metric) {
    Map<String, Long> result = new LinkedHashMap<>();
    switch (metric) {
      case "requests" -> methods.forEach((method, count) -> result.put(method, count.sum()));
      case "responses" -> {
        for (int i = 0; i < responses.length; i++) {
          result.put((i + 1) + "xx", responses[i].sum());
        }
      }
      case "active" -> result.put("active", active.sum());
      case "threads" -> {
        if (getServer().getThreadPool() instanceof QueuedThreadPool pool) {
          long current = pool.getThreads();
          long idle = pool.getIdleThreads();
          result.put("threads.current", current);
          result.put("threads.idle", idle);
          result.put("threads.busy", Math.max(0, current - idle));
          result.put("threads.max", (long) pool.getMaxThreads());
          result.put("threads.queued", (long) pool.getQueueSize());
        }
      }
      default -> throw new IllegalArgumentException("Unknown Jetty metric: " + metric);
    }
    return result;
  }
}
