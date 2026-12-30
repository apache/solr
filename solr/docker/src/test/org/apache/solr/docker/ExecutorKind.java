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
package org.apache.solr.docker;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.apache.solr.common.util.ExecutorUtil;

/** What a test passes to one of the two executor options of {@code HttpJdkSolrClient.Builder}. */
enum ExecutorKind {
  /** The option isn't set, so the client creates, and on close shuts down, its own pool. */
  DEFAULT,
  /** A cached pool of daemon platform threads. */
  PLATFORM,
  /** A new virtual thread per task. */
  VIRTUAL;

  /** The caller must shut the result down. Null for {@link #DEFAULT}. */
  ExecutorService newExecutor() {
    return switch (this) {
      case DEFAULT -> null;
      case PLATFORM ->
          ExecutorUtil.newMDCAwareCachedThreadPool(
              task -> {
                Thread thread = new Thread(task, "supplied-platform");
                thread.setDaemon(true);
                return thread;
              });
      case VIRTUAL -> Executors.newVirtualThreadPerTaskExecutor();
    };
  }
}
