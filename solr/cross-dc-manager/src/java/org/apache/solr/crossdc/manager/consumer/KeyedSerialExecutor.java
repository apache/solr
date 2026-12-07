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
package org.apache.solr.crossdc.manager.consumer;

import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.Semaphore;

/**
 * Runs tasks on a shared {@link Executor} so that tasks with the same key run one at a time, in
 * submission order, while tasks with different keys may run concurrently.
 *
 * <p>All pending tasks of a key are drained by a single executor task, which never submits to the
 * executor from a worker thread. Once a task of a key fails, the key's tasks already queued behind
 * it are not run and complete exceptionally with the same failure, so that no later task is applied
 * ahead of a failed earlier one.
 *
 * <p>The number of tasks submitted but not yet done, across all keys, is bounded: {@link #submit}
 * blocks the caller (the Kafka poll loop) while the limit is reached, so a slow target slows down
 * polling instead of piling batches up in memory.
 *
 * <p>Unlike {@code org.apache.solr.util.OrderedExecutor}, {@link #submit} waits for the limit
 * rather than for the previous task of the same key, runs same-key tasks strictly in submission
 * order and returns a future.
 */
final class KeyedSerialExecutor {

  private record Task(Runnable runnable, CompletableFuture<Void> future) {}

  private final Executor executor;
  private final Semaphore permits;
  // key -> tasks not yet started; a key is present while a drain task is scheduled or running
  private final Map<String, Queue<Task>> pending = new HashMap<>();

  /**
   * @param executor runs the tasks
   * @param maxPending maximum number of submitted tasks that are not done yet, across all keys
   */
  KeyedSerialExecutor(Executor executor, int maxPending) {
    this.executor = executor;
    this.permits = new Semaphore(maxPending);
  }

  /**
   * Submit a task to run after all previously submitted tasks of the same key. Blocks while the
   * limit of pending tasks is reached.
   *
   * @return a future completing when the task is done, exceptionally if it or an earlier task of
   *     the same key failed
   * @throws RejectedExecutionException if interrupted while waiting or if the executor rejects the
   *     task
   */
  Future<Void> submit(String key, Runnable runnable) {
    try {
      permits.acquire();
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RejectedExecutionException("Interrupted while waiting to submit a task", e);
    }
    final CompletableFuture<Void> future = new CompletableFuture<>();
    final boolean startDrain;
    synchronized (pending) {
      Queue<Task> queue = pending.get(key);
      startDrain = queue == null;
      if (startDrain) {
        queue = new ArrayDeque<>();
        pending.put(key, queue);
      }
      queue.add(new Task(runnable, future));
    }
    if (startDrain) {
      try {
        executor.execute(() -> drain(key));
      } catch (RuntimeException e) {
        failAll(key, e);
        throw e;
      }
    }
    return future;
  }

  private void drain(String key) {
    Throwable failure = null;
    while (true) {
      final Task task;
      synchronized (pending) {
        task = pending.get(key).poll();
        if (task == null) {
          pending.remove(key);
          return;
        }
      }
      if (failure == null) {
        try {
          task.runnable.run();
          task.future.complete(null);
        } catch (Throwable t) {
          failure = t;
          task.future.completeExceptionally(t);
        }
      } else {
        task.future.completeExceptionally(failure);
      }
      permits.release();
    }
  }

  private void failAll(String key, Throwable failure) {
    final Queue<Task> queue;
    synchronized (pending) {
      queue = pending.remove(key);
    }
    if (queue != null) {
      queue.forEach(task -> task.future.completeExceptionally(failure));
      permits.release(queue.size());
    }
  }
}
