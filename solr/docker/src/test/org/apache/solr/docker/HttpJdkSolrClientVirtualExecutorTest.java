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

import com.carrotsearch.randomizedtesting.annotations.Name;
import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import org.apache.lucene.tests.util.LuceneTestCase.AwaitsFix;

/**
 * Virtual threads in {@code withExecutor}, which can lose documents: the client's {@code
 * PipedInputStream} takes the end of the last thread that read from it for the end of the reader,
 * and a per-task virtual thread ends after its read.
 */
@AwaitsFix(bugUrl = "https://github.com/apache/solr/pull/5584#discussion_r5094152760")
public class HttpJdkSolrClientVirtualExecutorTest extends HttpJdkSolrClientOperationsTestCase {

  public HttpJdkSolrClientVirtualExecutorTest(
      @Name("executor") ExecutorKind executorKind,
      @Name("requestBodyExecutor") ExecutorKind bodyExecutorKind) {
    super(executorKind, bodyExecutorKind);
  }

  @ParametersFactory
  public static Iterable<Object[]> parameters() {
    return withEachBodyExecutor(ExecutorKind.VIRTUAL);
  }
}
