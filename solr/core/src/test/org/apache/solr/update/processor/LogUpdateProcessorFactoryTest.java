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
package org.apache.solr.update.processor;

import org.apache.solr.SolrTestCase;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrQueryRequestBase;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.update.CommitUpdateCommand;
import org.apache.solr.update.DeleteUpdateCommand;
import org.apache.solr.update.RollbackUpdateCommand;
import org.apache.solr.util.LogListener;
import org.junit.Test;

/** Tests the summary line that {@link LogUpdateProcessorFactory} logs for an update request. */
public class LogUpdateProcessorFactoryTest extends SolrTestCase {

  @Test
  public void testRepeatedCommandsAreAllLogged() throws Exception {
    LogUpdateProcessorFactory factory = new LogUpdateProcessorFactory();
    try (SolrQueryRequestBase req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
        LogListener updateLog = LogListener.info(LogUpdateProcessorFactory.class)) {
      UpdateRequestProcessor processor = factory.getInstance(req, new SolrQueryResponse(), null);

      processor.processCommit(new CommitUpdateCommand(req, false));
      processor.processDelete(deleteByQuery(req, "id:a*"));
      processor.processDelete(deleteByQuery(req, "id:b*"));
      processor.processCommit(new CommitUpdateCommand(req, false));
      processor.processRollback(new RollbackUpdateCommand(req));
      processor.processRollback(new RollbackUpdateCommand(req));
      processor.finish();

      String message = updateLog.pollMessage();
      assertNotNull(message);
      assertTrue(
          message,
          message.contains(
              "{commit=, deleteByQuery=id:a*, deleteByQuery=id:b*, commit=, rollback=, rollback=}"));
    }
  }

  @Test
  public void testDeleteByQueryLimitCountsOnlyDeleteByQueries() throws Exception {
    LogUpdateProcessorFactory factory = new LogUpdateProcessorFactory();
    factory.maxNumToLog = 2;
    try (SolrQueryRequestBase req = new SolrQueryRequestBase(null, new ModifiableSolrParams());
        LogListener updateLog = LogListener.info(LogUpdateProcessorFactory.class)) {
      UpdateRequestProcessor processor = factory.getInstance(req, new SolrQueryResponse(), null);

      processor.processCommit(new CommitUpdateCommand(req, false));
      processor.processDelete(deleteByQuery(req, "id:a*"));
      processor.processDelete(deleteByQuery(req, "id:b*"));
      processor.processDelete(deleteByQuery(req, "id:c*"));
      processor.finish();

      String message = updateLog.pollMessage();
      assertNotNull(message);
      assertTrue(message, message.contains("{commit=, deleteByQuery=id:a*, deleteByQuery=id:b*}"));
    }
  }

  private static DeleteUpdateCommand deleteByQuery(SolrQueryRequest req, String query) {
    DeleteUpdateCommand cmd = new DeleteUpdateCommand(req);
    cmd.setQuery(query);
    return cmd;
  }
}
