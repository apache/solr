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
package org.apache.solr.handler.admin;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.util.Collection;
import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SegmentInfo;
import org.apache.lucene.index.SegmentReader;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.util.Version;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.cloud.Replica;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.admin.api.UpgradeCoreIndex;
import org.junit.After;
import org.junit.BeforeClass;

/** Shared support for UPGRADEINDEX tests that run against a cluster. */
public abstract class UpgradeIndexCloudTestCase extends SolrCloudTestCase {
  private static VarHandle segmentInfoMinVersionHandle;

  /** Runs at the start of an upgrade pass, after the pass opened the searcher it reads from. */
  @FunctionalInterface
  protected interface PassHook {
    void run(SolrCore core, int pass) throws Throwable;
  }

  @BeforeClass
  public static void setupMinVersionHandle() throws Exception {
    segmentInfoMinVersionHandle =
        MethodHandles.privateLookupIn(SegmentInfo.class, MethodHandles.lookup())
            .findVarHandle(SegmentInfo.class, "minVersion", Version.class);
  }

  @After
  public void restoreUpgradeFactory() {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY = UpgradeCoreIndex::new;
  }

  protected static void beforeEachPass(PassHook hook) {
    UpgradeCoreIndexOp.UPGRADE_CORE_INDEX_FACTORY =
        (coreContainer, asyncTracker, req, rsp) ->
            new UpgradeCoreIndex(coreContainer, asyncTracker, req, rsp) {
              @Override
              protected void beforeReindexPass(SolrCore core, int pass) {
                try {
                  hook.run(core, pass);
                } catch (Throwable t) {
                  throw new RuntimeException(t);
                }
              }
            };
  }

  /** Simulates an index written by the previous Lucene major version. Lost on a core reload. */
  protected static void markSegmentsAsPreviousMajor(Collection<Replica> replicas) throws Exception {
    Version previousMajor = Version.fromBits(Version.LATEST.major - 1, 0, 0);
    for (Replica replica : replicas) {
      forEachSegment(replica, info -> segmentInfoMinVersionHandle.set(info, previousMajor));
    }
  }

  /**
   * Rewrites the segment info files of a replica, so that its last commit reports the versions set
   * by {@link #markSegmentsAsPreviousMajor}, which otherwise only exist in memory.
   */
  protected static void persistSegmentMinVersions(Replica replica) throws Exception {
    forEachSegment(
        replica,
        info -> {
          info.dir.deleteFile(IndexFileNames.segmentFileName(info.name, "", "si"));
          info.getCodec().segmentInfoFormat().write(info.dir, info, IOContext.DEFAULT);
        });
  }

  @FunctionalInterface
  private interface SegmentAction {
    void run(SegmentInfo info) throws Exception;
  }

  private static void forEachSegment(Replica replica, SegmentAction action) throws Exception {
    try (SolrCore core =
        cluster.getReplicaJetty(replica).getCoreContainer().getCore(replica.getCoreName())) {
      core.withSearcher(
          searcher -> {
            for (LeafReaderContext ctx : searcher.getTopReaderContext().leaves()) {
              SegmentReader reader = (SegmentReader) FilterLeafReader.unwrap(ctx.reader());
              try {
                action.run(reader.getSegmentInfo().info);
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            }
            return null;
          });
    }
  }
}
