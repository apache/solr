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
package org.apache.solr.client.solrj.request;

import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.apache.solr.client.solrj.response.UpdateResponse;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.UpdateParams;
import org.apache.solr.common.util.NamedList;

/**
 * Base class of update requests. A request may be sent again, albeit treat it as immutable if so.
 */
public abstract class AbstractUpdateRequest extends CollectionRequiringSolrRequest<UpdateResponse> {
  protected ModifiableSolrParams params = new ModifiableSolrParams(); // maybe make final; no setter
  protected int commitWithin = -1;

  /**
   * @deprecated use methods like {@link #commit()} and {@link #commitAndOptimize(int)}
   */
  @Deprecated
  public enum ACTION {
    COMMIT,
    OPTIMIZE
  }

  public AbstractUpdateRequest(METHOD m, String path) {
    super(m, path, SolrRequestType.UPDATE);
  }

  /**
   * Solr returns early but schedules a (typically soft) commit to start within the specified time.
   * Other commit requests and automatic ones may expedite that commit to occur sooner, otherwise
   * it'll be deferred as late as possible.
   */
  public AbstractUpdateRequest commitWithin(int val, TimeUnit unit) {
    this.commitWithin = Math.toIntExact(unit.toMillis(val));
    return this;
  }

  /**
   * Commits these changes as well as previously sent changes so that they are visible (searchable).
   * As long as there is an updateLog (true for nearly every Solr user), all updates are durable no
   * matter what the commit strategy is.
   */
  public AbstractUpdateRequest softCommit() {
    params.set(UpdateParams.SOFT_COMMIT, true);
    setWaitSearcherTrue();
    return this;
  }

  /**
   * Commits these changes as well as any previously sent changes so that they are both durable and
   * visible (searchable). This should be done sparingly for performance reasons; consider {@link
   * #commitWithin(int, TimeUnit)} or {@link #softCommit()} instead.
   */
  public AbstractUpdateRequest commit() {
    params.set(UpdateParams.COMMIT, true);
    setWaitSearcherTrue();
    return this;
  }

  /**
   * Like {@link #commit()} but the changes won't be visible (i.e., no new searcher). Expert option.
   */
  public AbstractUpdateRequest commitFlushOnly() {
    params.set(UpdateParams.COMMIT, true);
    params.set(UpdateParams.OPEN_SEARCHER, false);
    setWaitSearcherTrue();
    return this;
  }

  /**
   * Like {@link #commit()} but the changes won't be visible (i.e. no new searcher) right away.
   * Expert option.
   */
  public AbstractUpdateRequest commitAsync() {
    params.set(UpdateParams.COMMIT, true);
    params.set(UpdateParams.WAIT_SEARCHER, false);
    return this;
  }

  /**
   * Merges segments to {@code maxSegments} or fewer. Passing {@link Integer#MAX_VALUE} is useful to
   * trigger an incremental merge. This can take a long time.
   */
  public AbstractUpdateRequest commitAndOptimize(int maxSegments) {
    params.set(UpdateParams.OPTIMIZE, true); // implies commit
    setWaitSearcherTrue();
    if (maxSegments != Integer.MAX_VALUE) {
      params.set(UpdateParams.MAX_OPTIMIZE_SEGMENTS, maxSegments);
    }
    return this;
  }

  /**
   * Merges segments that have more than 10% deleted docs, expunging the deleted documents in the
   * process. This can take a long time.
   */
  public AbstractUpdateRequest commitAndExpungeDeletes() {
    params.set(UpdateParams.COMMIT, true); // required for expunging
    params.set(UpdateParams.EXPUNGE_DELETES, true);
    setWaitSearcherTrue();
    return this;
  }

  // TODO remove in Solr 11; only needed as ConcurrentUpdateBaseSolrClient presumes false if absent
  private void setWaitSearcherTrue() {
    params.set(UpdateParams.WAIT_SEARCHER, true);
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(ACTION action, boolean waitFlush, boolean waitSearcher) {
    return setAction(action, waitFlush, waitSearcher, 1);
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action, boolean waitFlush, boolean waitSearcher, boolean softCommit) {
    return setAction(action, waitFlush, waitSearcher, softCommit, 1);
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action, boolean waitFlush, boolean waitSearcher, int maxSegments) {
    return setAction(action, waitFlush, waitSearcher, false, maxSegments);
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action, boolean waitFlush, boolean waitSearcher, boolean softCommit, int maxSegments) {
    if (action == ACTION.OPTIMIZE) {
      params.set(UpdateParams.OPTIMIZE, "true");
      params.set(UpdateParams.MAX_OPTIMIZE_SEGMENTS, maxSegments);
    } else if (action == ACTION.COMMIT) {
      params.set(UpdateParams.COMMIT, "true");
      params.set(UpdateParams.SOFT_COMMIT, String.valueOf(softCommit));
    }
    params.set(UpdateParams.WAIT_SEARCHER, String.valueOf(waitSearcher));
    return this;
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action,
      boolean waitFlush,
      boolean waitSearcher,
      int maxSegments,
      boolean softCommit,
      boolean expungeDeletes) {
    setAction(action, waitFlush, waitSearcher, softCommit, maxSegments);
    params.set(UpdateParams.EXPUNGE_DELETES, String.valueOf(expungeDeletes));
    return this;
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action,
      boolean waitFlush,
      boolean waitSearcher,
      int maxSegments,
      boolean expungeDeletes) {
    return setAction(action, waitFlush, waitSearcher, maxSegments, false, expungeDeletes);
  }

  /**
   * @deprecated use {@link #commit()}, {@link #softCommit()}, {@link #commitAndOptimize(int)}, or
   *     similar
   */
  @Deprecated
  public AbstractUpdateRequest setAction(
      ACTION action,
      boolean waitFlush,
      boolean waitSearcher,
      int maxSegments,
      boolean softCommit,
      boolean expungeDeletes,
      boolean openSearcher) {
    setAction(action, waitFlush, waitSearcher, maxSegments, softCommit, expungeDeletes);
    params.set(UpdateParams.OPEN_SEARCHER, String.valueOf(openSearcher));
    return this;
  }

  /**
   * @since Solr 1.4
   */
  public AbstractUpdateRequest rollback() {
    params.set(UpdateParams.ROLLBACK, "true");
    return this;
  }

  public void setParam(String param, String value) {
    params.set(param, value);
  }

  /** Sets the parameters for this update request, overwriting any previous */
  public void setParams(ModifiableSolrParams params) {
    this.params = Objects.requireNonNull(params);
  }

  /** Like {@link #setParam(String, String)} but fluent. */
  public AbstractUpdateRequest withParam(String name, String value) {
    setParam(name, value);
    return this;
  }

  @Override
  public ModifiableSolrParams getParams() {
    return params;
  }

  @Override
  protected UpdateResponse createResponse(NamedList<Object> namedList) {
    return new UpdateResponse();
  }

  /**
   * @deprecated use {@link #getParams()}
   */
  @Deprecated
  public boolean isWaitSearcher() {
    return params.getBool(UpdateParams.WAIT_SEARCHER, false);
  }

  /**
   * @deprecated use {@link #getParams()}
   */
  @Deprecated
  public ACTION getAction() {
    if (params.getBool(UpdateParams.COMMIT, false)) return ACTION.COMMIT;
    if (params.getBool(UpdateParams.OPTIMIZE, false)) return ACTION.OPTIMIZE;
    return null;
  }

  /**
   * @deprecated use {@link #commitAsync()} to not wait
   */
  @Deprecated
  public void setWaitSearcher(boolean waitSearcher) {
    setParam(UpdateParams.WAIT_SEARCHER, waitSearcher + "");
  }

  public int getCommitWithin() {
    return commitWithin;
  }

  /**
   * @deprecated use {@link #commitWithin(int, TimeUnit)}
   */
  @Deprecated
  public AbstractUpdateRequest setCommitWithin(int commitWithin) {
    this.commitWithin = commitWithin;
    return this;
  }
}
