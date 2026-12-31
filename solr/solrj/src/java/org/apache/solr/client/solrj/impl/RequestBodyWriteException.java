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
package org.apache.solr.client.solrj.impl;

import java.io.Serial;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;
import org.apache.solr.common.SolrException;

/**
 * A streamed request body failed or was not fully produced. The server may have already applied
 * part of the request. A failure does not imply rollback or that replaying the request is safe.
 *
 * <p>When {@link HttpJdkSolrClient} parses a server error, it attaches a detected write failure to
 * the server exception as a suppressed exception. Callers that handle a raw HTTP error response
 * themselves, such as {@link ConcurrentUpdateJdkSolrClient}, receive only the server response.
 */
public class RequestBodyWriteException extends SolrException {
  @Serial private static final long serialVersionUID = 1L;

  RequestBodyWriteException(String message, Throwable cause) {
    super(ErrorCode.SERVER_ERROR, message, cause);
  }

  /** Returns whether an error or any of its causes or suppressed errors records a body failure. */
  static boolean isPresent(Throwable error) {
    if (error == null) return false;
    Set<Throwable> visited = Collections.newSetFromMap(new IdentityHashMap<>());
    ArrayDeque<Throwable> pending = new ArrayDeque<>();
    pending.add(error);
    while (!pending.isEmpty() && visited.size() < 100) {
      Throwable current = pending.removeFirst();
      if (!visited.add(current)) continue;
      if (current instanceof RequestBodyWriteException) return true;
      if (current.getCause() != null) pending.addLast(current.getCause());
      Collections.addAll(pending, current.getSuppressed());
    }
    return false;
  }
}
