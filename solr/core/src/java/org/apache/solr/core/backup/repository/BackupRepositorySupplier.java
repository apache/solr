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
package org.apache.solr.core.backup.repository;

import java.io.IOException;
import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.NamedList;

/**
 * Creates a {@link BackupRepository}. Serializable, so the recipe for a repository can be sent to
 * other processes, such as Spark executors, which each create their own instance.
 */
@FunctionalInterface
public interface BackupRepositorySupplier extends Serializable {

  /** Creates and initializes a repository. The caller closes it. */
  BackupRepository get() throws IOException;

  /**
   * A supplier that instantiates the named {@link BackupRepository} class and initializes it with
   * the given arguments, as a {@code <repository>} element of {@code solr.xml} would, including
   * retries of failed file copies ({@code solr.backup.maxcopyretries}). A {@link
   * DelegatingBackupRepository} is not supported, as its delegate is another named repository.
   *
   * @param className e.g. {@code org.apache.solr.s3.S3BackupRepository}
   * @param initArgs e.g. {@code s3.bucket.name} and {@code s3.region}
   */
  static BackupRepositorySupplier of(String className, Map<String, String> initArgs) {
    final Map<String, String> args = new LinkedHashMap<>(initArgs);
    return () -> {
      final BackupRepository repository;
      try {
        repository =
            Class.forName(className)
                .asSubclass(BackupRepository.class)
                .getDeclaredConstructor()
                .newInstance();
      } catch (ReflectiveOperationException e) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR, "Can't create backup repository " + className, e);
      }
      if (repository instanceof DelegatingBackupRepository) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "A delegating backup repository can't be supplied this way: " + className);
      }
      final NamedList<Object> namedArgs = new NamedList<>();
      args.forEach(namedArgs::add);
      repository.init(namedArgs);
      return BackupRepositoryFactory.withRetries(repository);
    };
  }
}
