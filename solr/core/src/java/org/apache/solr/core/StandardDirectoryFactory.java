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
package org.apache.solr.core;

import com.google.common.annotations.VisibleForTesting;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.function.BiPredicate;
import java.util.regex.Pattern;
import org.apache.commons.io.file.PathUtils;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.store.LockFactory;
import org.apache.lucene.store.MMapDirectory;
import org.apache.lucene.store.NativeFSLockFactory;
import org.apache.lucene.store.NoLockFactory;
import org.apache.lucene.store.SimpleFSLockFactory;
import org.apache.lucene.store.SingleInstanceLockFactory;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.NamedList;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Directory provider which mimics original Solr {@link org.apache.lucene.store.FSDirectory} based
 * behavior.
 *
 * <p>File based DirectoryFactory implementations generally extend this class.
 *
 * <p>The following parameters are supported:
 *
 * <ul>
 *   <li>preload -- Which index files to load into the OS page cache when they are opened:
 *       <ul>
 *         <li>{@code ALL_FILES}, or the legacy {@code true}, {@code on} or {@code yes} -- all
 *             files.
 *         <li>The legacy {@code false}, {@code off} or {@code no}, or not set -- no files.
 *         <li>Comma separated alphanumeric file extensions, such as {@code vex,vec} -- only files
 *             whose name ends with a listed extension. The leading {@code .} is optional.
 *       </ul>
 *       Values are matched case-insensitively. Any other value, including a list with no
 *       extensions, is rejected with a {@link SolrException}.
 * </ul>
 *
 * <p>This parameter only applies when the underlying directory is an {@link MMapDirectory}, which
 * is what {@link FSDirectory#open} selects on most platforms.
 */
public class StandardDirectoryFactory extends CachingDirectoryFactory {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  static final String PRELOAD_ALL_FILES = "ALL_FILES";
  // preload used to be a boolean parsed by StrUtils#parseBool, so its aliases are still accepted
  private static final Set<String> PRELOAD_LEGACY_TRUE = Set.of("true", "on", "yes");
  private static final Set<String> PRELOAD_LEGACY_FALSE = Set.of("false", "off", "no");
  private static final Pattern PRELOAD_EXTENSION = Pattern.compile("\\.?[a-z0-9]+");

  private BiPredicate<String, IOContext> preloadPredicate = MMapDirectory.NO_FILES;

  @Override
  public void init(NamedList<?> args) {
    super.init(args);
    SolrParams params = args.toSolrParams();
    preloadPredicate = parsePreload(params.get("preload"));
  }

  private static BiPredicate<String, IOContext> parsePreload(String value) {
    if (value == null) {
      return MMapDirectory.NO_FILES;
    }
    String normalized = value.trim().toLowerCase(Locale.ROOT);
    if (normalized.equals(PRELOAD_ALL_FILES.toLowerCase(Locale.ROOT))
        || PRELOAD_LEGACY_TRUE.contains(normalized)) {
      return MMapDirectory.ALL_FILES;
    }
    if (PRELOAD_LEGACY_FALSE.contains(normalized)) {
      return MMapDirectory.NO_FILES;
    }
    Set<String> extensions = new HashSet<>();
    for (String extension : normalized.split(",")) {
      extension = extension.trim();
      if (extension.isEmpty()) {
        continue;
      }
      if (!PRELOAD_EXTENSION.matcher(extension).matches()) {
        throw invalidPreload(value);
      }
      extensions.add(extension.startsWith(".") ? extension : "." + extension);
    }
    if (extensions.isEmpty()) {
      throw invalidPreload(value);
    }
    log.debug("Preloading index files with extensions: {}", extensions);
    Set<String> preloadExtensions = Collections.unmodifiableSet(extensions);
    return (name, ioContext) -> {
      int dot = name.lastIndexOf('.');
      return dot >= 0 && preloadExtensions.contains(name.substring(dot).toLowerCase(Locale.ROOT));
    };
  }

  private static SolrException invalidPreload(String value) {
    return new SolrException(
        SolrException.ErrorCode.SERVER_ERROR,
        "Invalid preload value '"
            + value
            + "': expected "
            + PRELOAD_ALL_FILES
            + ", true, false, or comma separated alphanumeric file extensions");
  }

  @VisibleForTesting
  BiPredicate<String, IOContext> preloadPredicate() {
    return preloadPredicate;
  }

  /** Applies the configured preload settings, if the given directory supports them. */
  protected void applyPreload(Directory directory) {
    if (directory instanceof MMapDirectory mMapDirectory) {
      mMapDirectory.setPreload(preloadPredicate());
    }
  }

  @Override
  protected Directory create(String path, LockFactory lockFactory) throws IOException {
    Directory directory = FSDirectory.open(Path.of(path), lockFactory);
    applyPreload(directory);
    return directory;
  }

  @Override
  protected LockFactory createLockFactory(String rawLockType) throws IOException {
    if (null == rawLockType) {
      rawLockType = DirectoryFactory.LOCK_TYPE_NATIVE;
      log.warn("No lockType configured, assuming '{}'.", rawLockType);
    }
    final String lockType = rawLockType.toLowerCase(Locale.ROOT).trim();
    switch (lockType) {
      case DirectoryFactory.LOCK_TYPE_SIMPLE:
        return SimpleFSLockFactory.INSTANCE;
      case DirectoryFactory.LOCK_TYPE_NATIVE:
        return NativeFSLockFactory.INSTANCE;
      case DirectoryFactory.LOCK_TYPE_SINGLE:
        return new SingleInstanceLockFactory();
      case DirectoryFactory.LOCK_TYPE_NONE:
        return NoLockFactory.INSTANCE;
      default:
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR, "Unrecognized lockType: " + rawLockType);
    }
  }

  @Override
  public String normalize(String path) throws IOException {
    return super.normalize(Path.of(path).toAbsolutePath().normalize().toString());
  }

  @Override
  public boolean isPersistent() {
    return true;
  }

  @Override
  protected synchronized void removeDirectory(CacheValue cacheValue) throws IOException {
    Path dirPath = Path.of(cacheValue.path);
    PathUtils.deleteDirectory(dirPath);
  }

  /**
   * Override for more efficient moves.
   *
   * <p>Intended for use with replication - use carefully - some Directory wrappers will cache files
   * for example.
   *
   * <p>You should first {@link Directory#sync(java.util.Collection)} any file that will be moved or
   * avoid cached files through settings.
   *
   * @throws IOException If there is a low-level I/O error.
   */
  @Override
  public void move(Directory fromDir, Directory toDir, String fileName, IOContext ioContext)
      throws IOException {

    Directory baseFromDir = getBaseDir(fromDir);
    Directory baseToDir = getBaseDir(toDir);

    if (baseFromDir instanceof FSDirectory && baseToDir instanceof FSDirectory) {

      Path path1 = ((FSDirectory) baseFromDir).getDirectory().toAbsolutePath();
      Path path2 = ((FSDirectory) baseToDir).getDirectory().toAbsolutePath();

      try {
        Files.move(
            path1.resolve(fileName), path2.resolve(fileName), StandardCopyOption.ATOMIC_MOVE);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(path1.resolve(fileName), path2.resolve(fileName));
      }
      return;
    }

    super.move(fromDir, toDir, fileName, ioContext);
  }

  // perform an atomic rename if possible
  @Override
  public void renameWithOverwrite(Directory dir, String fileName, String toName)
      throws IOException {
    Directory baseDir = getBaseDir(dir);
    if (baseDir instanceof FSDirectory) {
      Path path = ((FSDirectory) baseDir).getDirectory().toAbsolutePath();
      try {
        Files.move(
            path.resolve(fileName),
            path.resolve(toName),
            StandardCopyOption.ATOMIC_MOVE,
            StandardCopyOption.REPLACE_EXISTING);
      } catch (AtomicMoveNotSupportedException e) {
        Files.move(
            FileSystems.getDefault().getPath(path.toString(), fileName),
            FileSystems.getDefault().getPath(path.toString(), toName),
            StandardCopyOption.REPLACE_EXISTING);
      }
    } else {
      super.renameWithOverwrite(dir, fileName, toName);
    }
  }
}
