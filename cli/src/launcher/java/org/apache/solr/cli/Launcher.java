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

package org.apache.solr.cli;

import java.lang.reflect.InvocationTargetException;

/**
 * Main class of {@code bin/solr}. It is compiled for Java 8, so that on a Java older than the CLI
 * needs it says which Java to use instead of failing with an {@code UnsupportedClassVersionError}.
 */
public final class Launcher {

  /** The oldest Java the CLI and the Solr nodes run on. */
  static final int MIN_JAVA_VERSION = 21;

  private Launcher() {
    // only the static main method is used
  }

  public static void main(String[] args) throws Throwable {
    String problem = problem(System.getProperty("java.specification.version"), System.getProperty("java.home"));
    if (problem != null) {
      System.err.println(problem);
      System.exit(1);
    }
    try {
      Class.forName("org.apache.solr.cli.MainKt").getMethod("main", String[].class).invoke(null, (Object) args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  /** Why the Java of version {@code specVersion} at {@code javaHome} cannot run the CLI, or null if it can. */
  static String problem(String specVersion, String javaHome) {
    int version = featureVersion(specVersion);
    if (version >= MIN_JAVA_VERSION) return null;
    return "Error: bin/solr needs Java " + MIN_JAVA_VERSION + " or newer, but runs on Java " + specVersion + " at " + javaHome
        + ". Set JAVA_HOME to a Java " + MIN_JAVA_VERSION + " or newer installation, or put its java on the PATH.";
  }

  /** The feature version of a {@code java.specification.version}: 8 for 1.8, 17 for 17. */
  static int featureVersion(String specVersion) {
    String version = specVersion.startsWith("1.") ? specVersion.substring(2) : specVersion;
    int end = 0;
    while (end < version.length() && Character.isDigit(version.charAt(end))) end++;
    return end == 0 ? 0 : Integer.parseInt(version.substring(0, end));
  }
}
