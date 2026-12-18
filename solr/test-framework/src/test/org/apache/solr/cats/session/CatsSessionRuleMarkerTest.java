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
package org.apache.solr.cats.session;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import org.junit.Test;

/**
 * Tests how the pre-flight leak check reads the port block named in a process's marker. The leak
 * check uses it to recognize a sibling class's process that listens outside that block.
 */
public class CatsSessionRuleMarkerTest {

  private static final String PREFIX = "cats-1a2b3c-";

  @Test
  public void readsTheBlockBase() {
    assertEquals(Integer.valueOf(21433), CatsSessionRule.markerBlockBase(PREFIX + "21433", PREFIX));
  }

  @Test
  public void noBaseWithoutAMarker() {
    assertNull(CatsSessionRule.markerBlockBase(null, PREFIX));
  }

  @Test
  public void noBaseForAnotherTask() {
    assertNull(CatsSessionRule.markerBlockBase("cats-ffffff-21433", PREFIX));
  }

  @Test
  public void noBaseForAnExplicitMarker() {
    assertNull(CatsSessionRule.markerBlockBase(PREFIX + "custom", PREFIX));
  }
}
