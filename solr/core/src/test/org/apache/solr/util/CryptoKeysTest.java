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
package org.apache.solr.util;

import java.io.ByteArrayInputStream;
import java.nio.ByteBuffer;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.Signature;
import java.util.Base64;
import java.util.Map;
import org.apache.solr.SolrTestCase;
import org.junit.BeforeClass;

public class CryptoKeysTest extends SolrTestCase {
  private static final byte[] DATA = new byte[20000];
  private static KeyPair strongKey;
  private static KeyPair otherStrongKey;
  private static KeyPair weakKey;

  @BeforeClass
  public static void generateKeys() throws Exception {
    random().nextBytes(DATA);
    strongKey = keyPair(2048);
    otherStrongKey = keyPair(2048);
    weakKey = keyPair(1024);
  }

  public void testSha512Accepted() throws Exception {
    CryptoKeys keys = cryptoKeys();
    String sig = sign("SHA512withRSA", strongKey);
    assertEquals("strong.der", keys.verify(sig, ByteBuffer.wrap(DATA)));
    assertEquals("strong.der", keys.verify(sig, new ByteArrayInputStream(DATA)));
    assertEquals(
        "other.der", keys.verify(sign("SHA512withRSA", otherStrongKey), ByteBuffer.wrap(DATA)));
  }

  public void testTamperedDataRejected() throws Exception {
    byte[] tampered = DATA.clone();
    tampered[0]++;
    assertNull(cryptoKeys().verify(sign("SHA512withRSA", strongKey), ByteBuffer.wrap(tampered)));
    assertNull(cryptoKeys().verify("not base64!", ByteBuffer.wrap(DATA)));
  }

  public void testSha1AndWeakKeysRejectedByDefault() throws Exception {
    CryptoKeys keys = cryptoKeys();
    assertNull(keys.verify(sign("SHA1withRSA", strongKey), ByteBuffer.wrap(DATA)));
    assertNull(keys.verify(sign("SHA512withRSA", weakKey), ByteBuffer.wrap(DATA)));
    assertNull(keys.verify(sign("SHA1withRSA", weakKey), new ByteArrayInputStream(DATA)));
  }

  public void testSha1OptIn() throws Exception {
    System.setProperty(CryptoKeys.SHA1_ENABLED_PROP, "true");
    CryptoKeys keys = cryptoKeys();
    try (LogListener warnLog =
        LogListener.warn(CryptoKeys.class).substring("Accepted deprecated")) {
      assertEquals(
          "strong.der", keys.verify(sign("SHA1withRSA", strongKey), ByteBuffer.wrap(DATA)));
      assertEquals(
          "weak.der", keys.verify(sign("SHA1withRSA", weakKey), new ByteArrayInputStream(DATA)));
      assertEquals("weak.der", keys.verify(sign("SHA512withRSA", weakKey), ByteBuffer.wrap(DATA)));
      assertEquals(3, warnLog.getCount());
      warnLog.clearQueue();

      assertEquals(
          "strong.der", keys.verify(sign("SHA512withRSA", strongKey), ByteBuffer.wrap(DATA)));
      assertEquals("strong SHA512 key must not warn", 3, warnLog.getCount());
    }
  }

  private static CryptoKeys cryptoKeys() throws Exception {
    return new CryptoKeys(
        Map.of(
            "strong.der", strongKey.getPublic().getEncoded(),
            "other.der", otherStrongKey.getPublic().getEncoded(),
            "weak.der", weakKey.getPublic().getEncoded()));
  }

  private static KeyPair keyPair(int bits) throws Exception {
    KeyPairGenerator generator = KeyPairGenerator.getInstance("RSA");
    generator.initialize(bits);
    return generator.generateKeyPair();
  }

  private static String sign(String algorithm, KeyPair keyPair) throws Exception {
    Signature signature = Signature.getInstance(algorithm);
    signature.initSign(keyPair.getPrivate());
    signature.update(DATA);
    return Base64.getEncoder().encodeToString(signature.sign());
  }
}
