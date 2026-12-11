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
package org.apache.solr.common.util;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.io.BufferedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.StringWriter;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.solr.SolrTestCaseJ4;
import org.apache.solr.common.EnumFieldValue;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.SolrDocumentList;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.util.RTimer;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class TestJavaBinCodec extends SolrTestCaseJ4 {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String SOLRJ_JAVABIN_BACKCOMPAT_BIN = "/solrj/javabin_backcompat.bin";
  private static final String BIN_FILE_LOCATION =
      "./solr/solrj/src/test-files/solrj/javabin_backcompat.bin";

  private static final String SOLRJ_JAVABIN_BACKCOMPAT_BIN_CHILD_DOCS =
      "/solrj/javabin_backcompat_child_docs.bin";
  private static final String BIN_FILE_LOCATION_CHILD_DOCS =
      "./solr/solrj/src/test-files/solrj/javabin_backcompat_child_docs.bin";

  private static final String SOLRJ_DOCS_1 = "/solrj/docs1.xml";
  private static final String SOLRJ_DOCS_2 = "/solrj/sampleClusteringResponse.xml";

  @Test
  public void testStrings() throws Exception {
    for (int i = 0; i < 10000 * RANDOM_MULTIPLIER; i++) {
      String s1 = TestUtil.randomUnicodeString(random());
      String s2 = TestUtil.randomUnicodeString(random());
      try (JavaBinCodec jbcO = new JavaBinCodec();
          ByteArrayOutputStream os = new ByteArrayOutputStream()) {
        jbcO.initWrite(os);
        jbcO.writeVal(s1);
        jbcO.writeVal(s2);
        jbcO.daos.flush();
        try (JavaBinCodec jbc1 = new JavaBinCodec();
            ByteArrayInputStream is = new ByteArrayInputStream(os.toByteArray())) {
          FastInputStream fis = jbc1.initRead(is);
          Object o1 = jbc1.readVal(fis);
          Object o2 = jbc1.readVal(fis);
          assertEquals(s1, o1);
          assertEquals(s2, o2);
        }
      }
    }
  }

  @Test
  public void testLongString() throws Exception {
    String s = TestUtil.randomUnicodeString(random(), 65536 * 10);

    try (JavaBinCodec jbcO = new JavaBinCodec();
        ByteArrayOutputStream os = new ByteArrayOutputStream()) {
      jbcO.marshal(s, os);
      try (JavaBinCodec jbc1 = new JavaBinCodec();
          ByteArrayInputStream is = new ByteArrayInputStream(os.toByteArray())) {
        Object o = jbc1.unmarshal(is);
        assertEquals(s, o);
      }
    }
  }

  /**
   * Malformed input must not make the encoder loop forever. This test inserts an unpaired
   * (malformed) surrogate in the middle of a string and runs it through marshal/unmarshal.
   */
  @Test
  public void testUnpairedSurrogate() throws Exception {

    // Cover both short and long strings (long string is encoded with a streaming CharsetEncoder)
    int[] lengths = {100, 65536 * 10};
    for (int length : lengths) {

      // Put the lone surrogate either in the middle of the string or at the last position
      // The last position corner case to make sure the encoder does not treat it as incomplete
      int[] positions = {length / 2, length - 1};

      for (int position : positions) {
        doTestUnpairedSurrogate(length, position);
      }
    }
  }

  private void doTestUnpairedSurrogate(int length, int position) throws Exception {
    char surrogate = '\uD800';
    StringBuilder sb = new StringBuilder(TestUtil.randomSimpleString(random(), length, length));
    sb.setCharAt(position, surrogate);
    String s = sb.toString();

    // Unpaired surrogates can't be encoded in UTF-8, expect the same replacement as the JDK
    String expected = new String(s.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);

    ByteArrayOutputStream os = new ByteArrayOutputStream();
    try (JavaBinCodec writer = new JavaBinCodec()) {
      writer.marshal(s, os);
    }
    try (JavaBinCodec reader = new JavaBinCodec();
        ByteArrayInputStream is = new ByteArrayInputStream(os.toByteArray())) {
      Object result = reader.unmarshal(is);
      assertEquals(expected, result);
    }
  }

  @Test
  public void testUtf8Length() {
    String[] cases = {
      "", "a", "é", "€", "😀", "\uD800", "\uDC00", "a\uD800", "\uDC00\uD800", "\uD800𐀀", "\uD800x"
    };
    for (String s : cases) {
      assertEquals(s, s.getBytes(StandardCharsets.UTF_8).length, JavaBinCodec.utf8Length(s));
    }
    for (int i = 0; i < 1000; i++) {
      String s = TestUtil.randomUnicodeString(random());
      assertEquals(s, s.getBytes(StandardCharsets.UTF_8).length, JavaBinCodec.utf8Length(s));
    }
  }

  @Test
  public void testReadAsCharSeq() throws Exception {
    List<Object> types = new ArrayList<>();
    SolrInputDocument idoc = new SolrInputDocument();
    idoc.addField("foo", "bar");
    idoc.addField("foos", Arrays.asList("bar1", "bar2"));
    idoc.addField("enumf", new EnumFieldValue(1, "foo"));
    types.add(idoc);
    compareObjects((List) getObject(getBytes(types, true)), (List) types);
  }

  @Test
  public void testReadMap() throws Exception {
    Map<String, String> types = new HashMap<>();
    types.put("1", "one");

    byte[] bytes = getBytes(types, true);
    Object result = getObjectWithMapAsNl(bytes, true);

    assertTrue(result instanceof SimpleOrderedMap);
    assertEquals("one", ((SimpleOrderedMap<?>) result).get("1"));
  }

  public static SolrDocument generateSolrDocumentWithChildDocs() {
    SolrDocument parentDocument = new SolrDocument();
    parentDocument.addField("id", "1");
    parentDocument.addField("subject", "parentDocument");

    SolrDocument childDocument = new SolrDocument();
    childDocument.addField("id", "2");
    childDocument.addField("cat", "foo");

    SolrDocument secondKid = new SolrDocument();
    secondKid.addField("id", "22");
    secondKid.addField("cat", "bar");

    SolrDocument grandChildDocument = new SolrDocument();
    grandChildDocument.addField("id", "3");

    childDocument.addChildDocument(grandChildDocument);
    parentDocument.addChildDocument(childDocument);
    parentDocument.addChildDocument(secondKid);

    return parentDocument;
  }

  @Test
  public void testPrimitiveArrays() throws Exception {
    List<Object> types = new ArrayList<>();

    types.add(new float[] {1.0678f, 4.094565f, 0.000456f});
    types.add(new double[] {1.0678d, 4.094565d, 0.000456d});
    types.add(new int[] {145543, 4546354, 9789857});
    types.add(new long[] {145543L, 4546354L, 9789857L});
    types.add(new short[] {43, 454, 857});
    types.add(new boolean[] {true, true, false});

    compareObjects((List<?>) getObject(getBytes(types)), types);
  }

  private List<Object> generateAllDataTypes() {
    List<Object> types = new ArrayList<>();

    types.add(null); // NULL
    types.add(true);
    types.add(false);
    types.add((byte) 1);
    types.add((short) 2);
    types.add((double) 3);

    types.add(-4);
    types.add(4);
    types.add(42);

    types.add((long) -5);
    types.add((long) 5);
    types.add((long) 50);

    types.add((float) 6);
    types.add(new Date(0));

    Map<Integer, Integer> map = new HashMap<>();
    map.put(1, 2);
    types.add(map);

    SolrDocument doc = new SolrDocument();
    doc.addField("foo", "bar");
    types.add(doc);

    SolrDocumentList solrDocs = new SolrDocumentList();
    solrDocs.setMaxScore(1.0f);
    solrDocs.setNumFound(1);
    solrDocs.setNumFoundExact(Boolean.TRUE);
    solrDocs.setStart(0);
    solrDocs.add(0, doc);
    types.add(solrDocs);

    types.add(new byte[] {1, 2, 3, 4, 5});

    types.add((byte) 15); // END

    SolrInputDocument idoc = new SolrInputDocument();
    idoc.addField("foo", "bar");
    types.add(idoc);

    SolrInputDocument parentDoc = new SolrInputDocument();
    parentDoc.addField("foo", "bar");
    SolrInputDocument childDoc = new SolrInputDocument();
    childDoc.addField("foo", "bar");
    parentDoc.addChildDocument(childDoc);
    types.add(parentDoc);

    types.add(new EnumFieldValue(1, "foo"));

    types.add(map.entrySet().iterator().next()); // Map.Entry

    types.add((byte) (1 << 5)); // TAG_AND_LEN

    types.add("foo");
    types.add(1);
    types.add((long) 2);

    SimpleOrderedMap<String> simpleOrderedMap = new SimpleOrderedMap<>();
    simpleOrderedMap.add("bar", "barbar");
    types.add(simpleOrderedMap);

    NamedList<String> nl = new NamedList<>();
    nl.add("foo", "barbar");
    types.add(nl);

    return types;
  }

  @Test
  public void testBackCompat() throws IOException {
    try (InputStream is = getClass().getResourceAsStream(SOLRJ_JAVABIN_BACKCOMPAT_BIN);
        JavaBinCodec javabin =
            new JavaBinCodec() {
              @Override
              public List<Object> readIterator(DataInputInputStream fis) throws IOException {
                return super.readIterator(fis);
              }
            }; ) {
      javabin.readMapAsNamedList(false);
      @SuppressWarnings({"unchecked"})
      List<Object> unmarshalledObj = (List<Object>) javabin.unmarshal(is);
      List<Object> matchObj = generateAllDataTypes();
      compareObjects(unmarshalledObj, matchObj);
    } catch (IOException e) {
      throw e;
    }
  }

  private void compareObjects(List<?> unmarshalledObj, List<?> matchObj) {
    assertEquals(unmarshalledObj.size(), matchObj.size());
    for (int i = 0; i < unmarshalledObj.size(); i++) {

      if (unmarshalledObj.get(i) instanceof byte[] b1 && matchObj.get(i) instanceof byte[] b2) {
        assertArrayEquals(b1, b2);
      } else if (unmarshalledObj.get(i) instanceof SolrDocument
          && matchObj.get(i) instanceof SolrDocument) {
        assertTrue(compareSolrDocument(unmarshalledObj.get(i), matchObj.get(i)));
      } else if (unmarshalledObj.get(i) instanceof SolrDocumentList
          && matchObj.get(i) instanceof SolrDocumentList) {
        assertTrue(compareSolrDocumentList(unmarshalledObj.get(i), matchObj.get(i)));
      } else if (unmarshalledObj.get(i) instanceof SolrInputDocument
          && matchObj.get(i) instanceof SolrInputDocument) {
        assertTrue(compareSolrInputDocument(unmarshalledObj.get(i), matchObj.get(i)));
      } else if (unmarshalledObj.get(i) instanceof SolrInputField
          && matchObj.get(i) instanceof SolrInputField) {
        assertTrue(assertSolrInputFieldEquals(unmarshalledObj.get(i), matchObj.get(i)));
      } else if (unmarshalledObj.get(i) instanceof float[] a
          && matchObj.get(i) instanceof float[] e) {
        assertArrayEquals(e, a, 0.000000f);
      } else if (unmarshalledObj.get(i) instanceof double[] a
          && matchObj.get(i) instanceof double[] e) {
        assertArrayEquals(e, a, 0.000000d);
      } else if (unmarshalledObj.get(i) instanceof long[] a
          && matchObj.get(i) instanceof long[] e) {
        assertArrayEquals(e, a);
      } else if (unmarshalledObj.get(i) instanceof int[] a && matchObj.get(i) instanceof int[] e) {
        assertArrayEquals(e, a);
      } else if (unmarshalledObj.get(i) instanceof short[] a
          && matchObj.get(i) instanceof short[] e) {
        assertArrayEquals(e, a);
      } else if (unmarshalledObj.get(i) instanceof boolean[] a
          && matchObj.get(i) instanceof boolean[] e) {
        assertArrayEquals(e, a);
      } else {
        assertEquals(unmarshalledObj.get(i), matchObj.get(i));
      }
    }
  }

  @Test
  public void testBackCompatForSolrDocumentWithChildDocs() throws IOException {
    try (JavaBinCodec javabin =
        new JavaBinCodec() {
          @Override
          public List<Object> readIterator(DataInputInputStream fis) throws IOException {
            return super.readIterator(fis);
          }
        }; ) {
      InputStream is = getClass().getResourceAsStream(SOLRJ_JAVABIN_BACKCOMPAT_BIN_CHILD_DOCS);
      SolrDocument sdoc = (SolrDocument) javabin.unmarshal(is);
      SolrDocument matchSolrDoc = generateSolrDocumentWithChildDocs();
      assertTrue(compareSolrDocument(sdoc, matchSolrDoc));
    } catch (IOException e) {
      throw e;
    }
  }

  @Test
  public void testForwardCompat() throws IOException {
    try (JavaBinCodec javabin = new JavaBinCodec();
        ByteArrayOutputStream os = new ByteArrayOutputStream()) {

      Object data = generateAllDataTypes();
      javabin.readMapAsNamedList(false);
      javabin.marshal(data, os);
      byte[] newFormatBytes = os.toByteArray();

      try (InputStream is = getClass().getResourceAsStream(SOLRJ_JAVABIN_BACKCOMPAT_BIN)) {
        assertNotNull(is);
        byte[] currentFormatBytes = is.readAllBytes();
        for (int i = 1;
            i < currentFormatBytes.length;
            i++) { // ignore the first byte. It is version information
          assertEquals("for i:" + i, newFormatBytes[i], currentFormatBytes[i]);
        }
      }
    }
  }

  @Test
  public void testForwardCompatForSolrDocumentWithChildDocs() throws IOException {
    SolrDocument sdoc = generateSolrDocumentWithChildDocs();
    try (JavaBinCodec javabin = new JavaBinCodec();
        ByteArrayOutputStream os = new ByteArrayOutputStream()) {
      javabin.marshal(sdoc, os);
      byte[] newFormatBytes = os.toByteArray();

      try (InputStream is =
          getClass().getResourceAsStream(SOLRJ_JAVABIN_BACKCOMPAT_BIN_CHILD_DOCS)) {
        assertNotNull(is);
        byte[] currentFormatBytes = is.readAllBytes();

        // ignore the first byte. It is version information
        for (int i = 1; i < currentFormatBytes.length; i++) {
          assertEquals(newFormatBytes[i], currentFormatBytes[i]);
        }
      }
    }
  }

  @Test
  public void testAllTypes() throws IOException {
    List<Object> obj = generateAllDataTypes();
    compareObjects((List) getObject(getBytes(obj)), (List) obj);
  }

  /** Values of an inaccessible class would be written as a string; tests should catch them. */
  @Test
  public void testNonPublicClassValue() {
    for (Object val : List.of(new NonPublicValue(), new NonPublicValueWithField())) {
      NamedList<Object> nl = new NamedList<>();
      nl.add("val", val);
      AssertionError e = expectThrows(AssertionError.class, () -> getBytes(nl));
      assertTrue(e.getMessage(), e.getMessage().contains(val.getClass().getName()));
      expectThrows(AssertionError.class, () -> Utils.writeJson(nl, new StringWriter(), false));
    }
  }

  private static class NonPublicValue {
    @Override
    public String toString() {
      return "nonPublic";
    }
  }

  private static class NonPublicValueWithField {
    @JsonProperty public String name = "nonPublicWithField";
  }

  @Test
  public void testReadMapEntryTextStreamSource() throws IOException {
    Map.Entry<Object, Object> entryFromTextDoc1 = getMapFromJavaBinCodec(SOLRJ_DOCS_1);
    Map.Entry<Object, Object> entryFromTextDoc1_clone = getMapFromJavaBinCodec(SOLRJ_DOCS_1);

    Map.Entry<Object, Object> entryFromTextDoc2 = getMapFromJavaBinCodec(SOLRJ_DOCS_2);
    Map.Entry<Object, Object> entryFromTextDoc2_clone = getMapFromJavaBinCodec(SOLRJ_DOCS_2);

    // exactly same document read twice should have same content
    assertEquals(
        "text-doc1 exactly same document read twice should have same content",
        entryFromTextDoc1,
        entryFromTextDoc1_clone);
    // doc1 and doc2 are 2 text files with different content on line 1
    assertNotEquals(
        "2 text streams with 2 different contents should be unequal",
        entryFromTextDoc2,
        entryFromTextDoc1);
    // exactly same document read twice should have same content
    assertEquals(
        "text-doc2 exactly same document read twice should have same content",
        entryFromTextDoc2,
        entryFromTextDoc2_clone);
  }

  @Test
  public void testReadMapEntryBinaryStreamSource() throws IOException {
    // now lets look at binary files
    Map.Entry<Object, Object> entryFromBinFileA =
        getMapFromJavaBinCodec(SOLRJ_JAVABIN_BACKCOMPAT_BIN);
    Map.Entry<Object, Object> entryFromBinFileA_clone =
        getMapFromJavaBinCodec(SOLRJ_JAVABIN_BACKCOMPAT_BIN);

    assertEquals("same map entry references should be equal", entryFromBinFileA, entryFromBinFileA);

    // Commenting-out this test as it may have inadvertent effect on someone changing this in future
    // but keeping this in code to make a point, that even the same exact bin file, there could be
    // sub-objects in the key or value of the maps, with types that do not implement equals and in
    // these cases equals would fail as these sub-objects would be equated on their
    // memory-references which is highly probable to be unique and hence the top-level map's equals
    // will also fail assertNotEquals("2 different references even though from same source are
    // un-equal",entryFromBinFileA,entryFromBinFileA_clone);

    // read in a different binary file and this should definitely not be equal to the other bi file
    Map.Entry<Object, Object> entryFromBinFileB =
        getMapFromJavaBinCodec(SOLRJ_JAVABIN_BACKCOMPAT_BIN_CHILD_DOCS);
    assertNotEquals(
        "2 different references from 2 different source bin streams should still be unequal",
        entryFromBinFileA,
        entryFromBinFileB);
  }

  private Map.Entry<Object, Object> getMapFromJavaBinCodec(String fileName) throws IOException {
    try (InputStream is = getClass().getResourceAsStream(fileName)) {
      try (DataInputInputStream dis = new FastInputStream(is)) {
        try (JavaBinCodec javabin = new JavaBinCodec()) {
          javabin.readMapAsNamedList(false);
          return javabin.readMapEntry(dis);
        }
      }
    }
  }

  private static Object serializeAndDeserialize(Object o) throws IOException {
    return getObject(getBytes(o));
  }

  private static byte[] getBytes(Object o) throws IOException {
    try (JavaBinCodec javabin = new JavaBinCodec();
        ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      javabin.marshal(o, baos);
      return baos.toByteArray();
    }
  }

  private static byte[] getBytes(Object o, boolean readAsCharSeq) throws IOException {
    try (JavaBinCodec javabin = new JavaBinCodec();
        ByteArrayOutputStream baos = new ByteArrayOutputStream()) {
      javabin.readStringAsCharSeq = readAsCharSeq;
      javabin.marshal(o, baos);
      return baos.toByteArray();
    }
  }

  private static Object getObjectWithMapAsNl(byte[] bytes, boolean mapAsNamedList)
      throws IOException {
    try (JavaBinCodec jbc = new JavaBinCodec()) {
      jbc.readMapAsNamedList(mapAsNamedList);
      return jbc.unmarshal(new ByteArrayInputStream(bytes));
    }
  }

  private static Object getObject(byte[] bytes) throws IOException {
    return getObjectWithMapAsNl(bytes, false);
  }

  @Test
  public void testResponseChildDocuments() throws IOException {
    SolrDocument result =
        (SolrDocument) serializeAndDeserialize(generateSolrDocumentWithChildDocs());
    assertEquals(2, result.size());
    assertEquals("1", result.getFieldValue("id"));
    assertEquals("parentDocument", result.getFieldValue("subject"));
    assertTrue(result.hasChildDocuments());

    List<SolrDocument> childDocuments = result.getChildDocuments();
    assertNotNull(childDocuments);
    assertEquals(2, childDocuments.size());
    assertEquals(2, childDocuments.get(0).size());
    assertEquals("2", childDocuments.get(0).getFieldValue("id"));
    assertEquals("foo", childDocuments.get(0).getFieldValue("cat"));

    assertEquals(2, childDocuments.get(1).size());
    assertEquals("22", childDocuments.get(1).getFieldValue("id"));
    assertEquals("bar", childDocuments.get(1).getFieldValue("cat"));
    assertFalse(childDocuments.get(1).hasChildDocuments());
    assertNull(childDocuments.get(1).getChildDocuments());

    assertTrue(childDocuments.get(0).hasChildDocuments());
    List<SolrDocument> grandChildDocuments = childDocuments.get(0).getChildDocuments();
    assertNotNull(grandChildDocuments);
    assertEquals(1, grandChildDocuments.size());
    assertEquals(1, grandChildDocuments.get(0).size());
    assertEquals("3", grandChildDocuments.get(0).getFieldValue("id"));
    assertFalse(grandChildDocuments.get(0).hasChildDocuments());
    assertNull(grandChildDocuments.get(0).getChildDocuments());
  }

  @Test
  public void testStringCaching() throws Exception {
    Map<String, Object> m = Map.of("key1", "val1", "key2", "val2");
    byte[] b1 = getBytes(m); // copy 1
    byte[] b2 = getBytes(m); // copy 2
    Map<?, ?> m1 = (Map<?, ?>) getObject(b1);
    Map<?, ?> m2 = (Map<?, ?>) getObject(b2);

    List<?> l1 = new ArrayList<>(m1.keySet());
    List<?> l2 = new ArrayList<>(m2.keySet());

    assertEquals(l1, l2);
    assertNotSame(l1.get(0), l2.get(0));
    assertNotSame(l1.get(1), l2.get(1));

    JavaBinCodec.StringCache stringCache =
        new JavaBinCodec.StringCache() {
          Map<StringBytes, String> cache = new HashMap<>();

          @Override
          protected String getFromCache(StringBytes b) {
            return cache.get(b);
          }

          @Override
          protected void putIntoCache(StringBytes b, String val) {
            cache.put(b, val);
          }
        };

    try (JavaBinCodec c1 = new JavaBinCodec(null, stringCache);
        JavaBinCodec c2 = new JavaBinCodec(null, stringCache)) {

      m1 = (Map<?, ?>) c1.unmarshal(new ByteArrayInputStream(b1));
      m2 = (Map<?, ?>) c2.unmarshal(new ByteArrayInputStream(b2));

      l1 = new ArrayList<>(m1.keySet());
      l2 = new ArrayList<>(m2.keySet());
    }
    assertEquals(l1, l2);
    assertSame(l1.get(0), l2.get(0));
    assertSame(l1.get(1), l2.get(1));
  }

  @Test
  public void testBufferSize() {
    assertEquals(512, JavaBinCodec.getBufferSize(1));
    assertEquals(512, JavaBinCodec.getBufferSize(200));
    assertEquals(512, JavaBinCodec.getBufferSize(500));
    assertEquals(512, JavaBinCodec.getBufferSize(512));
    assertEquals(1024, JavaBinCodec.getBufferSize(513));
    assertEquals(2048, JavaBinCodec.getBufferSize(1500));
  }

  public void genBinaryFiles() throws IOException {

    Object data = generateAllDataTypes();
    byte[] out = getBytes(data);
    OutputStream fs = Files.newOutputStream(Path.of(BIN_FILE_LOCATION));
    BufferedOutputStream bos = new BufferedOutputStream(fs);
    bos.write(out);
    bos.close();

    // Binary file with child documents
    SolrDocument sdoc = generateSolrDocumentWithChildDocs();
    fs = Files.newOutputStream(Path.of(BIN_FILE_LOCATION_CHILD_DOCS));
    bos = new BufferedOutputStream(fs);
    bos.write(getBytes(sdoc));
    bos.close();
  }

  private void testPerf() throws InterruptedException {
    final ArrayList<StringBytes> l = new ArrayList<>();
    Runtime.getRuntime().gc();
    printMem("before cache init");

    final JavaBinCodec.StringCache STRING_CACHE =
        new JavaBinCodec.StringCache() {
          Map<StringBytes, String> cache = new HashMap<>();

          @Override
          protected String getFromCache(StringBytes b) {
            return cache.get(b);
          }

          @Override
          protected void putIntoCache(StringBytes b, String val) {
            cache.put(b, val);
          }
        };

    byte[] bytes = new byte[0];
    StringBytes stringBytes = new StringBytes(null, 0, 0);

    for (int i = 0; i < 10000; i++) {
      String s = String.valueOf(random().nextLong());
      int end = s.length();
      int maxSize = end * 4;
      if (bytes == null || bytes.length < maxSize) bytes = new byte[maxSize];
      int sz = s.getBytes(StandardCharsets.UTF_8).length;
      STRING_CACHE.get(stringBytes.reset(bytes, 0, sz));
    }
    printMem("after cache init");

    RTimer timer = new RTimer();
    final int ITERS = 1000000;
    int THREADS = 10;

    runInThreads(
        THREADS,
        () -> {
          StringBytes stringBytes1 = new StringBytes(new byte[0], 0, 0);
          for (int i = 0; i < ITERS; i++) {
            StringBytes b = l.get(i % l.size());
            stringBytes1.reset(b.bytes, 0, b.bytes.length);
            if (STRING_CACHE.get(stringBytes1) == null) throw new RuntimeException("error");
          }
        });

    printMem("after cache test");
    System.out.println("time taken by LRUCACHE " + timer.getTime());
    timer = new RTimer();

    runInThreads(
        THREADS,
        () -> {
          String a = null;
          for (int i = 0; i < ITERS; i++) {
            StringBytes sb = l.get(i % l.size());
            a = new String(sb.bytes, StandardCharsets.UTF_8);
          }
        });

    printMem("after new string test");
    System.out.println("time taken by string creation " + timer.getTime());
  }

  private static void runInThreads(int count, Runnable runnable) throws InterruptedException {
    ArrayList<Thread> t = new ArrayList<>();
    for (int i = 0; i < count; i++) t.add(new Thread(runnable));
    for (Thread thread : t) thread.start();
    for (Thread thread : t) thread.join();
  }

  static void printMem(String head) {
    System.out.println("*************" + head + "***********");
    int mb = 1024 * 1024;
    // Getting the runtime reference from system
    Runtime runtime = Runtime.getRuntime();
    // Print used memory
    System.out.println("Used Memory:" + (runtime.totalMemory() - runtime.freeMemory()) / mb);

    // Print free memory
    System.out.println("Free Memory:" + runtime.freeMemory() / mb);
  }

  // common-case ascii
  static String str(Random r, int sz) {
    StringBuilder sb = new StringBuilder(sz);
    for (int i = 0; i < sz; i++) {
      sb.append('\n' + r.nextInt(128 - '\n'));
    }
    return sb.toString();
  }

  public static void doDecodePerf(String[] args) throws Exception {
    int arg = 0;
    int nThreads = Integer.parseInt(args[arg++]);
    int nBuffers = Integer.parseInt(args[arg++]);
    final long iter = Long.parseLong(args[arg++]);
    int cacheSz = Integer.parseInt(args[arg++]);

    Random r = new Random(0);

    final byte[][] buffers = new byte[nBuffers][];

    for (int bufnum = 0; bufnum < nBuffers; bufnum++) {
      SolrDocument sdoc = new SolrDocument();
      sdoc.put("id", "my_id_" + bufnum);
      sdoc.put("author", str(r, 10 + r.nextInt(10)));
      sdoc.put("address", str(r, 20 + r.nextInt(20)));
      sdoc.put("license", str(r, 10));
      sdoc.put("title", str(r, 5 + r.nextInt(10)));
      sdoc.put("modified_dt", r.nextInt(1000000));
      sdoc.put("creation_dt", r.nextInt(1000000));
      sdoc.put("birthdate_dt", r.nextInt(1000000));
      sdoc.put("clean", r.nextBoolean());
      sdoc.put("dirty", r.nextBoolean());
      sdoc.put("employed", r.nextBoolean());
      sdoc.put("priority", r.nextInt(100));
      sdoc.put("dependents", r.nextInt(6));
      sdoc.put("level", r.nextInt(101));
      sdoc.put("education_level", r.nextInt(10));
      // higher level of reuse for string values
      sdoc.put("state", "S" + r.nextInt(50));
      sdoc.put("country", "Country" + r.nextInt(20));
      sdoc.put("some_boolean", "" + r.nextBoolean());
      sdoc.put("another_boolean", "" + r.nextBoolean());

      buffers[bufnum] = getBytes(sdoc);
    }

    int ret = 0;
    final RTimer timer = new RTimer();
    final JavaBinCodec.StringCache stringCache;
    if (cacheSz > 0) {
      stringCache =
          new JavaBinCodec.StringCache() {
            private final Map<StringBytes, String> cache = new ConcurrentHashMap<>(cacheSz);

            @Override
            protected String getFromCache(StringBytes b) {
              return cache.get(b);
            }

            @Override
            protected void putIntoCache(StringBytes b, String val) {
              cache.put(b, val);
            }
          };
    } else {
      stringCache = null;
    }

    if (nThreads <= 0) {
      ret += doDecode(buffers, iter, stringCache);
    } else {
      runInThreads(
          nThreads,
          () -> {
            try {
              doDecode(buffers, iter, stringCache);
            } catch (IOException e) {
              log.error("exception decoding", e);
            }
          });
    }

    long n = iter * Math.max(1, nThreads);
    System.out.println("ret=" + ret + " THROUGHPUT=" + (n * 1000 / timer.getTime()));
  }

  public static int doDecode(byte[][] buffers, long iter, JavaBinCodec.StringCache stringCache)
      throws IOException {
    int ret = 0;
    int bufnum = -1;

    InputStream empty =
        new InputStream() {
          @Override
          public int read() throws IOException {
            return -1;
          }
        };

    while (--iter >= 0) {
      if (++bufnum >= buffers.length) bufnum = 0;
      byte[] buf = buffers[bufnum];
      try (JavaBinCodec javabin = new JavaBinCodec(null, stringCache)) {
        FastInputStream in = new FastInputStream(empty, buf, 0, buf.length);
        Object o = javabin.unmarshal(in);
        if (o instanceof SolrDocument) {
          ret += ((SolrDocument) o).size();
        }
      }
    }
    return ret;
  }
}
