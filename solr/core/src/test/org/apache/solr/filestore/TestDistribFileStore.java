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

package org.apache.solr.filestore;

import static org.apache.solr.client.solrj.response.JavaBinResponseParser.JAVABIN_CONTENT_TYPE_V2;
import static org.apache.solr.core.TestSolrConfigHandler.getFileContent;
import static org.hamcrest.CoreMatchers.containsString;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.KeyFactory;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.Base64;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.function.Predicate;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.solr.client.api.model.UploadToFileStoreResponse;
import org.apache.solr.client.solrj.RemoteSolrException;
import org.apache.solr.client.solrj.SolrClient;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.client.solrj.SolrServerException;
import org.apache.solr.client.solrj.request.FileStoreApi;
import org.apache.solr.client.solrj.request.V2Request;
import org.apache.solr.client.solrj.response.SimpleSolrResponse;
import org.apache.solr.cloud.MiniSolrCloudCluster;
import org.apache.solr.cloud.SolrCloudTestCase;
import org.apache.solr.common.NavigableObject;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.StrUtils;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.common.util.Utils;
import org.apache.solr.embedded.JettySolrRunner;
import org.apache.solr.util.LogLevel;
import org.apache.zookeeper.server.ByteBufferInputStream;
import org.eclipse.jetty.http.HttpHeader;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@LogLevel(
    "org.apache.solr.filestore.FileStoreAPI=DEBUG;org.apache.solr.filestore.DistribFileStore=DEBUG")
public class TestDistribFileStore extends SolrCloudTestCase {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  @Before
  public void setup() {
    System.setProperty("solr.packages.enabled", "true");
  }

  @Test
  @SuppressForbidden(reason = "singletonMap with null value is intentional")
  public void testFileStoreManagement() throws Exception {
    MiniSolrCloudCluster cluster =
        configureCluster(4)
            .withJettyConfig(jetty -> jetty.enableV2(true))
            .addConfig("conf", configset("cloud-minimal"))
            .configure();
    try {
      byte[] derFile = readFile("cryptokeys/pub_key2048.der");
      uploadKey(derFile, ClusterFileStore.KEYS_DIR + "/pub_key2048.der", cluster);

      try {
        postFile(
            cluster.getSolrClient(),
            getFileContent("runtimecode/runtimelibs.jar.bin"),
            "/package/mypkg/v1.0/runtimelibs.jar",
            sign("runtimecode/runtimelibs_v2.jar.bin"));
        fail("should have failed because of wrong signature ");
      } catch (RemoteSolrException e) {
        assertThat(e.getMessage(), containsString("Signature does not match"));
      }

      postFile(
          cluster.getSolrClient(),
          getFileContent("runtimecode/runtimelibs.jar.bin"),
          "/package/mypkg/v1.0/runtimelibs.jar",
          sign("runtimecode/runtimelibs.jar.bin"));

      UploadToFileStoreResponse rsp =
          postFile(
              cluster.getSolrClient(),
              getFileContent("runtimecode/runtimelibs.jar.bin"),
              "/package/mypkg/v1.0/runtimelibs.jar",
              sign("runtimecode/runtimelibs.jar.bin"));

      assertTrue(
          Objects.requireNonNullElse(rsp.message, "").contains("File with same metadata exists "));

      assertResponseValues(
          10,
          cluster.getSolrClient(),
          new V2Request.Builder("/cluster/filestore/metadata/package/mypkg/v1.0")
              .withMethod(SolrRequest.METHOD.GET)
              .build(),
          Map.of(
              ":files:/package/mypkg/v1.0[0]:name", "runtimelibs.jar",
              ":files:/package/mypkg/v1.0[0]:sha512",
                  "d01b51de67ae1680a84a813983b1de3b592fc32f1a22b662fc9057da5953abd1b72476388ba342cad21671cd0b805503c78ab9075ff2f3951fdf75fa16981420",
              ":files:/package/mypkg/v1.0[0]:sig[0]", sign("runtimecode/runtimelibs.jar.bin")));

      assertResponseValues(
          10,
          cluster.getSolrClient(),
          new V2Request.Builder("/cluster/filestore/metadata/package/mypkg")
              .withMethod(SolrRequest.METHOD.GET)
              .build(),
          Map.of(
              ":files:/package/mypkg[0]:name", "v1.0",
              ":files:/package/mypkg[0]:dir", "true"));

      Map<String, Object> expected =
          Map.of(
              ":files:/package/mypkg/v1.0/runtimelibs.jar:name", "runtimelibs.jar",
              ":files:/package/mypkg/v1.0/runtimelibs.jar:sha512",
                  "d01b51de67ae1680a84a813983b1de3b592fc32f1a22b662fc9057da5953abd1b72476388ba342cad21671cd0b805503c78ab9075ff2f3951fdf75fa16981420");
      checkAllNodesForFile(cluster, "/package/mypkg/v1.0/runtimelibs.jar", expected, true);
      postFile(
          cluster.getSolrClient(),
          getFileContent("runtimecode/runtimelibs_v2.jar.bin"),
          "/package/mypkg/v1.0/runtimelibs_v2.jar",
          null);
      expected =
          Map.of(
              ":files:/package/mypkg/v1.0/runtimelibs_v2.jar:name",
              "runtimelibs_v2.jar",
              ":files:/package/mypkg/v1.0/runtimelibs_v2.jar:sha512",
              "bc5ce45ad281b6a08fb7e529b1eb475040076834816570902acb6ebdd809410e31006efdeaa7f78a6c35574f3504963f5f7e4d92247d0eb4db3fc9abdda5d417");
      checkAllNodesForFile(cluster, "/package/mypkg/v1.0/runtimelibs_v2.jar", expected, false);
      expected =
          Map.of(
              ":files:/package/mypkg/v1.0",
              (Predicate<Object>)
                  o -> {
                    List<?> l = (List<?>) o;
                    assertEquals(2, l.size());
                    Set<String> expectedKeys = Set.of("runtimelibs_v2.jar", "runtimelibs.jar");
                    for (Object file : l) {
                      if (!expectedKeys.contains(Utils.getObjectByPath(file, true, "name")))
                        return false;
                    }
                    return true;
                  });
      for (JettySolrRunner jettySolrRunner : cluster.getJettySolrRunners()) {
        String baseUrl = jettySolrRunner.getBaseURLV2().toString();
        String url = baseUrl + "/cluster/filestore/metadata/package/mypkg/v1.0?wt=javabin";
        assertResponseValues(10, new Fetcher(url, jettySolrRunner), expected);
      }

      // Ensure that invalid 'getFrom' parameter causes failures
      for (JettySolrRunner jettySolrRunner : cluster.getJettySolrRunners()) {
        final var fetchReq = new FileStoreApi.FetchFile("/package/mypkg/v1.0/runtimelibs.jar2");
        fetchReq.setGetFrom("someFakeSolrNode:8983_solr");
        final var solrClient = jettySolrRunner.getSolrClient();
        final var expectedExc =
            expectThrows(
                RemoteSolrException.class,
                () -> {
                  fetchReq.process(solrClient);
                });
        assertEquals(400, expectedExc.code());
        assertThat(
            expectedExc.getMessage(), containsString("File store cannot fetch from source node"));
        assertThat(expectedExc.getMessage(), containsString("does not appear in live-nodes"));
      }

      // Delete a file whose ZooKeeper entry has already been removed.
      cluster
          .getZkClient()
          .delete(DistribFileStore.ZK_PACKAGESTORE + "/package/mypkg/v1.0/runtimelibs.jar", -1);
      JettySolrRunner j = cluster.getRandomJetty(random());
      SolrClient nodeClient = j.getSolrClient();
      new FileStoreApi.DeleteFile("/package/mypkg/v1.0/runtimelibs.jar").process(nodeClient);

      expected = Collections.singletonMap(":files:/package/mypkg/v1.0/runtimelibs.jar", null);
      checkAllNodesForFile(cluster, "/package/mypkg/v1.0/runtimelibs.jar", expected, false);

      final String filePath = "/package/mypkg/v1.0/runtimelibs_v2.jar";
      assertTrue(cluster.getZkClient().exists(DistribFileStore.ZK_PACKAGESTORE + filePath));

      final var localDelete = new FileStoreApi.DeleteFile(filePath);
      localDelete.setLocalDelete(Boolean.TRUE);
      var exc = expectThrows(RemoteSolrException.class, () -> localDelete.process(nodeClient));
      assertEquals(400, exc.code());
      assertTrue(cluster.getZkClient().exists(DistribFileStore.ZK_PACKAGESTORE + filePath));

      new FileStoreApi.DeleteFile(filePath).process(nodeClient);
      assertFalse(cluster.getZkClient().exists(DistribFileStore.ZK_PACKAGESTORE + filePath));
      expected = Collections.singletonMap(":files:" + filePath, null);
      checkAllNodesForFile(cluster, filePath, expected, false);

      // A registered file that no live node holds can still be deleted, clearing its registration.
      final String orphanPath = "/package/mypkg/v1.0/orphan.jar";
      cluster.getZkClient().makePath(DistribFileStore.ZK_PACKAGESTORE + orphanPath, true);
      new FileStoreApi.DeleteFile(orphanPath).process(nodeClient);
      assertFalse(cluster.getZkClient().exists(DistribFileStore.ZK_PACKAGESTORE + orphanPath));

      // With neither a registration nor a copy, the file does not exist.
      exc =
          expectThrows(
              RemoteSolrException.class,
              () -> new FileStoreApi.DeleteFile(orphanPath).process(nodeClient));
      assertEquals(400, exc.code());
    } finally {
      cluster.shutdown();
    }
  }

  public static void checkAllNodesForFile(
      MiniSolrCloudCluster cluster,
      String path,
      Map<String, Object> expected,
      boolean verifyContent)
      throws Exception {
    for (JettySolrRunner jettySolrRunner : cluster.getJettySolrRunners()) {
      String baseUrl = jettySolrRunner.getBaseURLV2().toString();
      String url = baseUrl + "/cluster/filestore/metadata" + path + "?wt=javabin";
      assertResponseValues(10, new Fetcher(url, jettySolrRunner), expected);

      if (verifyContent) {
        // No 'Accept' header: the endpoint must still default to the raw file bytes.
        var resp =
            jettySolrRunner
                .getSolrClient()
                .getHttpClient()
                .GET(baseUrl + "/cluster/filestore/files" + path);
        assertEquals(200, resp.getStatus());
        ByteBuffer buf = ByteBuffer.wrap(resp.getContent());
        assertEquals(
            "d01b51de67ae1680a84a813983b1de3b592fc32f1a22b662fc9057da5953abd1b72476388ba342cad21671cd0b805503c78ab9075ff2f3951fdf75fa16981420",
            DigestUtils.sha512Hex(new ByteBufferInputStream(buf)));
      }
    }
  }

  public static class Fetcher implements Callable<NavigableObject> {
    String url;
    JettySolrRunner jetty;

    public Fetcher(String s, JettySolrRunner jettySolrRunner) {
      this.url = s;
      this.jetty = jettySolrRunner;
    }

    @Override
    public NavigableObject call() throws Exception {
      // Legacy (non-Jersey) v2 endpoints select javabin via a '?wt=javabin' in the URL; Jersey
      // ones via 'Accept'.
      var resp =
          jetty
              .getSolrClient()
              .getHttpClient()
              .newRequest(url)
              .headers(h -> h.add(HttpHeader.ACCEPT, JAVABIN_CONTENT_TYPE_V2))
              .send();
      assertEquals(200, resp.getStatus());
      return NavigableObject.wrap(new JavaBinCodec().unmarshal(resp.getContent()));
    }

    @Override
    public String toString() {
      return url;
    }
  }

  public static <T extends NavigableObject> T assertResponseValues(
      Callable<T> callable, Map<String, Object> vals) throws Exception {
    return assertResponseValues(1, callable, vals);
  }

  public static NavigableObject assertResponseValues(
      int repeats, SolrClient client, SolrRequest<?> req, Map<String, Object> vals)
      throws Exception {
    Callable<NavigableObject> callable = () -> client.request(req);

    return assertResponseValues(repeats, callable, vals);
  }

  /**
   * Evaluate the given predicates or objects against the given values, obtained by running a given
   * callable. The values to verify are either predicates to evaluate directly, or strings to
   * compare for equality.
   *
   * @param repeats how many attempts to make with the Callable
   * @param callable the code to execute getting a result
   * @param vals the values to check in the result, this is a map of paths to predicates or values
   * @return the final passing result of the callable
   * @throws Exception if the callable throws an Exception, or on interrupt between retries
   */
  @SuppressWarnings({"unchecked"})
  public static <T extends NavigableObject> T assertResponseValues(
      int repeats, Callable<T> callable, Map<String, Object> vals) throws Exception {
    T rsp = null;

    for (int i = 0; i < repeats; i++) {
      if (i > 0) {
        Thread.sleep(100);
      }
      try {
        rsp = callable.call();
      } catch (Exception e) {
        if (i >= repeats - 1) throw e;
        continue;
      }
      boolean passed = true;
      for (Map.Entry<String, Object> entry : vals.entrySet()) {
        String k = entry.getKey();
        List<String> key = StrUtils.split(k, '/');

        Object val = entry.getValue();
        // TODO: This map should just be <String,Predicate> and we should instead provide a static
        // eq() method for callers
        Predicate<Object> p =
            val instanceof Predicate
                ? (Predicate<Object>) val
                : o -> {
                  String v = o == null ? null : o.toString();
                  return Objects.equals(val, v);
                };
        Object actual = rsp._get(key, null);
        // Important: check all the values, not just the first one
        passed = passed && p.test(actual);
        if (!passed && i >= repeats - 1) {
          String description = Utils.toJSONString(rsp);
          if (rsp instanceof SimpleSolrResponse) {
            description = ((SimpleSolrResponse) rsp).getResponse().jsonStr();
          }
          // we know these are unequal but call assert instead of fail() because it gives a better
          // error message
          assertEquals(
              "Failed on path " + key + " of " + description + " after attempt #" + (i + 1),
              val,
              Utils.toJSONString(actual));
        }
      }
      if (passed) {
        break;
      }
    }
    return rsp;
  }

  public static void uploadKey(byte[] bytes, String path, MiniSolrCloudCluster cluster)
      throws Exception {
    JettySolrRunner jetty = cluster.getRandomJetty(random());

    FileStoreAPI.MetaData metaData = ClusterFileStore._createJsonMetaData(bytes, null);
    DistribFileStore._persistToFile(
        jetty.getCoreContainer().getSolrHome(),
        path,
        ByteBuffer.wrap(bytes),
        ByteBuffer.wrap(Utils.toJSON(metaData)));

    final var syncReq = new FileStoreApi.SyncFile(path);
    final var syncRsp = syncReq.process(jetty.getSolrClient());
    log.info("sync resp for path {} was {}", path, syncRsp.responseHeader.status);

    checkAllNodesForFile(
        cluster,
        path,
        Map.of(":files:" + path + ":name", (Predicate<Object>) Objects::nonNull),
        false);
  }

  public static UploadToFileStoreResponse postFile(
      SolrClient client, ByteBuffer buffer, String name, String sig)
      throws SolrServerException, IOException {
    final var uploadReq = new FileStoreApi.UploadFile(name, new ByteBufferInputStream(buffer));
    if (sig != null) {
      uploadReq.setSig(List.of(sig));
    }
    final UploadToFileStoreResponse rsp = uploadReq.process(client);
    assertEquals(name, rsp.file);
    return rsp;
  }

  /**
   * Upload a file from the test classpath to the distributed file store under the given path, then
   * wait until every node in the cluster reports the expected SHA-512 for that path.
   */
  public static void postFileAndWait(
      MiniSolrCloudCluster cluster, String fname, String path, String sig) throws Exception {
    ByteBuffer fileContent = getFileContent(fname);
    @SuppressWarnings("ByteBufferBackingArray") // this is the result of a call to wrap()
    String sha512 = DigestUtils.sha512Hex(fileContent.array());

    postFile(cluster.getSolrClient(), fileContent, path, sig);

    checkAllNodesForFile(cluster, path, Map.of(":files:" + path + ":sha512", sha512), false);
  }

  /**
   * Returns the base64 SHA512withRSA signature of a classpath resource, by the 2048-bit test key
   */
  public static String sign(String fname) throws Exception {
    String pem =
        new String(readFile("cryptokeys/priv_key2048_pkcs8.pem"), StandardCharsets.UTF_8)
            .replaceAll("-----(BEGIN|END) PRIVATE KEY-----", "");
    Signature signature = Signature.getInstance("SHA512withRSA");
    signature.initSign(
        KeyFactory.getInstance("RSA")
            .generatePrivate(new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(pem))));
    signature.update(readFile(fname));
    return Base64.getEncoder().encodeToString(signature.sign());
  }

  /**
   * Read and return the contents of the file-like resource
   *
   * @param fname the name of the resource to read
   * @return the bytes of the resource
   * @throws IOException if there is an I/O error reading the contents
   */
  public static byte[] readFile(String fname) throws IOException {
    try (InputStream is = TestDistribFileStore.class.getClassLoader().getResourceAsStream(fname)) {
      return is.readAllBytes();
    }
  }
}
