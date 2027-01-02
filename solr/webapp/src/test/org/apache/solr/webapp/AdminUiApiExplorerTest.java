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
package org.apache.solr.webapp;

import jakarta.servlet.http.HttpServlet;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.solr.common.util.EnvUtils;
import org.junit.BeforeClass;
import org.junit.Test;
import org.openqa.selenium.By;
import org.openqa.selenium.JavascriptExecutor;

/**
 * Tests the API Explorer, the standalone Scalar page the Admin UI links to (see {@code
 * solr/webapp/scalar}): it opens in a new tab and sends requests with the Admin UI's login.
 */
public class AdminUiApiExplorerTest extends AdminUiTestBase {

  private static final String USER = "solr";
  private static final String PASS = "SolrRocks";

  @BeforeClass
  public static void serveApiExplorer() {
    if (bundleDir() == null) {
      fail(
          "No API Explorer bundle available; the Gradle build wires it via"
              + " tests.ui.scalar.bundle");
    }
    extraServlets.put("/api-explorer/*", ApiExplorerServlet.class);
    securityJson =
        "{\n"
            + "  \"authentication\": {\n"
            + "    \"blockUnknown\": true,\n"
            + "    \"class\": \"solr.BasicAuthPlugin\",\n"
            + "    \"credentials\": {\"solr\": \"IV0EHq1OnNrj6gvRCwvFwTrZ1+z1oBbnQdiVC3otuq0="
            + " Ndd7LKvVBAaZIF0QAVi1ekCfAJXr1GGfLtRUXhgrF8c=\"}\n"
            + "  },\n"
            + "  \"authorization\": {\n"
            + "    \"class\": \"solr.RuleBasedAuthorizationPlugin\",\n"
            + "    \"permissions\": [{\"name\": \"all\", \"role\": \"admin\"}],\n"
            + "    \"user-role\": {\"solr\": \"admin\"}\n"
            + "  }\n"
            + "}";
  }

  /**
   * Serves the assembled explorer (page, Scalar bundle and spec.json), which only exists in the
   * built webapp, not in the source tree the tests serve the Admin UI from.
   */
  public static class ApiExplorerServlet extends HttpServlet {
    @Override
    protected void doGet(HttpServletRequest req, HttpServletResponse resp) throws IOException {
      Path dir = bundleDir();
      String name = req.getPathInfo() == null ? "" : req.getPathInfo().substring(1);
      // Like the webapp's welcome file, serve the page for the bare directory URL.
      Path file = dir.resolve(name.isEmpty() ? "index.html" : name).normalize();
      if (!file.startsWith(dir) || !Files.isRegularFile(file)) {
        resp.sendError(HttpServletResponse.SC_NOT_FOUND);
        return;
      }
      resp.setContentType(getServletContext().getMimeType(file.getFileName().toString()));
      Files.copy(file, resp.getOutputStream());
    }
  }

  /** The assembled explorer directory from {@code tests.ui.scalar.bundle}, or null. */
  private static Path bundleDir() {
    String path = EnvUtils.getProperty("tests.ui.scalar.bundle");
    if (path == null) {
      return null;
    }
    Path dir = Path.of(path);
    return Files.isReadable(dir.resolve("standalone.js")) ? dir : null;
  }

  @Test
  public void testExplorerUsesAdminCredentials() throws Exception {
    openPage("", By.id("login"));
    setText(By.id("username"), USER);
    setText(By.id("password"), PASS);
    click(By.xpath("//div[@id='login']//button[@type='submit']"));
    waitFor(By.id("nodes-table"));

    String adminWindow = driver.getWindowHandle();
    try {
      By explorerLink = By.cssSelector("#menu #api-explorer a");
      assertEquals("_blank", waitFor(explorerLink).getDomAttribute("target"));
      // A ChromeDriver native click on this link at the bottom of the menu does not reliably
      // open the tab (a real mouse click does); a script click does.
      scriptClick(explorerLink);
      waitUntil(
          "the API Explorer should open in a new tab", () -> driver.getWindowHandles().size() > 1);
      for (String handle : driver.getWindowHandles()) {
        if (!handle.equals(adminWindow)) {
          driver.switchTo().window(handle);
        }
      }
      waitUntil(
          "the API Explorer should be a standalone page",
          () -> driver.getCurrentUrl().equals(baseUrl + "/api-explorer/"));

      By collectionsGroup =
          By.xpath(
              "//button[@aria-expanded"
                  + " and substring-after(normalize-space(.), 'Group - ')='collections']");
      By listCollections =
          By.xpath(
              "//*[self::a or self::button][.//div[contains(@class,'group/button-label')"
                  + " and contains(., 'List all collections in this Solr cluster')]]");
      if ("false".equals(waitFor(collectionsGroup).getDomAttribute("aria-expanded"))) {
        scriptClick(collectionsGroup);
      }
      scriptClick(listCollections);
      waitForPageContains("List all collections in this Solr cluster");
      // Observe the actual request and response without replacing the Solr endpoint.
      // Store only whether the credential matches, never the credential itself.
      ((JavascriptExecutor) driver)
          .executeScript(
              "const original = window.fetch;"
                  + " window.fetch = async function(input, init) {"
                  + " const request = input instanceof Request ? input : new Request(input, init);"
                  + " const response = await original.call(this, input, init);"
                  + " if (new URL(request.url).pathname === '/api/collections'"
                  + " && request.method === 'GET') {"
                  + " let collections = false;"
                  + " try { collections = Array.isArray((await response.clone().json()).collections); }"
                  + " catch (ignored) {}"
                  + " const auth = sessionStorage.getItem('auth.header');"
                  + " window.explorerResult = {status: response.status, collections: collections,"
                  + " authenticated: !!auth && request.headers.get('Authorization') === auth,"
                  + " requestedWith: request.headers.get('X-Requested-With')};"
                  + " } return response; };");
      scriptClick(
          By.xpath(
              "//button[contains(@class,'show-api-client-button') and @method='get'"
                  + " and contains(., '(get /collections)')]"));
      scriptClick(
          By.xpath(
              "//div[contains(@class,'scalar-address-bar')]//button"
                  + "[.//span[contains(., 'Send get request')]]"));
      waitUntil(
          "the explorer should receive the collections response",
          () ->
              Boolean.TRUE.equals(
                  ((JavascriptExecutor) driver).executeScript("return !!window.explorerResult;")));
      @SuppressWarnings("unchecked")
      Map<String, Object> result =
          (Map<String, Object>)
              ((JavascriptExecutor) driver).executeScript("return window.explorerResult;");
      assertEquals(200L, result.get("status"));
      assertEquals(Boolean.TRUE, result.get("collections"));
      assertEquals(Boolean.TRUE, result.get("authenticated"));
      assertEquals("XMLHttpRequest", result.get("requestedWith"));
      waitForTextContains(By.cssSelector("body"), "200 OK");
    } finally {
      for (String handle : driver.getWindowHandles()) {
        if (!handle.equals(adminWindow)) {
          driver.switchTo().window(handle).close();
        }
      }
      driver.switchTo().window(adminWindow);
      ((JavascriptExecutor) driver).executeScript("sessionStorage.clear();");
    }
  }

  private static void scriptClick(By locator) {
    ((JavascriptExecutor) driver).executeScript("arguments[0].click();", waitFor(locator));
  }
}
