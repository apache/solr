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
package org.apache.solr.security;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.solr.client.solrj.SolrRequest.METHOD.GET;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.google.common.annotations.VisibleForTesting;
import jakarta.servlet.FilterChain;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.security.InvalidKeyException;
import java.security.Principal;
import java.security.PublicKey;
import java.security.SignatureException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Enumeration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import org.apache.solr.client.solrj.jetty.HttpListenerFactory;
import org.apache.solr.client.solrj.jetty.MutableListenerFactory;
import org.apache.solr.client.solrj.request.GenericSolrRequest;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.util.ExecutorUtil;
import org.apache.solr.common.util.NamedList;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.util.CryptoKeys;
import org.eclipse.jetty.client.Request;
import org.eclipse.jetty.http.HttpHeader;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class PKIAuthenticationPlugin extends AuthenticationPlugin
    implements HttpClientBuilderPlugin {

  /**
   * Mark the current thread as a server thread and set a flag in SolrRequestInfo to indicate you
   * want to send a request as the server identity instead of as the authenticated user.
   *
   * @param enabled If true, enable the current thread to make requests with the server identity.
   * @see SolrRequestInfo#setUseServerToken(boolean)
   */
  public static void withServerIdentity(final boolean enabled) {
    SolrRequestInfo requestInfo = SolrRequestInfo.getRequestInfo();
    if (requestInfo != null) {
      requestInfo.setUseServerToken(enabled);
    }
    ExecutorUtil.setServerThreadFlag(enabled ? enabled : null);
  }

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final Map<String, PublicKey> keyCache = new ConcurrentHashMap<>();
  private final PublicKeyHandler publicKeyHandler;
  private final CoreContainer cores;
  private final LoadingCache<String, PKIHeaderData> validatedHeaderCache;
  private final LoadingCache<String, PKIHeaderData> validatedV3HeaderCache;
  private final LoadingCache<String, List<PKIHeader>> generatedTokenCache;
  private final Set<PKISignatureProfile> sendProfiles;
  private final Set<PKISignatureProfile> acceptProfiles;
  private static final int MAX_VALIDITY = Integer.getInteger("pkiauth.ttl", 10000);
  private final String myNodeName;
  private boolean interceptorRegistered = false;

  public boolean isInterceptorRegistered() {
    return interceptorRegistered;
  }

  // TODO We only use PublicKeyHandler here to gain access to the underlying keypair; let's nuke the
  // indirection and
  //  just pass in the SolrNodeKeyPair instance directly
  public PKIAuthenticationPlugin(
      CoreContainer cores, String nodeName, PublicKeyHandler publicKeyHandler) {
    this.publicKeyHandler = publicKeyHandler;
    this.cores = cores;
    myNodeName = nodeName;
    acceptProfiles = PKISignatureProfile.acceptProfiles();
    sendProfiles = PKISignatureProfile.sendProfiles();
    sendProfiles.removeIf(this::cannotSign);
    if (sendProfiles.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "This node's key cannot sign with any profile in "
              + PKISignatureProfile.SEND_PROFILES_PROP);
    }

    // Don't expire after read, because there is no reason to add the overhead of updating expiry
    // information after each read. The expiration time here doesn't matter too much, because we
    // still check the PKI Token TTL after fetching from the cache. We just want to make sure cache
    // entries are cleaned up regularly.
    validatedHeaderCache =
        Caffeine.newBuilder()
            .maximumSize(1000)
            .expireAfterWrite(MAX_VALIDITY, TimeUnit.MILLISECONDS)
            .build(this::decipherHeaderV2);
    validatedV3HeaderCache =
        Caffeine.newBuilder()
            .maximumSize(1000)
            .expireAfterWrite(MAX_VALIDITY, TimeUnit.MILLISECONDS)
            .build(this::decipherHeaderV3);
    // We must expire much earlier than the max validity, because these cached Auth tokens still
    // need to be sent to the server, which will validate the TTL. If we expire at maxValidity, the
    // TTL check will always fail before the cache entry is expired.
    long expireAfterTime = MAX_VALIDITY / 4;
    // Refreshing is done asynchronously, so we want to do it before expiration. This means that
    // requests are not synchronously blocked when generating new Auth tokens. However, the refresh
    // will only happen when the cached header is requested. Therefore, we want to give a long-ish
    // runway for requests to come in to trigger an asynchronous-refresh before expiry causes a
    // synchronous-refresh.
    long shouldRefreshTime = Math.max(1, expireAfterTime / 2);
    generatedTokenCache =
        Caffeine.newBuilder()
            .maximumSize(100)
            .refreshAfterWrite(shouldRefreshTime, TimeUnit.MILLISECONDS)
            .expireAfterWrite(expireAfterTime, TimeUnit.MILLISECONDS)
            .build(this::generateTokens);
  }

  @Override
  public void init(Map<String, Object> pluginConfig) {}

  @SuppressForbidden(reason = "Needs currentTimeMillis to compare against time in header")
  @Override
  public boolean doAuthenticate(
      HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
      throws Exception {
    // Getting the received time must be the first thing we do, processing the request can take time
    long receivedTime = System.currentTimeMillis();

    PKIHeaderData headerData;
    String headerV3 = findAcceptedHeaderV3(request);
    if (headerV3 != null) {
      headerData = validatedV3HeaderCache.get(headerV3);
    } else {
      String headerV2 =
          acceptProfiles.contains(PKISignatureProfile.V2) ? request.getHeader(HEADER_V2) : null;
      if (headerV2 == null) {
        return sendError(response, "No PKI auth header with an accepted profile was provided");
      }

      int nodeNameEnd = headerV2.indexOf(' ');
      if (nodeNameEnd <= 0) {
        // Do not log the value as it is likely gibberish
        return sendError(response, "Could not parse node name from SolrAuthV2 header.");
      }

      headerData = validatedHeaderCache.get(headerV2);
    }

    if (headerData == null) {
      return sendError(response, "Could not validate PKI header.");
    }
    long elapsed = receivedTime - headerData.timestamp;
    if (elapsed > MAX_VALIDITY) {
      return sendError(response, "Expired key request timestamp, elapsed=" + elapsed);
    }

    final Principal principal =
        "$".equals(headerData.userName)
            ? CLUSTER_MEMBER_NODE
            : new SimplePrincipal(headerData.userName);

    numAuthenticated.inc();
    filterChain.doFilter(wrapWithPrincipal(request, principal), response);
    return true;
  }

  /**
   * Set the response header errors, possibly log something and return false for failed
   * authentication
   *
   * @param response the response to set error status with
   * @param message the message to log and send back to client. do not include anything sensitive
   *     here about server state
   * @return false to chain with calls from authenticate
   */
  private boolean sendError(HttpServletResponse response, String message) throws IOException {
    numErrors.inc();
    log.error(message);
    response.setHeader(
        HttpHeader.WWW_AUTHENTICATE.asString(),
        acceptProfiles.contains(PKISignatureProfile.V2) ? HEADER_V2 : HEADER_V3);
    response.sendError(HttpServletResponse.SC_UNAUTHORIZED, message);
    return false;
  }

  public static class PKIHeaderData {
    String userName;
    long timestamp;

    @Override
    public String toString() {
      return "PKIHeaderData{" + "userName='" + userName + '\'' + ", timestamp=" + timestamp + '}';
    }
  }

  private record PKIHeader(String name, String value) {}

  private boolean cannotSign(PKISignatureProfile profile) {
    if (!profile.supportsKey(publicKeyHandler.getKeyPair().getPublicKey())) {
      log.warn(
          "This node's key is too short for PKI signature profile {}, not sending it",
          profile.getName());
      return true;
    }
    try {
      publicKeyHandler.getKeyPair().sign(profile.getAlgorithm(), new byte[0]);
      return false;
    } catch (SolrException e) {
      log.warn(
          "This node's key cannot sign with PKI signature profile {}, not sending it",
          profile.getName(),
          e);
      return true;
    }
  }

  /** Returns the first SolrAuthV3 header that has an accepted profile, or null. */
  private String findAcceptedHeaderV3(HttpServletRequest request) {
    Enumeration<String> headers = request.getHeaders(HEADER_V3);
    while (headers != null && headers.hasMoreElements()) {
      String header = headers.nextElement();
      PKISignatureProfile profile = profileOfHeaderV3(header);
      if (profile != null && acceptProfiles.contains(profile)) {
        return header;
      }
    }
    return null;
  }

  private static PKISignatureProfile profileOfHeaderV3(String header) {
    int profileEnd = header.indexOf(' ');
    PKISignatureProfile profile =
        profileEnd > 0 ? PKISignatureProfile.fromName(header.substring(0, profileEnd)) : null;
    return profile == PKISignatureProfile.V2 ? null : profile;
  }

  private PublicKey getOrFetchPublicKey(String nodeName) {
    PublicKey key = keyCache.get(nodeName);
    if (key == null) {
      log.debug("No key available for node: {} fetching now ", nodeName);
      key = fetchPublicKeyFromRemote(nodeName);
      log.debug("public key obtained {} ", key);
    }

    return key;
  }

  private PKIHeaderData decipherHeaderV2(String header) {
    return decipherHeader(PKISignatureProfile.V2, header, header);
  }

  private PKIHeaderData decipherHeaderV3(String header) {
    PKISignatureProfile profile = profileOfHeaderV3(header);
    return decipherHeader(profile, header, header.substring(profile.getName().length() + 1));
  }

  /**
   * @param header the full header value, of which all but the signature is signed
   * @param token the "node user timestamp signature" part of the header
   */
  private PKIHeaderData decipherHeader(PKISignatureProfile profile, String header, String token) {
    int nodeNameEnd = token.indexOf(' ');
    int sigStart = token.lastIndexOf(' ');
    if (nodeNameEnd <= 0 || sigStart <= nodeNameEnd) {
      log.warn("Could not parse PKI auth header");
      return null;
    }
    String nodeName = token.substring(0, nodeNameEnd);
    PublicKey key = getOrFetchPublicKey(nodeName);

    String signedData = header.substring(0, header.lastIndexOf(' '));
    String data = token.substring(0, sigStart);
    byte[] sig;
    try {
      sig = Base64.getDecoder().decode(token.substring(sigStart + 1));
    } catch (IllegalArgumentException e) {
      log.warn("Could not parse signature in PKI auth header as base64");
      return null;
    }
    PKIHeaderData rv = validateSignature(profile, signedData, data, sig, key, false);
    if (rv == null) {
      log.warn("Failed to verify signature, trying after refreshing the key ");
      key = fetchPublicKeyFromRemote(nodeName);
      rv = validateSignature(profile, signedData, data, sig, key, true);
    }

    return rv;
  }

  /**
   * @param signedData the signed part of the header
   * @param data the "node user timestamp" part of the header
   */
  private PKIHeaderData validateSignature(
      PKISignatureProfile profile,
      String signedData,
      String data,
      byte[] sig,
      PublicKey key,
      boolean isRetry) {
    if (key == null) {
      log.warn("Key is null when attempting to validate signature; skipping...");
      return null;
    }
    if (!profile.supportsKey(key)) {
      log.warn("Key is too short for PKI signature profile {}", profile.getName());
      return null;
    }

    try {
      if (CryptoKeys.verify(profile.getAlgorithm(), signedData.getBytes(UTF_8), sig, key)) {
        int timestampStart = data.lastIndexOf(' ');
        PKIHeaderData rv = new PKIHeaderData();
        String ts = data.substring(timestampStart + 1);
        try {
          rv.timestamp = Long.parseLong(ts);
        } catch (NumberFormatException e) {
          log.error("PKI auth header error, cannot parse {} as timestamp", ts);
          return null;
        }
        rv.userName = data.substring(data.indexOf(' ') + 1, timestampStart);
        return rv;
      } else {
        log.warn("Signature verification failed, signature or checksum does not match");
        return null;
      }
    } catch (InvalidKeyException | SignatureException e) {
      final String excMessage = e.getMessage();
      if (isRetry) {
        log.error("Signature validation on retry failed, likely key error: {}", excMessage);
      } else {
        log.info("Signature validation failed first attempt, likely key error: {}", excMessage);
      }
      return null;
    }
  }

  private boolean isInLiveNodes(String nodeName) {
    return cores
        .getZkController()
        .getZkStateReader()
        .getClusterState()
        .getLiveNodes()
        .contains(nodeName);
  }

  /**
   * Fetch the public key for a remote Solr node and store it in our key cache, replacing any
   * existing entries.
   *
   * @param nodename the node to fetch a key from
   * @return the public key
   */
  PublicKey fetchPublicKeyFromRemote(String nodename) {
    if (!isInLiveNodes(nodename)) {
      log.warn(
          "Unable to fetch public key for {} as it does not appear to be a Solr 'live node'",
          nodename);
      return null;
    }
    String url = cores.getZkController().getZkStateReader().getBaseUrlForNodeName(nodename);
    try {
      final var solrParams = new ModifiableSolrParams();
      solrParams.add("wt", "json");
      solrParams.add("omitHeader", "true");

      final var request = new GenericSolrRequest(GET, PublicKeyHandler.PATH, solrParams);
      log.debug("Fetching fresh public key from: {}", url);
      var solrClient = cores.getDefaultHttpSolrClient();
      NamedList<Object> resp = solrClient.requestWithBaseUrl(url, request, null);

      String key = (String) resp.get("key");
      if (key == null) {
        log.error("No key available from {}{}", url, PublicKeyHandler.PATH);
        return null;
      } else {
        log.info("New key obtained from node={}, key={}", nodename, key);
      }

      PublicKey pubKey = CryptoKeys.deserializeX509PublicKey(key);
      keyCache.put(nodename, pubKey);
      return pubKey;
    } catch (Exception e) {
      log.error("Exception trying to get public key from: {}", url, e);
      return null;
    }
  }

  @Override
  public void setup(MutableListenerFactory listenerFactory) {
    final HttpListenerFactory.RequestResponseListener listener =
        new HttpListenerFactory.RequestResponseListener() {
          private static final String CACHED_REQUEST_USER_KEY = "cachedRequestUser";

          @Override
          public void onQueued(Request request) {
            log.trace("onQueued: {}", request);
            if (cores.getAuthenticationPlugin() == null) {
              log.trace("no authentication plugin, skipping");
              return;
            }
            if (!cores.getAuthenticationPlugin().interceptInternodeRequest(request)) {
              if (log.isDebugEnabled()) {
                log.debug("{} secures this internode request", this.getClass().getSimpleName());
              }

              // The onBegin hook below (potentially) runs in a separate Jetty thread than was
              // used to submit the request.  While we're still in the submitting thread, fetch
              // the user information from the SolrRequestInfo thread local and cache it on the
              // Request so it can be accessed accurately in onBegin
              cachePreFetchedUserOnJettyRequest(request);
            } else {
              if (log.isDebugEnabled()) {
                log.debug(
                    "{} secures this internode request",
                    cores.getAuthenticationPlugin().getClass().getSimpleName());
              }
            }
          }

          @Override
          public void onBegin(Request request) {
            log.trace("onBegin: {}", request);

            final Optional<String> preFetchedUser = getUserFromJettyRequest(request);
            preFetchedUser
                .map(generatedTokenCache::get)
                .ifPresent(
                    tokens ->
                        request.headers(
                            httpFields ->
                                tokens.forEach(t -> httpFields.add(t.name(), t.value()))));
          }

          private void cachePreFetchedUserOnJettyRequest(Request request) {
            getUser().ifPresent(user -> request.attribute(CACHED_REQUEST_USER_KEY, user));
          }

          private Optional<String> getUserFromJettyRequest(Request request) {
            return Optional.ofNullable(
                (String) request.getAttributes().get(CACHED_REQUEST_USER_KEY));
          }
        };
    listenerFactory.setDelegate(() -> listener);
  }

  // Identity against the internal singleton is intentionally stricter than equals().
  @SuppressWarnings("ReferenceEquality")
  public boolean needsAuthorization(HttpServletRequest req) {
    return req.getUserPrincipal() != CLUSTER_MEMBER_NODE;
  }

  private Optional<String> getUser() {
    SolrRequestInfo reqInfo = getRequestInfo();
    if (reqInfo != null && !reqInfo.useServerToken()) {
      Principal principal = reqInfo.getUserPrincipal();
      if (principal == null) {
        log.debug("generateToken: principal is null");
        // this had a request but not authenticated
        // so we do not need to set a principal
        return Optional.empty();
      } else {
        return headerUserName(principal);
      }
    } else {
      if (!isSolrThread()) {
        // if this is not running inside a Solr threadpool (as in testcases)
        // then no need to add any header
        log.debug("generateToken: not a solr (server) thread");
        return Optional.empty();
      }
      // this request seems to be originated from Solr itself
      return Optional.of(NODE_IS_USER); // special name to denote the user is the node itself
    }
  }

  /** The user name that represents the principal in the header, if it can be represented. */
  // Identity against the internal singleton is intentionally stricter than equals().
  @SuppressWarnings("ReferenceEquality")
  private static Optional<String> headerUserName(Principal principal) {
    if (principal == CLUSTER_MEMBER_NODE) {
      return Optional.of(NODE_IS_USER);
    }
    String name = principal.getName();
    if (name == null
        || name.isBlank()
        || NODE_IS_USER.equals(name)
        || name.chars().anyMatch(Character::isISOControl)) {
      log.warn("Principal name cannot be sent in a PKI auth header, sending none");
      return Optional.empty();
    }
    return Optional.of(name);
  }

  /** Generates one header per send profile. */
  private List<PKIHeader> generateTokens(String user) {
    assert user != null;
    String s = myNodeName + " " + user + " " + Instant.now().toEpochMilli();

    List<PKIHeader> headers = new ArrayList<>(sendProfiles.size());
    for (PKISignatureProfile profile : sendProfiles) {
      boolean isV2 = profile == PKISignatureProfile.V2;
      String signedData = isV2 ? s : profile.getName() + " " + s;
      byte[] signature =
          publicKeyHandler.getKeyPair().sign(profile.getAlgorithm(), signedData.getBytes(UTF_8));
      headers.add(
          new PKIHeader(
              isV2 ? HEADER_V2 : HEADER_V3,
              signedData + " " + Base64.getEncoder().encodeToString(signature)));
    }
    return headers;
  }

  @VisibleForTesting
  void setHeader(BiConsumer<String, String> httpRequest) {
    getUser()
        .map(generatedTokenCache::get)
        .ifPresent(tokens -> tokens.forEach(t -> httpRequest.accept(t.name(), t.value())));
  }

  boolean isSolrThread() {
    return ExecutorUtil.isSolrServerThread();
  }

  SolrRequestInfo getRequestInfo() {
    return SolrRequestInfo.getRequestInfo();
  }

  @Override
  public void close() throws IOException {
    interceptorRegistered = false;
    super.close();
  }

  @VisibleForTesting
  public String getPublicKey() {
    return publicKeyHandler.getKeyPair().getPublicKeyStr();
  }

  public static final String HEADER_V2 = "SolrAuthV2";

  /** Header with value {@code <profile> <node> <user> <timestamp> <signature>}. */
  public static final String HEADER_V3 = "SolrAuthV3";

  public static final String NODE_IS_USER = "$";
  // special principal to denote the cluster member
  public static final Principal CLUSTER_MEMBER_NODE = new SimplePrincipal("$");
}
