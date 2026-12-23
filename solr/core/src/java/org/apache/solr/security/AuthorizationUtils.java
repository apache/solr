/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.solr.security;

import static org.apache.solr.common.cloud.ZkStateReader.COLLECTION_PROP;
import static org.apache.solr.common.params.CollectionParams.CollectionAction.CREATE;
import static org.apache.solr.common.params.CollectionParams.CollectionAction.DELETE;
import static org.apache.solr.common.params.CollectionParams.CollectionAction.RELOAD;
import static org.apache.solr.servlet.HttpSolrCall.shouldAudit;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import org.apache.http.HttpStatus;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.servlet.HttpSolrCall;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class AuthorizationUtils {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private AuthorizationUtils() {
    /* Private ctor prevents instantiation */
  }

  public static class AuthorizationFailure {
    private final int statusCode;
    private final String message;

    public AuthorizationFailure(int statusCode, String message) {
      this.statusCode = statusCode;
      this.message = message;
    }

    public int getStatusCode() {
      return statusCode;
    }

    public String getMessage() {
      return message;
    }
  }

  public static AuthorizationFailure authorize(
      HttpServletRequest servletReq,
      HttpServletResponse response,
      CoreContainer cores,
      AuthorizationContext context)
      throws IOException {
    log.debug("AuthorizationContext : {}", context);
    final AuthorizationPlugin authzPlugin = cores.getAuthorizationPlugin();
    if (authzPlugin == null) {
      return null; // A 'null' failure retval indicates success
    }
    AuthorizationResponse authResponse = authzPlugin.authorize(context);
    int statusCode = authResponse.statusCode;

    if (statusCode == AuthorizationResponse.PROMPT.statusCode) {
      @SuppressWarnings({"unchecked"})
      Map<String, String> headers =
          (Map<String, String>) servletReq.getAttribute(AuthenticationPlugin.class.getName());
      if (headers != null) {
        for (Map.Entry<String, String> e : headers.entrySet())
          response.setHeader(e.getKey(), e.getValue());
      }
      if (log.isDebugEnabled()) {
        log.debug(
            "USER_REQUIRED {} {}",
            servletReq.getHeader("Authorization"),
            servletReq.getUserPrincipal());
      }
      if (shouldAudit(cores, AuditEvent.EventType.REJECTED)) {
        cores
            .getAuditLoggerPlugin()
            .doAudit(new AuditEvent(AuditEvent.EventType.REJECTED, servletReq, context));
      }
      return new AuthorizationFailure(
          statusCode, "Authentication failed, Response code: " + statusCode);
    }
    if (statusCode == AuthorizationResponse.FORBIDDEN.statusCode) {
      if (log.isDebugEnabled()) {
        log.debug(
            "UNAUTHORIZED auth header {} context : {}, msg: {}",
            servletReq.getHeader("Authorization"),
            context,
            authResponse.getMessage()); // nowarn
      }
      if (shouldAudit(cores, AuditEvent.EventType.UNAUTHORIZED)) {
        cores
            .getAuditLoggerPlugin()
            .doAudit(new AuditEvent(AuditEvent.EventType.UNAUTHORIZED, servletReq, context));
      }
      return new AuthorizationFailure(
          statusCode, "Unauthorized request, Response code: " + statusCode);
    }
    if (!(statusCode == HttpStatus.SC_ACCEPTED) && !(statusCode == HttpStatus.SC_OK)) {
      log.warn(
          "ERROR {} during authentication: {}", statusCode, authResponse.getMessage()); // nowarn
      if (shouldAudit(cores, AuditEvent.EventType.ERROR)) {
        cores
            .getAuditLoggerPlugin()
            .doAudit(new AuditEvent(AuditEvent.EventType.ERROR, servletReq, context));
      }
      return new AuthorizationFailure(
          statusCode, "ERROR during authorization, Response code: " + statusCode);
    }

    // No failures! Audit if necessary and return
    if (shouldAudit(cores, AuditEvent.EventType.AUTHORIZED)) {
      cores
          .getAuditLoggerPlugin()
          .doAudit(new AuditEvent(AuditEvent.EventType.AUTHORIZED, servletReq, context));
    }
    return null;
  }

  /**
   * Checks that the user of {@code req} may read the given collection, or each collection an alias
   * resolves to, as a {@code /select} or {@code /export} request would be. The outcome is audited.
   * For handlers that read other collections on the user's behalf.
   *
   * @throws SolrException with the authorization failure's status code if not permitted, or
   *     FORBIDDEN if authorization is enabled and {@code req} did not come over HTTP
   */
  public static void assertCollectionReadable(SolrQueryRequest req, String collection)
      throws IOException {
    final CoreContainer cores = req.getCoreContainer();
    final AuthorizationPlugin authzPlugin = cores == null ? null : cores.getAuthorizationPlugin();
    if (authzPlugin == null) {
      return;
    }
    final HttpSolrCall call = req.getHttpSolrCall();
    if (call == null) {
      throw new SolrException(
          SolrException.ErrorCode.FORBIDDEN,
          "Cannot authorize access to collection " + collection + " outside of an HTTP request");
    }
    for (String resolved : resolveAliases(cores, collection)) {
      List<AuthorizationContext.CollectionRequest> target =
          List.of(new AuthorizationContext.CollectionRequest(resolved));
      String resource = readableResource(authzPlugin, call, target);
      // Re-check the deciding resource through authorize() so the outcome is audited once
      AuthorizationFailure failure =
          authorize(
              call.getReq(),
              call.getResponse(),
              cores,
              collectionReadContext(call, resource == null ? "/select" : resource, target));
      if (failure != null) {
        throw new SolrException(
            SolrException.ErrorCode.getErrorCode(failure.getStatusCode()), failure.getMessage());
      }
    }
  }

  /**
   * Whether the user of {@code req} may read the given collection, or each collection an alias
   * resolves to, as {@link #assertCollectionReadable} decides but without auditing. For filtering
   * what a handler lists.
   */
  public static boolean isCollectionReadable(SolrQueryRequest req, String collection) {
    final CoreContainer cores = req.getCoreContainer();
    final AuthorizationPlugin authzPlugin = cores == null ? null : cores.getAuthorizationPlugin();
    if (authzPlugin == null) {
      return true;
    }
    final HttpSolrCall call = req.getHttpSolrCall();
    if (call == null) {
      return false;
    }
    for (String resolved : resolveAliases(cores, collection)) {
      List<AuthorizationContext.CollectionRequest> target =
          List.of(new AuthorizationContext.CollectionRequest(resolved));
      if (readableResource(authzPlugin, call, target) == null) {
        return false;
      }
    }
    return true;
  }

  private static List<String> resolveAliases(CoreContainer cores, String collection) {
    return cores.isZooKeeperAware()
        ? cores.getAliases().resolveAliases(collection)
        : List.of(collection);
  }

  /** The first of {@code /select} and {@code /export} the user may read, or null if neither. */
  private static String readableResource(
      AuthorizationPlugin authzPlugin,
      HttpSolrCall call,
      List<AuthorizationContext.CollectionRequest> target) {
    for (String resource : List.of("/select", "/export")) {
      int status = authzPlugin.authorize(collectionReadContext(call, resource, target)).statusCode;
      // 200 OK or 202 Accepted, the success codes authorize() accepts
      if (status == 200 || status == 202) {
        return resource;
      }
    }
    return null;
  }

  /**
   * A READ context for the given collections and resource on behalf of the user of {@code call}, as
   * if they had sent that request directly. The handler of {@code call} is kept so predefined
   * permissions still match.
   */
  private static AuthorizationContext collectionReadContext(
      HttpSolrCall call,
      String resource,
      List<AuthorizationContext.CollectionRequest> collections) {
    return new HttpServletAuthorizationContext(call.getReq()) {
      @Override
      public SolrParams getParams() {
        return new ModifiableSolrParams();
      }

      @Override
      public List<CollectionRequest> getCollectionRequests() {
        return collections;
      }

      @Override
      public String getResource() {
        return resource;
      }

      @Override
      public RequestType getRequestType() {
        return RequestType.READ;
      }

      @Override
      public Object getHandler() {
        return call.getHandler();
      }
    };
  }

  public static List<AuthorizationContext.CollectionRequest> getCollectionRequests(
      String path, List<String> collectionNames, SolrParams params) {
    final ArrayList<AuthorizationContext.CollectionRequest> collectionRequests = new ArrayList<>();
    if (collectionNames != null) {
      for (String collection : collectionNames) {
        collectionRequests.add(new AuthorizationContext.CollectionRequest(collection));
      }
    }

    // Extract collection name from the params in case of a Collection Admin request
    if (path.equals("/admin/collections")) {
      if (CREATE.isEqual(params.get("action"))
          || RELOAD.isEqual(params.get("action"))
          || DELETE.isEqual(params.get("action")))
        collectionRequests.add(new AuthorizationContext.CollectionRequest(params.get("name")));
      else if (params.get(COLLECTION_PROP) != null)
        collectionRequests.add(
            new AuthorizationContext.CollectionRequest(params.get(COLLECTION_PROP)));
    }

    return collectionRequests;
  }
}
