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
package org.apache.solr.handler.sql;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import org.apache.calcite.config.Lex;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.comp.StreamComparator;
import org.apache.solr.client.solrj.io.stream.ExceptionStream;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.common.util.IOUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.core.SolrCore;
import org.apache.solr.handler.RequestHandlerBase;
import org.apache.solr.handler.StreamHandler;
import org.apache.solr.handler.UpdateRequestHandler;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.ContentStream;
import org.apache.solr.util.ContentStreamBase;
import org.apache.solr.util.plugin.SolrCoreAware;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SQLHandler extends RequestHandlerBase
    implements SolrCoreAware, PermissionNameProvider {

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static String defaultZkhost = null;

  static final String sqlNonCloudErrorMsg = "/sql handler only works in Solr Cloud mode";

  /** System property to override the set of request parameters forwarded to Calcite. */
  static final String ALLOWED_CONNECTION_PARAMS_PROP = "solr.sql.connection.params.allowed";

  /** Calcite configuration parameters forwarded as connection properties. */
  static final Set<String> DEFAULT_CONNECTION_PARAMS =
      Set.of(
          "caseSensitive",
          "quoting",
          "quotedCasing",
          "unquotedCasing",
          "conformance",
          "fun",
          "typeCoercion",
          "lenientOperatorLookup",
          "defaultNullCollation",
          "timeZone",
          "locale");

  /** Content types of a request body that holds the SQL statement. */
  static final Set<String> STATEMENT_BODY_CONTENT_TYPES = Set.of("application/sql", "text/plain");

  private boolean isCloud = false;

  @Override
  public void inform(SolrCore core) {
    CoreContainer coreContainer = core.getCoreContainer();

    if (coreContainer.isZooKeeperAware()) {
      defaultZkhost = coreContainer.getZkController().getZkServerAddress();
      isCloud = true;
    }

    CalciteSolrDriver.INSTANCE.setSolrClientCache(coreContainer.getSolrClientCache());
    CalciteSolrDriver.INSTANCE.setAuthorizationEnabled(
        () -> coreContainer.getAuthorizationPlugin() != null);
  }

  @Override
  public PermissionNameProvider.Name getPermissionName(AuthorizationContext request) {
    return PermissionNameProvider.Name.READ_PERM;
  }

  @Override
  public void handleRequestBody(SolrQueryRequest req, SolrQueryResponse rsp) throws Exception {
    String sql = getStatement(req);
    ModifiableSolrParams params = new ModifiableSolrParams(req.getParams());
    params = adjustParams(params);
    req.setParams(params);

    // Set defaults for parameters
    params.set("numWorkers", params.getInt("numWorkers", 1));
    params.set("aggregationMode", params.get("aggregationMode", "facet"));

    TupleStream tupleStream = null;
    try {

      if (!isCloud) {
        throw new IllegalStateException(sqlNonCloudErrorMsg);
      }

      if (sql == null) {
        throw new Exception("stmt parameter cannot be null");
      }

      String url = CalciteSolrDriver.CONNECT_STRING_PREFIX;

      Properties properties = new Properties();
      // Forward only the configured Calcite configuration parameters
      for (String param : allowedConnectionParams()) {
        String value = params.get(param);
        if (value != null) {
          properties.setProperty(param, value);
        }
      }

      // Solr-specific parameters
      properties.setProperty("aggregationMode", params.get("aggregationMode"));
      properties.setProperty("numWorkers", params.get("numWorkers"));

      // Set these last to ensure that they are set properly
      properties.setProperty("lex", Lex.MYSQL.toString());
      properties.setProperty("zk", defaultZkhost);

      String driverClass = CalciteSolrDriver.class.getCanonicalName();

      // JDBC driver requires metadata from the SQLHandler. Default to false since this adds a new
      // Metadata stream.
      boolean includeMetadata = params.getBool("includeMetadata", false);
      tupleStream = new SqlHandlerStream(url, sql, null, properties, driverClass, includeMetadata);

      tupleStream = new StreamHandler.TimerStream(new ExceptionStream(tupleStream));

      rsp.add("result-set", tupleStream);
    } catch (Exception e) {
      // Catch the SQL parsing and query transformation exceptions.
      if (tupleStream != null) {
        tupleStream.close();
      }
      log.error("Exception while SQL parsing and query transformation", e);
      rsp.add("result-set", new StreamHandler.DummyErrorStream(e));
    }
  }

  @Override
  public String getDescription() {
    return "SQLHandler";
  }

  public String getSource() {
    return null;
  }

  /*
   * Only necessary for SolrJ JDBC driver since metadata has to be passed back
   */
  private static class SqlHandlerStream extends CalciteJDBCStream {
    private final boolean includeMetadata;
    private boolean firstTuple = true;
    List<String> metadataFields = new ArrayList<>();
    Map<String, String> metadataAliases = new HashMap<>();

    SqlHandlerStream(
        String connectionUrl,
        String sqlQuery,
        StreamComparator definedSort,
        Properties connectionProperties,
        String driverClassName,
        boolean includeMetadata)
        throws IOException {
      super(connectionUrl, sqlQuery, definedSort, connectionProperties, driverClassName);

      this.includeMetadata = includeMetadata;
    }

    @Override
    public Tuple read() throws IOException {
      // Return a metadata tuple as the first tuple and then pass through to the JDBCStream.
      if (firstTuple) {
        try {
          Tuple tuple = new Tuple();

          firstTuple = false;

          ResultSetMetaData resultSetMetaData = resultSet.getMetaData();

          for (int i = 1; i <= resultSetMetaData.getColumnCount(); i++) {
            String columnName = resultSetMetaData.getColumnName(i);
            String columnLabel = resultSetMetaData.getColumnLabel(i);
            metadataFields.add(columnName);
            metadataAliases.put(columnName, columnLabel);
          }

          if (includeMetadata) {
            tuple.put("isMetadata", true);
            tuple.put("fields", metadataFields);
            tuple.put("aliases", metadataAliases);
            return tuple;
          }
        } catch (SQLException e) {
          throw new IOException(e);
        }
      }

      Tuple tuple = super.read();
      if (!tuple.EOF) {
        tuple.setFieldNames(metadataFields);
        tuple.setFieldLabels(metadataAliases);
      }
      return tuple;
    }
  }

  /**
   * Returns the statement from the {@code stmt} parameter, or from a raw request body with a
   * content type in {@link #STATEMENT_BODY_CONTENT_TYPES}. The body may not exceed {@code
   * formdataUploadLimitInKB}.
   */
  static String getStatement(SolrQueryRequest req) throws IOException {
    String stmt = req.getParams().get("stmt");
    // The raw request body; a part of a multipart request has a name
    ContentStream body = null;
    Iterable<ContentStream> streams = req.getContentStreams();
    if (streams != null) {
      for (ContentStream stream : streams) {
        if (stream.getName() == null && isStatementBody(stream.getContentType())) {
          body = stream;
          break;
        }
      }
    }
    if (body == null) {
      return stmt;
    }
    String sql = readBody(body, req.getCore().getSolrConfig().getFormUploadLimitKB());
    if (sql.isBlank()) {
      return stmt;
    }
    if (stmt != null) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "Send the SQL statement either as the 'stmt' parameter or as the request body, not both");
    }
    return sql;
  }

  private static boolean isStatementBody(String contentType) {
    String baseType = UpdateRequestHandler.baseContentType(contentType);
    return baseType != null && STATEMENT_BODY_CONTENT_TYPES.contains(baseType);
  }

  private static String readBody(ContentStream body, int limitKB) throws IOException {
    int limit = (int) Math.min(limitKB * 1024L, Integer.MAX_VALUE - 8);
    byte[] bytes;
    try (InputStream in = body.getStream()) {
      bytes = in.readNBytes(limit + 1);
    }
    if (bytes.length > limit) {
      throw new SolrException(
          SolrException.ErrorCode.BAD_REQUEST,
          "SQL statement body exceeds formdataUploadLimitInKB (" + limitKB + ")");
    }
    String charset = ContentStreamBase.getCharsetFromContentType(body.getContentType());
    return new String(
        bytes, charset == null ? StandardCharsets.UTF_8 : IOUtils.charsetForName(charset));
  }

  static Set<String> allowedConnectionParams() {
    List<String> override = EnvUtils.getPropertyAsList(ALLOWED_CONNECTION_PARAMS_PROP);
    return override != null ? Set.copyOf(override) : DEFAULT_CONNECTION_PARAMS;
  }

  private ModifiableSolrParams adjustParams(SolrParams params) {
    ModifiableSolrParams adjustedParams = new ModifiableSolrParams();
    adjustedParams.add(params);
    adjustedParams.add(CommonParams.OMIT_HEADER, "true");
    return adjustedParams;
  }
}
