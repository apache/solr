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

package org.apache.solr.handler.export;

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.lang.invoke.MethodHandles;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.commons.io.output.ProxyOutputStream;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.SortedDocValues;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.Sort;
import org.apache.lucene.search.SortField;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.FixedBitSet;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.stream.StreamContext;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpression;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpressionNamedParameter;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpressionParser;
import org.apache.solr.client.solrj.io.stream.expr.StreamFactory;
import org.apache.solr.client.solrj.response.JavaBinResponseParser;
import org.apache.solr.common.IteratorWriter;
import org.apache.solr.common.MapWriter;
import org.apache.solr.common.MapWriter.EntryWriter;
import org.apache.solr.common.PushWriter;
import org.apache.solr.common.SolrDocument;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.params.StreamParams;
import org.apache.solr.common.util.JavaBinCodec;
import org.apache.solr.common.util.SimpleOrderedMap;
import org.apache.solr.core.SolrCore;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.JSONResponseWriter;
import org.apache.solr.response.JacksonJsonWriter;
import org.apache.solr.response.JavaBinResponseWriter;
import org.apache.solr.response.QueryResponseWriter;
import org.apache.solr.response.ResultContext;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.response.transform.DocTransformer;
import org.apache.solr.schema.BoolField;
import org.apache.solr.schema.DateValueFieldType;
import org.apache.solr.schema.DoubleValueFieldType;
import org.apache.solr.schema.FieldType;
import org.apache.solr.schema.FloatValueFieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.schema.IntValueFieldType;
import org.apache.solr.schema.LongValueFieldType;
import org.apache.solr.schema.SchemaField;
import org.apache.solr.schema.SortableTextField;
import org.apache.solr.schema.StrField;
import org.apache.solr.search.DocIterationInfo;
import org.apache.solr.search.DocList;
import org.apache.solr.search.DocValuesIteratorCache;
import org.apache.solr.search.ExportQParserPlugin.ExportQuery;
import org.apache.solr.search.ReturnFields;
import org.apache.solr.search.SolrIndexSearcher;
import org.apache.solr.search.SolrReturnFields;
import org.apache.solr.search.SortSpec;
import org.apache.solr.search.SyntaxError;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Prepares and writes the documents requested by /export requests
 *
 * <p>{@link ExportWriter} gathers and sorts the documents for a core using "stream sorting".
 *
 * <p>Stream sorting works by repeatedly processing and modifying a bitmap of matching documents.
 * Each pass over a segment bitmap identifies up to {@link #MAX_SEGMENT_QUEUE_SIZE} smallest docs
 * that haven't been sent yet and stores them in a Priority Queue. They are then exported (written
 * across the wire) and marked as sent (unset in the bitmap). This process repeats until all
 * matching documents have been sent.
 */
public class ExportWriter implements SolrCore.RawWriter, Closeable {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * @deprecated The export handler ignores the batchSize request parameter.
   */
  @Deprecated public static final String BATCH_SIZE_PARAM = "batchSize";

  public static final String QUEUE_SIZE_PARAM = "queueSize";
  public static final String INCLUDE_STORED_FIELDS_PARAM = "includeStoredFields";

  /** Maximum number of sort candidates retained per segment. */
  public static final int MAX_SEGMENT_QUEUE_SIZE = 30_000;

  /**
   * @deprecated Use {@link #MAX_SEGMENT_QUEUE_SIZE} for the segment sort limit.
   */
  @Deprecated public static final int DEFAULT_BATCH_SIZE = MAX_SEGMENT_QUEUE_SIZE;

  public static final int DEFAULT_QUEUE_SIZE = 150000;
  private static final FieldWriter EMPTY_FIELD_WRITER =
      new FieldWriter() {
        @Override
        public void write(SortDoc sortDoc, LeafReaderContext readerContext, EntryWriter out) {
          // do nothing
        }
      };

  private OutputStreamWriter respWriter;
  final SolrQueryRequest req;
  final SolrQueryResponse res;
  final StreamContext initialStreamContext;
  final SolrMetricsContext solrMetricsContext;
  final String metricsPath;
  // The max combined size of the segment level priority queues.
  private int priorityQueueSize;
  StreamExpression streamExpression;
  StreamContext streamContext;
  SolrReturnFields returnFields;
  List<FieldWriter> fieldWriters;
  DocTransformer transformer;
  int totalHits = 0;
  FixedBitSet[] sets = null;
  PushWriter writer;
  private String wt;

  public ExportWriter(
      SolrQueryRequest req,
      SolrQueryResponse res,
      String wt,
      StreamContext initialStreamContext,
      SolrMetricsContext solrMetricsContext,
      String metricsPath) {
    this.req = req;
    this.res = res;
    this.wt = wt;
    this.initialStreamContext = initialStreamContext;
    this.solrMetricsContext = solrMetricsContext;
    this.metricsPath = metricsPath;
    this.priorityQueueSize = req.getParams().getInt(QUEUE_SIZE_PARAM, DEFAULT_QUEUE_SIZE);
  }

  @Override
  public String getContentType() {
    if ("javabin".equals(wt)) {
      return JavaBinResponseParser.JAVABIN_CONTENT_TYPE;
    } else return "json";
  }

  @Override
  public void close() throws IOException {
    if (writer != null) {
      try {
        writer.close();
      } catch (Throwable t) {
        // We're going to sit on this.
      }
    }
    if (respWriter != null) {
      try {
        respWriter.flush();
        respWriter.close();
      } catch (Throwable t) {

      }
    }
  }

  protected void writeException(Exception e, PushWriter w, boolean logException)
      throws IOException {
    w.writeMap(
        mw -> {
          mw.put("responseHeader", Map.of("status", 400))
              .put(
                  "response",
                  Map.of(
                      "numFound",
                      0,
                      "docs",
                      List.of(Map.of("EXCEPTION", String.valueOf(e.getMessage())))));
        });
    if (logException) {
      log.error("Exception", e);
    }
  }

  @Override
  public void write(OutputStream os) throws IOException {
    ResponseSink sink = new ResponseSink(os);
    try {
      _write(sink);
    } catch (IOException | RuntimeException e) {
      // Serializers may wrap the sink's exception, so check the sink and not the exception type.
      if (!sink.disconnected) throw e;
    }
  }

  /**
   * Remembers whether the client closed the response. Only EOF from the sink indicates a
   * disconnect, since reading index data can also hit EOF.
   */
  private static final class ResponseSink extends ProxyOutputStream {
    private boolean disconnected;

    ResponseSink(OutputStream os) {
      super(os);
    }

    @Override
    protected void handleIOException(IOException e) throws IOException {
      if (e instanceof EOFException) disconnected = true;
      throw e;
    }
  }

  private void _write(OutputStream os) throws IOException {
    QueryResponseWriter rw = req.getCore().getResponseWriters().get(wt);
    if (rw instanceof JacksonJsonWriter) {
      writer = ((JacksonJsonWriter) rw).getWriter(os, req, res);
    } else if (rw instanceof JavaBinResponseWriter) {
      // todo add support for other writers after testing
      writer = new JavaBinCodec(os, null);
    } else {
      respWriter = new OutputStreamWriter(os, StandardCharsets.UTF_8);
      writer = JSONResponseWriter.getPushWriter(respWriter, req, res);
    }
    Exception exception = res.getException();
    if (exception != null) {
      if (!(exception instanceof IgnoreException)) {
        writeException(exception, writer, false);
      }
      return;
    }

    SolrRequestInfo info = SolrRequestInfo.getRequestInfo();
    SortSpec sortSpec = info.getResponseBuilder().getSortSpec();

    if (sortSpec == null) {
      writeException(
          (new IOException(new SyntaxError("No sort criteria was provided."))), writer, true);
      return;
    }

    SolrIndexSearcher searcher = req.getSearcher();
    Sort sort = searcher.weightSort(sortSpec.getSort());

    if (sort == null) {
      writeException(
          (new IOException(new SyntaxError("No sort criteria was provided."))), writer, true);
      return;
    }

    if (sort != null && sort.needsScores()) {
      writeException(
          (new IOException(new SyntaxError("Scoring is not currently supported with xsort."))),
          writer,
          true);
      return;
    }

    // Set by the collector of the xport query. It does not run if the index is empty, or if the
    // search ends early, for example because of a query limit.
    sets = (FixedBitSet[]) req.getContext().get("export");
    if (sets != null) {
      totalHits = (Integer) req.getContext().get("totalHits");
    } else if (searcher.maxDoc() > 0) {
      Exception e =
          info.getResponseBuilder().getRankQuery() instanceof ExportQuery
              ? new IOException(
                  "No documents were collected for export, the search may have exceeded a query limit")
              : new IOException(
                  new SyntaxError("xport RankQuery is required for xsort: rq={!xport}"));
      writeException(e, writer, true);
      return;
    }
    SolrParams params = req.getParams();

    if (params.get(CommonParams.FL) == null) {
      writeException(
          (new IOException(new SyntaxError("export field list (fl) must be specified."))),
          writer,
          true);
      return;
    }

    try {
      returnFields = new SolrReturnFields(req);
    } catch (Exception e) {
      writeException(e, writer, true);
      return;
    }

    if (returnFields.returnsScore()) {
      writeException(
          (new IOException(new SyntaxError("Scoring is not currently supported with xsort."))),
          writer,
          true);
      return;
    }

    try {
      fieldWriters = getFieldWriters(returnFields, req);
      transformer = returnFields.getTransformer();
      if (transformer != null) {
        transformer.setContext(
            new ExportResultContext(
                returnFields, searcher, info.getResponseBuilder().getQuery(), req));
      }
      // Reject unsupported sort fields while an error response can still be written.
      getSortDoc(searcher, sort.getSort());
    } catch (Exception e) {
      writeException(e, writer, true);
      return;
    }

    String expr = params.get(StreamParams.EXPR);
    if (expr != null) {
      StreamFactory streamFactory = initialStreamContext.getStreamFactory();
      streamFactory.withDefaultSort(params.get(CommonParams.SORT));
      try {
        StreamExpression expression = StreamExpressionParser.parse(expr);
        if (streamFactory.isEvaluator(expression)) {
          streamExpression = new StreamExpression(StreamParams.TUPLE);
          streamExpression.addParameter(
              new StreamExpressionNamedParameter(StreamParams.RETURN_VALUE, expression));
        } else {
          streamExpression = expression;
        }
      } catch (Exception e) {
        writeException(e, writer, true);
        return;
      }
      streamContext = new StreamContext();
      streamContext.setRequestParams(params);
      streamContext.setLocal(true);

      streamContext.workerID = 0;
      streamContext.numWorkers = 1;
      streamContext.setSolrClientCache(initialStreamContext.getSolrClientCache());
      streamContext.setModelCache(initialStreamContext.getModelCache());
      streamContext.setObjectCache(initialStreamContext.getObjectCache());
      streamContext.put("core", req.getCore().getName());
      streamContext.put("solr-core", req.getCore());
      streamContext.put(CommonParams.SORT, params.get(CommonParams.SORT));
    }

    try {
      writer.writeMap(
          m -> {
            m.put("responseHeader", Map.of("status", 0));
            m.put(
                "response",
                (MapWriter)
                    mw -> {
                      mw.put("numFound", totalHits);
                      mw.put("docs", (IteratorWriter) iw -> writeDocs(req, os, iw, sort));
                    });
          });
    } catch (EOFException e) {
      throw new IOException("Unexpected EOF reading export data", e);
    } finally {
      streamContext = null;
    }
  }

  private TupleStream openTupleStream() throws IOException {
    StreamFactory streamFactory = (StreamFactory) initialStreamContext.getStreamFactory().clone();
    // Set the sort in the stream factory so it can be used during initialization.
    streamFactory.withDefaultSort(((String) streamContext.get(CommonParams.SORT)));
    TupleStream tupleStream = streamFactory.constructStream(streamExpression);
    try {
      tupleStream.setStreamContext(streamContext);
      tupleStream.open();
      return tupleStream;
    } catch (Exception openFailure) {
      try {
        tupleStream.close();
      } catch (Exception closeFailure) {
        if (!closeFailure.equals(openFailure)) openFailure.addSuppressed(closeFailure);
      }
      throw openFailure;
    }
  }

  protected void writeDocs(
      SolrQueryRequest req, OutputStream os, IteratorWriter.ItemWriter writer, Sort sort)
      throws IOException {
    List<LeafReaderContext> leaves = req.getSearcher().getTopReaderContext().leaves();
    final SortDoc proto;
    final MergeIterator docs;
    try {
      proto = getSortDoc(req.getSearcher(), sort.getSort());
      // This already reads and sorts the first documents of each segment.
      docs = getMergeIterator(leaves, sets, proto);
    } catch (Exception e) {
      log.error("Export failed", e);
      writeFailure(Tuple.EXCEPTION(e.toString(), true), writer);
      return;
    }
    try (ExportBuffers buffers = new ExportBuffers(proto, totalHits, docs)) {
      if (streamExpression != null) {
        streamContext.put(
            ExportWriterStream.INPUT_KEY, new ExportWriterStream.Input(buffers, this, leaves));
        writeExpression(writer);
      } else {
        writeSortedDocs(buffers, leaves, writer);
      }
    }
  }

  private void writeSortedDocs(
      ExportBuffers buffers, List<LeafReaderContext> leaves, IteratorWriter.ItemWriter writer)
      throws IOException {
    while (true) {
      final SortDoc doc;
      try {
        doc = buffers.next();
      } catch (IOException e) {
        writeFailure(Tuple.EXCEPTION(e.toString(), true), writer);
        return;
      }
      if (doc == null) return;
      writer.add((MapWriter) ew -> writeDoc(doc, leaves, ew, fieldWriters));
    }
  }

  /** Ends the documents with an EXCEPTION tuple, as the response status may already be sent. */
  void writeFailure(Tuple exception, IteratorWriter.ItemWriter writer) throws IOException {
    writer.add(exception);
  }

  /** Not logged as an error, because an invalid expression is a mistake of the client. */
  private void writeExpressionFailure(Exception e, IteratorWriter.ItemWriter writer)
      throws IOException {
    if (log.isDebugEnabled()) {
      log.debug("Export expression failed", e);
    }
    writeFailure(Tuple.EXCEPTION(e, true), writer);
  }

  private void writeExpression(IteratorWriter.ItemWriter writer) throws IOException {
    final TupleStream stream;
    try {
      stream = openTupleStream();
    } catch (Exception e) {
      writeExpressionFailure(e, writer);
      return;
    }
    final boolean complete;
    try {
      complete = writeTuples(stream, writer);
    } catch (Throwable writeFailure) {
      try {
        stream.close();
      } catch (Exception closeFailure) {
        if (closeFailure != writeFailure) writeFailure.addSuppressed(closeFailure);
      }
      throw writeFailure;
    }
    try {
      stream.close();
    } catch (Exception e) {
      if (complete) {
        writeExpressionFailure(e, writer);
      } else if (log.isDebugEnabled()) {
        log.debug("Closing a failed export expression also failed", e);
      }
    }
  }

  /** Returns false if the last tuple written reports a failure. */
  private boolean writeTuples(TupleStream stream, IteratorWriter.ItemWriter writer)
      throws IOException {
    while (true) {
      final Tuple tuple;
      try {
        if (Thread.currentThread().isInterrupted()) {
          throw new InterruptedIOException("Export expression interrupted");
        }
        tuple = stream.read();
      } catch (Exception e) {
        writeExpressionFailure(e, writer);
        return false;
      }
      if (tuple == null || (tuple.EOF && !tuple.EXCEPTION)) return true;
      writer.add(tuple);
      if (tuple.EOF) return false;
    }
  }

  void writeDoc(
      SortDoc sortDoc, List<LeafReaderContext> leaves, EntryWriter ew, List<FieldWriter> writers)
      throws IOException {
    int ord = sortDoc.ord;
    LeafReaderContext context = leaves.get(ord);
    if (transformer == null) {
      for (FieldWriter fieldWriter : writers) {
        fieldWriter.write(sortDoc, context, ew);
      }
      return;
    }

    SolrDocument doc = new SolrDocument();
    EntryWriter docWriter =
        new EntryWriter() {
          @Override
          public EntryWriter put(CharSequence k, Object v) {
            doc.setField(k.toString(), materialize(v));
            return this;
          }
        };
    for (FieldWriter fieldWriter : writers) {
      fieldWriter.write(sortDoc, context, docWriter);
    }
    transformer.transform(doc, sortDoc.docBase + sortDoc.docId, DocIterationInfo.NONE);
    for (Map.Entry<String, Object> entry : doc) {
      if (returnFields.returnsField(entry.getKey())) {
        ew.put(entry.getKey(), entry.getValue());
      }
    }
  }

  /** Converts lazily written values to plain Java objects that can outlive the write call. */
  static Object materialize(Object v) {
    if (v instanceof IteratorWriter iteratorWriter) {
      List<Object> lst = new ArrayList<>();
      iteratorWriter.toList(lst);
      return lst;
    } else if (v instanceof MapWriter mapWriter) {
      return new SimpleOrderedMap<>(mapWriter);
    }
    return v;
  }

  List<FieldWriter> getFieldWriters(SolrReturnFields solrReturnFields, SolrQueryRequest req)
      throws IOException {
    DocValuesIteratorCache dvIterCache = new DocValuesIteratorCache(req.getSearcher(), false);
    boolean includeStoredFields = req.getParams().getBool(INCLUDE_STORED_FIELDS_PARAM, false);

    List<FieldWriter> writers = new ArrayList<>();
    Set<SchemaField> docValueFields = new LinkedHashSet<>();
    Map<String, SchemaField> storedFields = new LinkedHashMap<>();

    for (String field : req.getSearcher().getFieldNames()) {
      if (!solrReturnFields.loadsField(field)) {
        continue;
      }
      SchemaField schemaField = req.getSchema().getField(field);
      FieldType fieldType = schemaField.getType();

      if (canUseDocValues(schemaField, fieldType)) {
        // Prefer DocValues when available
        docValueFields.add(schemaField);
      } else if (schemaField.stored()) {
        // Field is stored-only (no usable DocValues)
        if (includeStoredFields) {
          storedFields.put(field, schemaField);
        } else if (solrReturnFields.loadsFieldExplicitly(field)) {
          // Explicitly requested field without DocValues and includeStoredFields=false
          throw new IOException(
              schemaField
                  + " must have DocValues to use this feature. "
                  + "Try setting includeStoredFields=true to retrieve this field from stored values.");
        }
        // Else: glob matched stored-only field without includeStoredFields - silently skip
      } else if (solrReturnFields.loadsFieldExplicitly(field)) {
        // Explicitly requested field that has neither DocValues nor stored
        if (fieldType instanceof SortableTextField && !schemaField.useDocValuesAsStored()) {
          throw new IOException(
              schemaField + " Must have useDocValuesAsStored='true' to be used with export writer");
        } else {
          throw new IOException(
              schemaField + " must have DocValues or be stored to use this feature.");
        }
      }
      // Else: glob matched field with neither DocValues nor stored - silently skip
    }

    for (SchemaField schemaField : docValueFields) {
      String field = schemaField.getName();
      boolean multiValued = schemaField.multiValued();
      FieldType fieldType = schemaField.getType();
      FieldWriter writer;

      if (schemaField.stored() && !storedFields.isEmpty()) {
        // if we're reading StoredFields *anyway*, then we might as well avoid this extra DV lookup
        storedFields.put(field, schemaField);
        continue;
      }

      DocValuesIteratorCache.FieldDocValuesSupplier docValuesCache = dvIterCache.getSupplier(field);

      if (docValuesCache == null) {
        writer = EMPTY_FIELD_WRITER;
      } else if (fieldType instanceof IntValueFieldType) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, true, docValuesCache);
        } else {
          writer = new IntFieldWriter(field, docValuesCache);
        }
      } else if (fieldType instanceof LongValueFieldType) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, true, docValuesCache);
        } else {
          writer = new LongFieldWriter(field, docValuesCache);
        }
      } else if (fieldType instanceof FloatValueFieldType) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, true, docValuesCache);
        } else {
          writer = new FloatFieldWriter(field, docValuesCache);
        }
      } else if (fieldType instanceof DoubleValueFieldType) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, true, docValuesCache);
        } else {
          writer = new DoubleFieldWriter(field, docValuesCache);
        }
      } else if (fieldType instanceof StrField || fieldType instanceof SortableTextField) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, false, docValuesCache);
        } else {
          writer = new StringFieldWriter(field, fieldType, docValuesCache);
        }
      } else if (fieldType instanceof DateValueFieldType) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, false, docValuesCache);
        } else {
          writer = new DateFieldWriter(field, docValuesCache);
        }
      } else if (fieldType instanceof BoolField) {
        if (multiValued) {
          writer = new MultiFieldWriter(field, fieldType, schemaField, true, docValuesCache);
        } else {
          writer = new BoolFieldWriter(field, fieldType, docValuesCache);
        }
      } else {
        throw new IOException(
            "Export fields must be one of the following types: int,float,long,double,string,date,boolean,SortableText");
      }
      writers.add(writer);
    }

    if (!storedFields.isEmpty()) {
      writers.add(new StoredFieldsWriter(storedFields));
    }

    return writers;
  }

  /** Context for transformers in {@code fl}; there is no {@link DocList} when exporting. */
  private static final class ExportResultContext extends ResultContext {
    private final ReturnFields returnFields;
    private final SolrIndexSearcher searcher;
    private final Query query;
    private final SolrQueryRequest req;

    ExportResultContext(
        ReturnFields returnFields, SolrIndexSearcher searcher, Query query, SolrQueryRequest req) {
      this.returnFields = returnFields;
      this.searcher = searcher;
      this.query = query;
      this.req = req;
    }

    @Override
    public DocList getDocList() {
      return null;
    }

    @Override
    public ReturnFields getReturnFields() {
      return returnFields;
    }

    @Override
    public SolrIndexSearcher getSearcher() {
      return searcher;
    }

    @Override
    public Query getQuery() {
      return query;
    }

    @Override
    public SolrQueryRequest getRequest() {
      return req;
    }
  }

  private static boolean canUseDocValues(SchemaField schemaField, FieldType fieldType) {
    return schemaField.hasDocValues()
        // Special handling for SortableTextField: unlike other field types, it requires
        // useDocValuesAsStored=true to be included via glob patterns in /export. This
        // matches the behavior of /select (which requires useDocValuesAsStored=true for
        // all globbed fields) and avoids performance issues. The requirement cannot be
        // extended to other field types in /export for backward compatibility reasons.
        && (!(fieldType instanceof SortableTextField) || schemaField.useDocValuesAsStored());
  }

  SortDoc getSortDoc(SolrIndexSearcher searcher, SortField[] sortFields) throws IOException {
    SortValue[] sortValues = new SortValue[sortFields.length];
    IndexSchema schema = searcher.getSchema();
    for (int i = 0; i < sortFields.length; ++i) {
      SortField sf = sortFields[i];
      String field = sf.getField();
      boolean reverse = sf.getReverse();
      SchemaField schemaField = schema.getField(field);
      FieldType ft = schemaField.getType();

      if (!schemaField.hasDocValues()) {
        throw new IOException(field + " must have DocValues to use this feature.");
      }

      if (ft instanceof SortableTextField && !schemaField.useDocValuesAsStored()) {
        throw new IOException(
            schemaField + " Must have useDocValuesAsStored='true' to be used with export writer");
      }

      if (ft instanceof IntValueFieldType) {
        if (reverse) {
          sortValues[i] = new IntValue(field, new IntComp.IntDesc());
        } else {
          sortValues[i] = new IntValue(field, new IntComp.IntAsc());
        }
      } else if (ft instanceof FloatValueFieldType) {
        if (reverse) {
          sortValues[i] = new FloatValue(field, new FloatComp.FloatDesc());
        } else {
          sortValues[i] = new FloatValue(field, new FloatComp.FloatAsc());
        }
      } else if (ft instanceof DoubleValueFieldType) {
        if (reverse) {
          sortValues[i] = new DoubleValue(field, new DoubleComp.DoubleDesc());
        } else {
          sortValues[i] = new DoubleValue(field, new DoubleComp.DoubleAsc());
        }
      } else if (ft instanceof LongValueFieldType) {
        if (reverse) {
          sortValues[i] = new LongValue(field, new LongComp.LongDesc());
        } else {
          sortValues[i] = new LongValue(field, new LongComp.LongAsc());
        }
      } else if (ft instanceof StrField || ft instanceof SortableTextField) {
        LeafReader reader = searcher.getSlowAtomicReader();
        SortedDocValues vals = reader.getSortedDocValues(field);
        if (reverse) {
          sortValues[i] = new StringValue(vals, field, new IntComp.IntDesc());
        } else {
          sortValues[i] = new StringValue(vals, field, new IntComp.IntAsc());
        }
      } else if (ft instanceof DateValueFieldType) {
        if (reverse) {
          sortValues[i] = new LongValue(field, new LongComp.LongDesc());
        } else {
          sortValues[i] = new LongValue(field, new LongComp.LongAsc());
        }
      } else if (ft instanceof BoolField) {
        // This is a bit of a hack, but since the boolean field stores ByteRefs, just like Strings
        // _and_ since "F" happens to sort before "T" (thus false sorts "less" than true)
        // we can just use the existing StringValue here.
        LeafReader reader = searcher.getSlowAtomicReader();
        SortedDocValues vals = reader.getSortedDocValues(field);
        if (reverse) {
          sortValues[i] = new StringValue(vals, field, new IntComp.IntDesc());
        } else {
          sortValues[i] = new StringValue(vals, field, new IntComp.IntAsc());
        }
      } else {
        throw new IOException(
            "Sort fields must be one of the following types: int,float,long,double,string,date,boolean,SortableText");
      }
    }
    // SingleValueSortDoc etc are specialized classes which don't have array lookups. On
    // benchmarking large datasets, this is faster than the using an array in SortDoc. So upto 4
    // sort fields we still want to keep specialized classes. SOLR-12616 has more details
    if (sortValues.length == 1) {
      return new SingleValueSortDoc(sortValues[0]);
    } else if (sortValues.length == 2) {
      return new DoubleValueSortDoc(sortValues[0], sortValues[1]);
    } else if (sortValues.length == 3) {
      return new TripleValueSortDoc(sortValues[0], sortValues[1], sortValues[2]);
    } else if (sortValues.length == 4) {
      return new QuadValueSortDoc(sortValues[0], sortValues[1], sortValues[2], sortValues[3]);
    }
    return new SortDoc(sortValues);
  }

  static class MergeIterator implements ExportBuffers.Source {
    private TreeSet<SortDoc> set = new TreeSet<>();
    private SegmentIterator[] segmentIterators;
    private SortDoc outDoc;

    public MergeIterator(SegmentIterator[] segmentIterators, SortDoc proto) throws IOException {
      outDoc = proto.copy();
      this.segmentIterators = segmentIterators;
      for (int i = 0; i < segmentIterators.length; i++) {
        SortDoc sortDoc = segmentIterators[i].next();
        if (sortDoc != null) {
          set.add(sortDoc);
        }
      }
    }

    /*
     * Merge sorts the SortDocs from Segment Iterators
     * Returns null when all docs are iterated.
     */

    @Override
    public SortDoc next() throws IOException {
      SortDoc sortDoc = set.pollLast();
      // We've exhausted all documents
      if (sortDoc == null) {
        return null;
      } else {
        outDoc.setValues(sortDoc);
      }

      SortDoc nextDoc = segmentIterators[sortDoc.ord].next();
      if (nextDoc != null) {
        // The entire expense of the operation is here
        set.add(nextDoc);
      }
      return outDoc;
    }

    /** Ends a running segment scan. No more documents may be read afterwards. */
    @Override
    public void stop() {
      for (SegmentIterator segmentIterator : segmentIterators) {
        segmentIterator.stopped = true;
      }
    }
  }

  public MergeIterator getMergeIterator(
      List<LeafReaderContext> leaves, FixedBitSet[] bits, SortDoc sortDoc) throws IOException {
    try {
      long totalDocs = 0;
      for (int i = 0; i < leaves.size(); i++) {
        totalDocs += leaves.get(i).reader().maxDoc();
      }

      // Resize the priorityQueueSize down for small result sets.
      this.priorityQueueSize = Math.min(this.priorityQueueSize, (int) (this.totalHits * 1.2));

      if (log.isDebugEnabled()) {
        log.debug("Total priority queue size {}:", this.priorityQueueSize);
      }

      int[] sizes = new int[leaves.size()];

      int combineQueueSize = 0;
      for (int i = 0; i < leaves.size(); i++) {
        long maxDoc = leaves.get(i).reader().maxDoc();
        int sortQueueSize =
            Math.min(
                (int) (((double) maxDoc / (double) totalDocs) * this.priorityQueueSize),
                MAX_SEGMENT_QUEUE_SIZE);

        // Protect against too small a queue size as well
        if (sortQueueSize < 10) {
          sortQueueSize = 10;
        }

        if (log.isDebugEnabled()) {
          log.debug("Segment priority queue size {}:", sortQueueSize);
        }

        sizes[i] = sortQueueSize;
        combineQueueSize += sortQueueSize;
      }

      if (log.isDebugEnabled()) {
        log.debug("Combined priority queue size {}:", combineQueueSize);
      }

      SegmentIterator[] segmentIterators = new SegmentIterator[leaves.size()];
      for (int i = 0; i < segmentIterators.length; i++) {
        SortQueue sortQueue = new SortQueue(sizes[i], sortDoc.copy());
        segmentIterators[i] =
            new SegmentIterator(bits[i], leaves.get(i), sortQueue, sortDoc.copy());
      }

      return new MergeIterator(segmentIterators, sortDoc);
    } finally {
    }
  }

  private static class SegmentIterator {
    private static final int STOP_CHECK_INTERVAL = 1024;

    private final FixedBitSet bits;
    private final SortQueue queue;
    private final SortDoc sortDoc;
    private final LeafReaderContext context;
    private final SortDoc[] outDocs;

    private SortDoc nextDoc;
    private int index;
    private volatile boolean stopped;

    public SegmentIterator(
        FixedBitSet bits, LeafReaderContext context, SortQueue sortQueue, SortDoc sortDoc)
        throws IOException {
      this.bits = bits;
      this.queue = sortQueue;
      this.sortDoc = sortDoc;
      this.nextDoc = sortDoc.copy();
      this.context = context;
      this.outDocs = new SortDoc[sortQueue.maxSize];
      topDocs();
    }

    public SortDoc next() throws IOException {
      SortDoc _sortDoc = null;
      if (index > -1) {
        _sortDoc = outDocs[index--];
      } else {
        topDocs();
        if (index > -1) {
          _sortDoc = outDocs[index--];
        }
      }

      if (_sortDoc != null) {
        // Clear the bit so it's not loaded again.
        bits.clear(_sortDoc.docId);

        // Load the global ordinal (only matters for strings)
        _sortDoc.setGlobalValues(nextDoc);

        nextDoc.setValues(_sortDoc);
        // We are now done with this doc.
        _sortDoc.reset();
      } else {
        nextDoc = null;
      }
      return nextDoc;
    }

    private void topDocs() throws IOException {
      try {
        // null bitset = leaf was never collected
        if (bits == null) {
          index = -1;
          return;
        }
        queue.reset();
        SortDoc top = queue.top();
        this.sortDoc.setNextReader(context);
        DocIdSetIterator it = new BitSetIterator(bits, 0); // cost is not useful here
        int docId;
        int scanned = 0;
        while ((docId = it.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
          if (++scanned % STOP_CHECK_INTERVAL == 0 && stopped) {
            index = -1;
            return;
          }
          this.sortDoc.setValues(docId);
          // Always set the top doc if previously not set, otherwise
          // set the top if the sortDoc is greater than current
          if (top.lessThan(this.sortDoc) || top.docId == -1) {
            top.setValues(this.sortDoc);
            top = queue.updateTop();
          }
        }

        // Pop the queue and load up the array.
        index = -1;

        SortDoc _sortDoc;
        while ((_sortDoc = queue.pop()) != null) {
          if (_sortDoc.docId > -1) {
            outDocs[++index] = _sortDoc;
          }
        }
      } catch (Exception e) {
        throw new IOException(e);
      }
    }
  }

  public static class IgnoreException extends IOException {
    @Override
    public void printStackTrace(PrintWriter pw) {
      pw.print("Early Client Disconnect");
    }

    @Override
    public String getMessage() {
      return "Early Client Disconnect";
    }
  }
}
