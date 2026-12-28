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

import java.io.IOException;
import java.util.List;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.solr.client.solrj.io.Tuple;
import org.apache.solr.client.solrj.io.comp.ComparatorOrder;
import org.apache.solr.client.solrj.io.comp.FieldComparator;
import org.apache.solr.client.solrj.io.comp.MultipleFieldComparator;
import org.apache.solr.client.solrj.io.comp.StreamComparator;
import org.apache.solr.client.solrj.io.stream.StreamContext;
import org.apache.solr.client.solrj.io.stream.TupleStream;
import org.apache.solr.client.solrj.io.stream.expr.Explanation;
import org.apache.solr.client.solrj.io.stream.expr.Expressible;
import org.apache.solr.client.solrj.io.stream.expr.StreamExplanation;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpression;
import org.apache.solr.client.solrj.io.stream.expr.StreamExpressionParameter;
import org.apache.solr.client.solrj.io.stream.expr.StreamFactory;

/**
 * Stream implementation that helps supporting 'expr' streaming in export writer.
 *
 * <p>Note: this class is made public only to allow access from {@link
 * org.apache.solr.handler.ExportHandler}, it should be treated as an internal detail of
 * implementation.
 *
 * @lucene.experimental
 */
public class ExportWriterStream extends TupleStream implements Expressible {
  static final String INPUT_KEY = "__eb__";

  /** Input shared with the export handler through the stream context. */
  record Input(ExportBuffers buffers, ExportWriter writer, List<LeafReaderContext> leaves) {}

  private final TupleEntryWriter tupleEntryWriter = new TupleEntryWriter();
  private StreamContext context;
  private final StreamComparator streamComparator;
  private Input input;

  private static final class TupleEntryWriter implements EntryWriter {
    Tuple tuple;

    @Override
    public EntryWriter put(CharSequence k, Object v) throws IOException {
      tuple.put(k.toString(), ExportWriter.materialize(v));
      return this;
    }
  }

  public ExportWriterStream(StreamExpression expression, StreamFactory factory) throws IOException {
    streamComparator = parseComp(factory.getDefaultSort());
  }

  @Override
  public void setStreamContext(StreamContext context) {
    this.context = context;
  }

  @Override
  public List<TupleStream> children() {
    return null;
  }

  private StreamComparator parseComp(String sort) throws IOException {

    String[] sorts = sort.split(",");
    StreamComparator[] comps = new StreamComparator[sorts.length];
    for (int i = 0; i < sorts.length; i++) {
      String s = sorts[i];

      String[] spec =
          s.trim().split("\\s+"); // This should take into account spaces in the sort spec.

      if (spec.length != 2) {
        throw new IOException("Invalid sort spec:" + s);
      }

      String fieldName = spec[0].trim();
      String order = spec[1].trim();

      comps[i] =
          new FieldComparator(
              fieldName,
              order.equalsIgnoreCase("asc")
                  ? ComparatorOrder.ASCENDING
                  : ComparatorOrder.DESCENDING);
    }

    if (comps.length > 1) {
      return new MultipleFieldComparator(comps);
    } else {
      return comps[0];
    }
  }

  @Override
  public void open() throws IOException {
    Input shared = (Input) context.get(INPUT_KEY);
    shared.buffers().claim(this);
    input = shared;
  }

  @Override
  public void close() throws IOException {
    input = null;
  }

  @Override
  public Tuple read() throws IOException {
    SortDoc doc = input.buffers().next();
    if (doc == null) return Tuple.EOF();
    tupleEntryWriter.tuple = new Tuple();
    input.writer().writeDoc(doc, input.leaves(), tupleEntryWriter, input.writer().fieldWriters);
    return tupleEntryWriter.tuple;
  }

  @Override
  public StreamComparator getStreamSort() {
    return streamComparator;
  }

  @Override
  public StreamExpressionParameter toExpression(StreamFactory factory) throws IOException {
    StreamExpression expression = new StreamExpression(factory.getFunctionName(this.getClass()));
    return expression;
  }

  @Override
  public Explanation toExplanation(StreamFactory factory) throws IOException {
    return new StreamExplanation(getStreamNodeId().toString())
        .withFunctionName("input")
        .withImplementingClass(this.getClass().getName())
        .withExpressionType(Explanation.ExpressionType.STREAM_SOURCE)
        .withExpression("--non-expressible--");
  }
}
