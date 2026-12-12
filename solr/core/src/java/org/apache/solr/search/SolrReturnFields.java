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
package org.apache.solr.search;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.SequencedSet;
import java.util.Set;
import java.util.function.Supplier;
import org.apache.lucene.queries.function.ValueSource;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.params.CommonParams;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.common.params.SolrParams;
import org.apache.solr.common.util.GlobPatternUtil;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.transform.DocTransformer;
import org.apache.solr.response.transform.DocTransformers;
import org.apache.solr.response.transform.OriginalScoreAugmenter;
import org.apache.solr.response.transform.RenameFieldTransformer;
import org.apache.solr.response.transform.ScoreAugmenter;
import org.apache.solr.response.transform.TransformerFactory;
import org.apache.solr.response.transform.ValueSourceAugmenter;
import org.apache.solr.search.SolrDocumentFetcher.RetrieveFieldsOptimizer;

/** The default implementation of return fields parsing for Solr. */
public class SolrReturnFields extends ReturnFields {
  // Special Field Keys
  public static final String SCORE = "score";
  public static final String ORIGINAL_SCORE_NAME = "originalScore";
  public static final String ORIGINAL_SCORE = "originalScore()";

  private final List<String> globs = new ArrayList<>(1);

  // Exclusions requested with a leading '-' (e.g. fl=-title,-attr_*). They only subtract from
  // fields matched by "*" or by a glob; explicitly named fields are always returned.
  private final Set<String> excludedFields = new HashSet<>();
  private final List<String> excludedGlobs = new ArrayList<>(1);
  private boolean exclusionsRequested = false;

  // True once a real field was named, directly or through an alias. Pseudo-fields (score,
  // transformers, functions) don't count.
  private boolean namesRealFields = false;

  // The lucene field names to request from the SolrIndexSearcher
  // This *may* include fields that will not be in the final response
  private final Set<String> loadFields = new HashSet<>();

  // True when every stored field is to be loaded, whatever loadFields holds: either the request
  // returns all fields or a transformer declared it needs the full document
  // (DocTransformer.ALL_FIELDS). Invariant: true whenever _returnAllFields is true.
  private boolean loadAllFields = false;

  // Field names that are OK to include in the response.
  // This will include pseudo fields, lucene fields, and matching globs
  private Set<String> returnFields = new HashSet<>();

  // The list of explicitly requested fields
  // Order is important for CSVResponseWriter
  private SequencedSet<String> explicitReturnFields = null;

  protected DocTransformer transformer;
  protected boolean _returnScore = false;
  protected boolean _returnAllFields = false;
  protected Map<String, String> renameFields = Map.of();

  private final Map<String, String> scoreDependentFields = new HashMap<>();

  // Only set currently with the SolrDocumentFetcher.solrDoc method. Primarily used
  // at this time for testing to ensure we get fields from the expected places.
  public enum FIELD_SOURCES {
    NOT_SET,
    ALL_FROM_DV,
    ALL_FROM_STORED,
    MIXED_SOURCES
  }

  public FIELD_SOURCES getFieldSources() {
    return fieldSources;
  }

  public void setFieldSources(FIELD_SOURCES fieldSources) {
    this.fieldSources = fieldSources;
  }

  private FIELD_SOURCES fieldSources = FIELD_SOURCES.NOT_SET;
  // For each individual result list, we need to have a separate fetch optimizer
  // to use. It's particularly important to keep this list separated during, say,
  // sub-query transformations.
  //
  private RetrieveFieldsOptimizer fetchOptimizer = null;

  public SolrReturnFields() {
    _returnAllFields = true;
    loadAllFields = true;
  }

  public SolrReturnFields(SolrQueryRequest req) {
    this(req.getParams().getParams(CommonParams.FL), req);
  }

  public SolrReturnFields(String fl, SolrQueryRequest req) {
    //    this( (fl==null)?null:SolrPluginUtils.split(fl), req );
    if (fl == null) {
      parseFieldList((String[]) null, req);
    } else {
      if (fl.trim().isEmpty()) {
        // legacy thing to support fl='  ' => fl=*,score!
        // maybe time to drop support for this?
        // See ConvertedLegacyTest
        _returnScore = true;
        _returnAllFields = true;
        loadAllFields = true;
        transformer = new ScoreAugmenter(SCORE);
        scoreDependentFields.put(SCORE, "");
      } else {
        parseFieldList(new String[] {fl}, req);
      }
    }
  }

  public SolrReturnFields(String[] fl, SolrQueryRequest req) {
    parseFieldList(fl, req);
  }

  /**
   * For pre-parsed simple field list with optional transformer. Does not support globs or the
   * score. This constructor is more for internal use; not for parsing user input.
   *
   * @param plainFields simple field list; nothing special. If null, equivalent to all-fields.
   * @param docTransformer optional transformer.
   */
  public SolrReturnFields(Collection<String> plainFields, DocTransformer docTransformer) {
    if (plainFields != null) {
      _returnAllFields = false;
      for (String field : plainFields) {
        assert field.indexOf('*') == -1 && !field.equals(SCORE);
        addField(field, null, null, false);
      }
    } else {
      _returnAllFields = true;
      loadAllFields = true;
    }
    if (docTransformer != null) {
      transformer = docTransformer;
      // doc transformer can request extra fields.
      addTransformerLoadFields(docTransformer.getExtraRequestFields()); // do NOT call addField
    }
  }

  public RetrieveFieldsOptimizer getFetchOptimizer(Supplier<RetrieveFieldsOptimizer> supplier) {
    if (fetchOptimizer == null) {
      fetchOptimizer = supplier.get();
    }
    return fetchOptimizer;
  }

  /**
   * Parsing is done in two passes (see javadocs for {@link
   * org.apache.solr.response.transform.TransformerFactory.FieldRenamer} for an explanation of the
   * logic behind deferring creation of "rename field" transformers).
   */
  private void parseFieldList(String[] fl, SolrQueryRequest req) {
    _returnScore = false;
    _returnAllFields = false;
    if (fl == null || fl.length == 0 || (fl.length == 1 && fl[0].isEmpty())) {
      _returnAllFields = true;
      loadAllFields = true;
      return;
    }

    Deque<DeferredRenameEntry> deferredRenameAugmenters = new ArrayDeque<>();
    DocTransformers augmenters = new DocTransformers();
    for (String fieldList : fl) {
      add(fieldList, deferredRenameAugmenters, augmenters, req);
    }
    if (exclusionsRequested) {
      // Exclusions subtract from "all fields" (fl=-a is the same as fl=*,-a). Handle that as a
      // glob so that everything downstream already knows to load all fields and filter.
      if (_returnAllFields || (globs.isEmpty() && !namesRealFields)) {
        _returnAllFields = false;
        globs.add("*");
      }
      // Transformers created so far skipped their source fields because all fields were to be
      // loaded. Those fields may now be excluded, so they must be loaded explicitly.
      for (int i = 0; i < augmenters.size(); i++) {
        String[] extra = augmenters.getTransformer(i).getExtraRequestFields();
        if (extra != null) {
          Collections.addAll(loadFields, extra);
        }
      }
    }
    Map<String, String> renamedNotCopied = new HashMap<>();
    for (DeferredRenameEntry e : deferredRenameAugmenters) {
      DocTransformer t = e.create(renamedNotCopied, explicitReturnFields);
      augmenters.addTransformer(t);
      if (!_returnAllFields) {
        addTransformerLoadFields(t.getExtraRequestFields());
      }
    }
    if (!renamedNotCopied.isEmpty()) {
      renameFields = renamedNotCopied;
    }
    if (augmenters.size() == 1) {
      transformer = augmenters.getTransformer(0);
    } else if (augmenters.size() > 1) {
      transformer = augmenters;
    }
  }

  @Override
  public Map<String, String> getFieldRenames() {
    return renameFields;
  }

  // like getId, but also accepts dashes for legacy fields
  public static String getFieldName(StrParser sp) {
    sp.eatws();
    int id_start = sp.pos;
    char ch;
    if (sp.pos < sp.end
        && (ch = sp.val.charAt(sp.pos)) != '$'
        && Character.isJavaIdentifierStart(ch)) {
      sp.pos++;
      while (sp.pos < sp.end) {
        ch = sp.val.charAt(sp.pos);
        if (!Character.isJavaIdentifierPart(ch) && ch != '.' && ch != '-') {
          break;
        }
        sp.pos++;
      }
      return sp.val.substring(id_start, sp.pos);
    }

    return null;
  }

  /**
   * Reads the field name or glob that follows the '-' of an exclusion. Unlike {@link
   * #getFieldName}, it also accepts the glob characters '*' and '?'. Returns null if there is no
   * name at the current position.
   */
  private static String getExcludedName(StrParser sp) {
    int begin = sp.pos;
    char ch = sp.ch();
    if (ch == '$' || !(Character.isJavaIdentifierStart(ch) || ch == '*' || ch == '?')) {
      return null;
    }
    while (sp.pos < sp.end) {
      ch = sp.val.charAt(sp.pos);
      if (!(Character.isJavaIdentifierPart(ch) || ".-*?".indexOf(ch) >= 0)) {
        break;
      }
      sp.pos++;
    }
    return sp.val.substring(begin, sp.pos);
  }

  private void add(
      String fl,
      Deque<DeferredRenameEntry> deferred,
      DocTransformers augmenters,
      SolrQueryRequest req) {
    if (fl == null) {
      return;
    }
    try {
      StrParser sp = new StrParser(fl);

      for (; ; ) {
        sp.opt(',');
        sp.eatws();
        if (sp.pos >= sp.end) break;

        int start = sp.pos;

        // exclusion: -field or -glob*
        if (sp.ch() == '-') {
          sp.pos++;
          String excluded = getExcludedName(sp);
          char next = sp.ch();
          if (excluded != null && (Character.isWhitespace(next) || next == ',' || next == 0)) {
            exclusionsRequested = true;
            // excluding everything ("-*") is meaningless, so it is ignored
            if (!"*".equals(excluded)) {
              if (excluded.indexOf('*') >= 0 || excluded.indexOf('?') >= 0) {
                excludedGlobs.add(excluded);
              } else {
                excludedFields.add(excluded);
              }
            }
            continue;
          }
          sp.pos = start; // not an exclusion, e.g. a negative number in a function
        }

        // short circuit test for a really simple field name
        String key = null;
        String field = getFieldName(sp);
        char ch = sp.ch();

        if (field != null) {
          if (sp.opt(':')) {
            // this was a key, not a field name
            key = field;
            field = null;
            sp.eatws();
            start = sp.pos;
          } else {
            if (Character.isWhitespace(ch) || ch == ',' || ch == 0) {
              addField(field, key, augmenters, false);
              continue;
            }
            // an invalid field name... reset the position pointer to retry
            sp.pos = start;
            field = null;
          }
        }

        if (key != null) {
          // we read "key : "
          field = sp.getId(null);
          ch = sp.ch();
          if (field != null && (Character.isWhitespace(ch) || ch == ',' || ch == 0)) {
            deferred.addFirst(
                new DeferredRenameEntry(
                    key,
                    new ModifiableSolrParams().set(SOURCE_FIELD_ARGNAME, field),
                    req,
                    RENAME_FIELD_TRANSFORMER_FACTORY));
            // NOTE: treat as pseudoField below because `fields` will be modified on deferred
            // invocation
            addField(field, key, augmenters, true);
            if (!SCORE.equals(field)) {
              namesRealFields = true;
            }
            continue;
          }
          // an invalid field name... reset the position pointer to retry
          sp.pos = start;
          field = null;
        }

        if (field == null) {
          // We didn't find a simple name, so let's see if it's a globbed field name.
          // Globbing only works with field names of the recommended form (roughly like java
          // identifiers)

          field = sp.getGlobbedId(null);
          ch = sp.ch();
          if (field != null && (Character.isWhitespace(ch) || ch == ',' || ch == 0)) {
            // "*" looks and acts like a glob, but we give it special treatment
            if ("*".equals(field)) {
              _returnAllFields = true;
              loadAllFields = true;
            } else {
              globs.add(field);
            }
            continue;
          } else if (ORIGINAL_SCORE_NAME.equals(field) && sp.opt("(") && sp.opt(")")) {
            // TODO: Remove this in https://issues.apache.org/jira/browse/SOLR-17784 when
            // originalScore() becomes a true function
            ch = sp.ch();
            if (Character.isWhitespace(ch) || ch == ',' || ch == 0) {
              _returnScore = true;

              String disp = (key == null) ? ORIGINAL_SCORE : key;
              augmenters.addTransformer(new OriginalScoreAugmenter(disp));
              scoreDependentFields.put(disp, disp.equals(ORIGINAL_SCORE) ? "" : ORIGINAL_SCORE);
              addField(ORIGINAL_SCORE, disp, augmenters, true);
              continue;
            }
          }

          // an invalid glob
          sp.pos = start;
        }

        String funcStr = sp.val.substring(start);

        // Is it an augmenter of the form [augmenter_name foo=1 bar=myfield]?
        // This is identical to localParams syntax except it uses [] instead of {!}

        if (funcStr.startsWith("[")) {
          ModifiableSolrParams augmenterParams = new ModifiableSolrParams();
          int end =
              QueryParsing.parseLocalParams(funcStr, 0, augmenterParams, req.getParams(), "[", ']');
          sp.pos += end;

          // [foo] is short for [type=foo] in localParams syntax
          String augmenterName = augmenterParams.get("type");
          augmenterParams.remove("type");
          String disp = key;
          if (disp == null) {
            disp = '[' + augmenterName + ']';
          }

          TransformerFactory factory = req.getCore().getTransformerFactory(augmenterName);
          if (factory instanceof TransformerFactory.FieldRenamer fieldRenamer) {
            // NOTE: `deferred` is a Deque because some TransformerFactories (e.g.,
            // `GeoTransformerFactory`) can subtly modify the representation of the associated value
            // (i.e., it's not just a straight rename). This subverts the "update source field"
            // phase of `FieldRenamer.create(...)`. We _know_ however that "simple" field renames
            // don't do any value modification whatsoever, so those are added to the beginning of
            // the `deferred` Deque so that they will be processed first, and all other
            // `FieldRenamers` are added (here) to the front or back of the Deque, depending on the
            // return value of `mayModifyValue()`.
            final DeferredRenameEntry deferredEntry =
                new DeferredRenameEntry(disp, augmenterParams, req, fieldRenamer);
            if (fieldRenamer.mayModifyValue()) {
              deferred.addLast(deferredEntry);
            } else {
              deferred.addFirst(deferredEntry);
            }
          } else if (factory != null) {
            DocTransformer t = factory.create(disp, augmenterParams, req);
            if (t != null) {
              if (!_returnAllFields) {
                addTransformerLoadFields(t.getExtraRequestFields());
              }
              augmenters.addTransformer(t);
            }
          } else {
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST, "Unknown DocTransformer: " + augmenterName);
          }
          addField(field, disp, augmenters, true);
          continue;
        }

        // let's try it as a function instead
        QParser parser = QParser.getParser(funcStr, FunctionQParserPlugin.NAME, req);
        try {
          ValueSource vs = SortSpecParsing.parseValueSource(parser, sp, start);
          funcStr = sp.val.substring(start, sp.pos);

          if (key == null) {
            SolrParams localParams = parser.getLocalParams();
            if (localParams != null) {
              key = localParams.get("key");
            }
          }

          if (key == null) {
            key = funcStr;
          }
          addField(funcStr, key, augmenters, true);
          augmenters.addTransformer(new ValueSourceAugmenter(key, parser, vs));
        } catch (SyntaxError e) {
          // try again, simple rules for a field name with no whitespace
          sp.pos = start;
          field = sp.getSimpleString();

          if (req.getSchema().getFieldOrNull(field) != null) {
            // OK, it was an oddly named field
            addField(field, key, augmenters, false);
            if (key != null) {
              deferred.addFirst(
                  new DeferredRenameEntry(
                      key,
                      new ModifiableSolrParams().set(SOURCE_FIELD_ARGNAME, field),
                      req,
                      RENAME_FIELD_TRANSFORMER_FACTORY));
            }
          } else {
            throw new SolrException(
                SolrException.ErrorCode.BAD_REQUEST,
                "Error parsing fieldname: " + e.getMessage(),
                e);
          }
        }

        // end try as function

      } // end for(;;)
    } catch (SyntaxError e) {
      throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "Error parsing fieldname", e);
    }
  }

  private static final String SOURCE_FIELD_ARGNAME = "sourceField";
  private static final TransformerFactory.FieldRenamer RENAME_FIELD_TRANSFORMER_FACTORY =
      new TransformerFactory.FieldRenamer() {
        @Override
        public DocTransformer create(
            String to,
            SolrParams params,
            SolrQueryRequest req,
            Map<String, String> renamedFields,
            Set<String> reqFieldNames) {
          String from = params.get(SOURCE_FIELD_ARGNAME);
          from = renamedFields.getOrDefault(from, from);
          final boolean copy = reqFieldNames != null && reqFieldNames.contains(from);
          if (!copy) {
            renamedFields.put(from, to);
          }
          return new RenameFieldTransformer(from, to, copy);
        }

        @Override
        public boolean mayModifyValue() {
          return false;
        }
      };

  private record DeferredRenameEntry(
      String field,
      SolrParams params,
      SolrQueryRequest req,
      TransformerFactory.FieldRenamer factory) {

    private DocTransformer create(Map<String, String> renamedFields, Set<String> reqFieldNames) {
      return factory.create(field, params, req, renamedFields, reqFieldNames);
    }
  }

  private void addField(
      String field, String key, DocTransformers augmenters, boolean isPseudoField) {
    if (explicitReturnFields == null) {
      explicitReturnFields = new LinkedHashSet<>();
    }

    if (key == null) {
      explicitReturnFields.add(field);
    } else {
      explicitReturnFields.add(key);
    }

    if (!isPseudoField) {
      // loadFields is returned by getLuceneFieldNames(), to be used to select which real fields
      // to load, so pseudo-fields should not be added
      loadFields.add(field);
      if (!SCORE.equals(field)) {
        namesRealFields = true;
      }
    }

    returnFields.add(field);
    returnFields.add(key);
    // a valid field name
    if (SCORE.equals(field)) {
      _returnScore = true;

      String disp = (key == null) ? field : key;
      augmenters.addTransformer(new ScoreAugmenter(disp));
      scoreDependentFields.put(disp, disp.equals(SCORE) ? "" : SCORE);
    }
  }

  @Override
  public Set<String> getLuceneFieldNames() {
    return getLuceneFieldNames(false);
  }

  @Override
  public Set<String> getLuceneFieldNames(boolean ignoreWantsAll) {
    if (ignoreWantsAll) return loadFields;
    // with globs, get all fields, and use loadsField to limit
    else return (_returnAllFields || !globs.isEmpty() || loadFields.isEmpty()) ? null : loadFields;
  }

  @Override
  public Set<String> getRequestedFieldNames() {
    if (_returnAllFields || explicitReturnFields == null || explicitReturnFields.isEmpty()) {
      return null;
    }
    return explicitReturnFields;
  }

  @Override
  public Set<String> getExplicitlyRequestedFieldNames() {
    if (explicitReturnFields == null || explicitReturnFields.isEmpty()) {
      return null;
    }
    return explicitReturnFields;
  }

  @Override
  public boolean hasPatternMatching() {
    return !globs.isEmpty();
  }

  /**
   * Records the fields a transformer asked to have loaded. A return of exactly {@link
   * DocTransformer#ALL_FIELDS} is not a field name; it declares that the transformer needs the full
   * document, which {@link #loadsAllFields()} and {@link #loadsField(String)} then honor.
   */
  private void addTransformerLoadFields(String[] transformerLoadFields) {
    if (transformerLoadFields == null) {
      return;
    }
    if (Arrays.equals(transformerLoadFields, DocTransformer.ALL_FIELDS)) {
      loadAllFields = true;
    } else {
      Collections.addAll(loadFields, transformerLoadFields);
    }
  }

  @Override
  public boolean loadsAllFields() {
    return loadAllFields;
  }

  @Override
  public boolean loadsField(String field) {
    if (loadsAllFields() || loadFields.contains(field)) {
      return true;
    }
    if (explicitReturnFields != null && explicitReturnFields.contains(field)) {
      return false; // the name of a pseudo field
    }
    return matchesGlobs(field);
  }

  /** True if a glob matches the field name and no exclusion removes it. */
  private boolean matchesGlobs(String field) {
    for (String s : globs) {
      if (GlobPatternUtil.matches(s, field)) {
        return !isExcluded(field);
      }
    }
    return false;
  }

  private boolean isExcluded(String field) {
    if (excludedFields.contains(field)) {
      return true;
    }
    for (String s : excludedGlobs) {
      if (GlobPatternUtil.matches(s, field)) {
        return true;
      }
    }
    return false;
  }

  @Override
  public boolean loadsFieldExplicitly(String field) {
    return loadFields.contains(field);
  }

  @Override
  public boolean returnsField(String name) {
    if (_returnAllFields || returnFields.contains(name)) {
      return true;
    }
    if (matchesGlobs(name)) {
      returnFields.add(name); // Don't calculate it again
      return true;
    }
    return false;
  }

  @Override
  public boolean returnsAllFields() {
    return _returnAllFields;
  }

  @Override
  public boolean returnsScore() {
    return _returnScore;
  }

  @Override
  public Map<String, String> getScoreDependentReturnFields() {
    return scoreDependentFields;
  }

  @Override
  public DocTransformer getTransformer() {
    return transformer;
  }

  @Override
  public String toString() {
    return "SolrReturnFields=("
        + "globs="
        + globs
        + ",loadFields="
        + loadFields
        + ",returnFields="
        + returnFields
        + ",explicitReturnFields="
        + explicitReturnFields
        + ",returnScore="
        + _returnScore
        + ",returnAllFields="
        + _returnAllFields
        + ",transformer="
        + transformer
        + ')';
  }
}
