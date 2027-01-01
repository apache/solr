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
package org.apache.solr.update.processor;

import static org.apache.solr.common.SolrException.ErrorCode.BAD_REQUEST;
import static org.apache.solr.common.SolrException.ErrorCode.SERVER_ERROR;
import static org.apache.solr.update.processor.FieldMutatingUpdateProcessorFactory.SelectorParams;

import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Pattern;
import org.apache.solr.common.SolrDocumentBase;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SolrInputDocument;
import org.apache.solr.common.SolrInputField;
import org.apache.solr.core.SolrCore;
import org.apache.solr.core.SolrResourceLoader;
import org.apache.solr.schema.FieldType;
import org.apache.solr.schema.IndexSchema;
import org.apache.solr.update.AddUpdateCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reusable base class for UpdateProcessors that will consider AddUpdateCommands and mutate the
 * values associated with configured fields.
 *
 * <p>Subclasses should override the mutate method to specify how individual SolrInputFields
 * identified by the selector associated with this instance will be mutated.
 *
 * @see FieldMutatingUpdateProcessorFactory
 * @see FieldValueMutatingUpdateProcessor
 * @see FieldNameSelector
 */
public abstract class FieldMutatingUpdateProcessor extends UpdateRequestProcessor {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private final FieldNameSelector selector;

  /**
   * Child documents already mutated while processing the current document; only allocated once a
   * child document is found.
   */
  private Set<SolrInputDocument> visited;

  public FieldMutatingUpdateProcessor(FieldNameSelector selector, UpdateRequestProcessor next) {
    super(next);
    this.selector = selector;
  }

  /**
   * Method for mutating SolrInputFields associated with fields identified by the FieldNameSelector
   * associated with this processor
   *
   * @param src the SolrInputField to mutate, may be modified in place and returned
   * @return the SolrInputField to use in replacing the original (src) value. If null the field will
   *     be removed.
   */
  protected abstract SolrInputField mutate(final SolrInputField src);

  /**
   * Whether {@link #mutate} is applied to each atomic update operand. The default is <code>false
   * </code>: <code>mutate</code> acts on all of a field's values together (e.g. counting them).
   * Processors that mutate one value at a time override this to opt in.
   */
  protected boolean mutateAtomicOperands() {
    return false;
  }

  /**
   * Calls <code>mutate</code> on any fields identified by the selector, in the document and in its
   * child documents at any depth, before forwarding the command down the chain. Any SolrExceptions
   * thrown by <code>mutate</code> will be logged with the Field name, wrapped and re-thrown.
   */
  @Override
  public void processAdd(AddUpdateCommand cmd) throws IOException {
    visited = null;
    mutateDocument(cmd.getSolrInputDocument());
    super.processAdd(cmd);
  }

  private void mutateDocument(SolrInputDocument doc) {
    // make a copy we can iterate over while mutating the doc
    final Collection<String> fieldNames = new ArrayList<>(doc.getFieldNames());

    for (final String fname : fieldNames) {
      if (selector.shouldMutate(fname)) {
        mutateField(doc, fname);
      }
      // The selector applies to fields within each child, independently of its label.
      // Read the field after mutation so removed child values are not visited.
      final SolrInputField field = doc.get(fname);
      if (field != null) {
        mutateChildren(field.getValue());
      }
    }

    final List<SolrInputDocument> childDocs = doc.getChildDocuments();
    if (childDocs != null) {
      childDocs.forEach(this::mutateChild);
    }
  }

  private void mutateField(SolrInputDocument doc, String fname) {
    final SolrInputField src = doc.get(fname);

    SolrInputField dest = null;
    try {
      if (mutateAtomicOperands()
          && src.getValueCount() == 1
          && AtomicUpdateDocumentMerger.isAtomicUpdate(src)) {
        dest = mutateAtomicOperations(src);
      } else {
        dest = mutate(src);
      }
    } catch (RenamedFieldException e) {
      throw e;
    } catch (SolrException e) {
      String msg = "Unable to mutate field '" + fname + "': " + e.getMessage();
      log.error(msg, e);
      throw new SolrException(BAD_REQUEST, msg, e);
    }
    if (null == dest) {
      doc.remove(fname);
    } else {
      // semantics of what happens if dest has diff name are hard
      // we could treat it as a copy, or a rename
      // for now, don't allow it.
      if (!fname.equals(dest.getName())) {
        throw new SolrException(
            SERVER_ERROR,
            "mutate returned field with different name: " + fname + " => " + dest.getName());
      }
      doc.put(dest.getName(), dest);
    }
  }

  /**
   * Mutates the child documents in a field value, including those in the operands of an atomic
   * update, without copying single values into a list.
   */
  private void mutateChildren(Object fieldValue) {
    if (fieldValue instanceof SolrInputDocument childDoc) {
      mutateChild(childDoc);
    } else if (fieldValue instanceof Map<?, ?> operations
        && !(fieldValue instanceof SolrDocumentBase)) {
      operations.values().forEach(this::mutateChildren);
    } else if (fieldValue instanceof Collection<?> values) {
      for (Object value : values) {
        if (value instanceof SolrInputDocument childDoc) {
          mutateChild(childDoc);
        }
      }
    }
  }

  private void mutateChild(SolrInputDocument child) {
    if (visited == null) {
      visited = Collections.newSetFromMap(new IdentityHashMap<>());
    }
    // The same document instance can be reachable by more than one path: an anonymous
    // child that is also a field value, or one shared by several fields. Mutate it only
    // once, since not every mutation is idempotent.
    if (visited.add(child)) {
      mutateDocument(child);
    }
  }

  /** Atomic update operations whose value is stored as given, and so should be mutated. */
  private static final Set<String> VALUE_OPERATIONS =
      Set.of("set", "add", "add-distinct", "remove");

  /**
   * Runs {@link #mutate} on the operand of each <code>set</code>, <code>add</code>, <code>
   * add-distinct</code> and <code>remove</code> operation; other operations are kept as they are.
   * When <code>mutate</code> removes an operand, <code>add</code> and <code>add-distinct</code> get
   * an empty list so the update stays atomic, and <code>set</code> becomes <code>{"set": null}
   * </code> so the field is still cleared. <code>remove</code> values are mutated one at a time,
   * and a value <code>mutate</code> removes is kept as given so stored values can still be removed.
   * For an {@link AllValuesOrNoneFieldMutatingUpdateProcessor}, if any operand cannot be mutated,
   * none are.
   *
   * @return the field with the mutated operands
   */
  @SuppressWarnings("ReferenceEquality") // AllValuesOrNone signals a skip by returning its input
  private SolrInputField mutateAtomicOperations(SolrInputField src) {
    final String fname = src.getName();
    final Map<?, ?> operations = (Map<?, ?>) src.getValue();
    if (operations.isEmpty()) {
      return src;
    }
    final boolean allOrNone = this instanceof AllValuesOrNoneFieldMutatingUpdateProcessor;
    final Map<Object, Object> mutated = new LinkedHashMap<>();
    for (Map.Entry<?, ?> operation : operations.entrySet()) {
      final Object op = operation.getKey();
      if (!VALUE_OPERATIONS.contains(op) || operation.getValue() == null) {
        mutated.put(op, operation.getValue());
        continue;
      }
      final SolrInputField operand = new SolrInputField(fname);
      operand.setValue(operation.getValue());
      if ("remove".equals(op)) {
        final List<Object> values = new ArrayList<>();
        for (Object value : operand.getValues()) {
          final SolrInputField single = new SolrInputField(fname);
          single.setValue(value);
          final SolrInputField result = mutateOperand(single);
          if (allOrNone && result == single && single.getValueCount() > 0) {
            return src;
          }
          if (result == null) {
            values.add(value);
          } else {
            values.addAll(result.getValues());
          }
        }
        mutated.put(op, values.size() == 1 ? values.get(0) : values);
        continue;
      }
      final SolrInputField result = mutateOperand(operand);
      if (allOrNone && result == operand && operand.getValueCount() > 0) {
        return src;
      }
      if (result != null) {
        mutated.put(
            op,
            result.getValueCount() > 1 ? new ArrayList<>(result.getValues()) : result.getValue());
      } else if ("set".equals(op)) {
        mutated.put(op, null);
      } else {
        mutated.put(op, List.of());
      }
    }
    final SolrInputField dest = new SolrInputField(fname);
    dest.setValue(mutated);
    return dest;
  }

  /** Calls {@link #mutate} on an atomic update operand, which must keep the field's name. */
  private SolrInputField mutateOperand(SolrInputField operand) {
    final SolrInputField result = mutate(operand);
    if (result != null && !operand.getName().equals(result.getName())) {
      throw new RenamedFieldException(operand.getName(), result.getName());
    }
    return result;
  }

  /** Thrown when <code>mutate</code> renames an atomic update operand; not a client error. */
  private static final class RenamedFieldException extends SolrException {
    RenamedFieldException(String from, String to) {
      super(SERVER_ERROR, "mutate returned field with different name: " + from + " => " + to);
    }
  }

  /** Interface for identifying which fields should be mutated */
  public interface FieldNameSelector {
    boolean shouldMutate(final String fieldName);
  }

  /** Singleton indicating all fields should be mutated */
  public static final FieldNameSelector SELECT_ALL_FIELDS = fieldName -> true;

  /** Singleton indicating no fields should be mutated */
  public static final FieldNameSelector SELECT_NO_FIELDS = fieldName -> false;

  /**
   * Wraps two FieldNameSelectors such that the FieldNameSelector returned matches all fields
   * specified by the "includes" unless they are matched by "excludes"
   *
   * @param includes a selector identifying field names that should be selected
   * @param excludes a selector identifying field names that should be <i>not</i> be selected, even
   *     if they are matched by the 'includes' selector
   * @return Either a new FieldNameSelector or one of the input selectors if the combination lends
   *     itself to optimization.
   */
  @SuppressWarnings(
      "ReferenceEquality") // SELECT_NO_FIELDS/SELECT_ALL_FIELDS are unique sentinels; identity
  // check is intentional
  public static FieldNameSelector wrap(
      final FieldNameSelector includes, final FieldNameSelector excludes) {

    if (SELECT_NO_FIELDS == excludes) {
      return includes;
    }

    if (SELECT_ALL_FIELDS == excludes) {
      return SELECT_NO_FIELDS;
    }

    if (SELECT_ALL_FIELDS == includes) {
      return fieldName -> !excludes.shouldMutate(fieldName);
    }

    return fieldName -> (includes.shouldMutate(fieldName) && !excludes.shouldMutate(fieldName));
  }

  /**
   * Utility method that can be used to define a FieldNameSelector using the same types of rules as
   * the FieldMutatingUpdateProcessor init code. This may be useful for Factories that wish to
   * define default selectors in similar terms to what the configuration would look like.
   *
   * @lucene.internal
   */
  public static FieldNameSelector createFieldNameSelector(
      final SolrResourceLoader loader,
      final SolrCore core,
      final SelectorParams params,
      final FieldNameSelector defSelector) {

    if (params.noSelectorsSpecified()) {
      return defSelector;
    }

    final ConfigurableFieldNameSelectorHelper helper =
        new ConfigurableFieldNameSelectorHelper(loader, params);
    return fieldName -> helper.shouldMutateBasedOnSchema(fieldName, core.getLatestSchema());
  }

  /**
   * Utility method that can be used to define a FieldNameSelector using the same types of rules as
   * the FieldMutatingUpdateProcessor init code. This may be useful for Factories that wish to
   * define default selectors in similar terms to what the configuration would look like. Uses
   * {@code schema} for checking field existence.
   *
   * @lucene.internal
   */
  public static FieldNameSelector createFieldNameSelector(
      final SolrResourceLoader loader,
      final IndexSchema schema,
      final SelectorParams params,
      final FieldNameSelector defSelector) {

    if (params.noSelectorsSpecified()) {
      return defSelector;
    }

    final ConfigurableFieldNameSelectorHelper helper =
        new ConfigurableFieldNameSelectorHelper(loader, params);
    return fieldName -> helper.shouldMutateBasedOnSchema(fieldName, schema);
  }

  private static final class ConfigurableFieldNameSelectorHelper {

    final SelectorParams params;
    final Collection<Class<?>> classes;

    private ConfigurableFieldNameSelectorHelper(
        final SolrResourceLoader loader, final SelectorParams params) {
      this.params = params;

      final Collection<Class<?>> classes = new ArrayList<>(params.typeClass.size());

      for (String t : params.typeClass) {
        try {
          classes.add(loader.findClass(t, Object.class));
        } catch (Exception e) {
          throw new SolrException(SERVER_ERROR, "Can't resolve typeClass: " + t, e);
        }
      }
      this.classes = classes;
    }

    public boolean shouldMutateBasedOnSchema(final String fieldName, IndexSchema schema) {
      // order of checks is based on what should be quicker
      // (ie: set lookups faster the looping over instanceOf / matches tests

      if (!(params.fieldName.isEmpty() || params.fieldName.contains(fieldName))) {
        return false;
      }

      // do not consider it an error if the fieldName has no type
      // there might be another processor dealing with it later
      FieldType t = schema.getFieldTypeNoEx(fieldName);
      final boolean fieldExists = (null != t);

      if ((null != params.fieldNameMatchesSchemaField)
          && (fieldExists != params.fieldNameMatchesSchemaField)) {
        return false;
      }

      if (fieldExists) {

        if (!(params.typeName.isEmpty() || params.typeName.contains(t.getTypeName()))) {
          return false;
        }

        if (!(classes.isEmpty() || instanceOfAny(t, classes))) {
          return false;
        }
      }

      if (!(params.fieldRegex.isEmpty() || matchesAny(fieldName, params.fieldRegex))) {
        return false;
      }

      return true;
    }

    /** returns true if the Object 'o' is an instance of any class in the Collection */
    private static boolean instanceOfAny(Object o, Collection<Class<?>> classes) {
      for (Class<?> c : classes) {
        if (c.isInstance(o)) return true;
      }
      return false;
    }

    /** returns true if the CharSequence 's' matches any Pattern in the Collection */
    private static boolean matchesAny(CharSequence s, Collection<Pattern> regexes) {
      for (Pattern p : regexes) {
        if (p.matcher(s).matches()) return true;
      }
      return false;
    }
  }

  public static FieldMutatingUpdateProcessor mutator(
      FieldNameSelector selector,
      UpdateRequestProcessor next,
      Function<SolrInputField, SolrInputField> fun) {
    return mutator(selector, next, fun, false);
  }

  /**
   * As {@link #mutator(FieldNameSelector, UpdateRequestProcessor, Function)}; if <code>
   * applyToAtomicOperands</code> is true, <code>fun</code> is applied to each atomic update operand
   * instead of passing atomic updates to <code>fun</code> unchanged.
   */
  public static FieldMutatingUpdateProcessor mutator(
      FieldNameSelector selector,
      UpdateRequestProcessor next,
      Function<SolrInputField, SolrInputField> fun,
      boolean applyToAtomicOperands) {
    return new FieldMutatingUpdateProcessor(selector, next) {
      @Override
      protected SolrInputField mutate(SolrInputField src) {
        return fun.apply(src);
      }

      @Override
      protected boolean mutateAtomicOperands() {
        return applyToAtomicOperands;
      }
    };
  }
}
