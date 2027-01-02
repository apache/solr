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

package org.apache.solr.api;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.Closeable;
import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.solr.client.solrj.SolrRequest;
import org.apache.solr.common.SolrErrorWrappingException;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.SpecProvider;
import org.apache.solr.common.util.CommandOperation;
import org.apache.solr.common.util.JsonSchemaCreator;
import org.apache.solr.common.util.Utils;
import org.apache.solr.common.util.ValidatingJsonMap;
import org.apache.solr.jersey.UnknownPropertyHandler;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.response.SolrQueryResponse;
import org.apache.solr.security.AuthorizationContext;
import org.apache.solr.security.PermissionNameProvider;
import org.apache.solr.util.ContentStream;
import org.apache.solr.util.SolrJacksonAnnotationInspector;
import org.apache.solr.util.tracing.TraceUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class implements an Api just from an annotated java class The class must have an annotation
 * {@link EndPoint} Each method must have an annotation {@link Command} The methods that implement a
 * command should have the first 2 parameters {@link SolrQueryRequest} and {@link SolrQueryResponse}
 * or it may optionally have a third parameter which could be a java class annotated with jackson
 * annotations. The third parameter is only valid if it is using a json command payload
 */
public class AnnotatedApi extends Api implements PermissionNameProvider, Closeable {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private static final ObjectMapper mapper =
      SolrJacksonAnnotationInspector.createObjectMapper()
          .addHandler(new UnknownPropertyHandler())
          .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
          .disable(MapperFeature.AUTO_DETECT_FIELDS);

  public static final String ERR = "Error executing commands :";
  private EndPoint endPoint;
  private final Map<String, Cmd> commands;
  private final Cmd singletonCommand;
  private final Api fallback;

  @Override
  public void close() throws IOException {
    for (Cmd value : commands.values()) {
      if (value.obj instanceof Closeable) {
        ((Closeable) value.obj).close();
      }
      break; // all objects are same so close only one
    }
  }

  public EndPoint getEndPoint() {
    return endPoint;
  }

  public Map<String, Cmd> getCommands() {
    return commands;
  }

  public static List<Api> getApis(Object obj) {
    return getApis(obj.getClass(), obj, true);
  }

  /**
   * Get a list of Api-s supported by this class.
   *
   * @param theClass class
   * @param obj object of this class (may be null)
   * @param allowEmpty if false then an exception is thrown if no Api-s can be retrieved, if true
   *     then absence of Api-s is silently ignored.
   * @return list of discovered Api-s
   */
  public static List<Api> getApis(Class<?> theClass, Object obj, boolean allowEmpty) {
    Class<?> klas = null;
    try {
      klas = MethodHandles.publicLookup().accessClass(theClass);
    } catch (IllegalAccessException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, "Method may be non-public/inaccessible", e);
    }
    if (klas.isAnnotationPresent(EndPoint.class)) {
      EndPoint endPoint = klas.getAnnotation(EndPoint.class);
      List<Method> methods = new ArrayList<>();
      Map<String, Cmd> commands = new HashMap<>();
      for (Method m : klas.getMethods()) {
        Command command = m.getAnnotation(Command.class);
        if (command != null) {
          methods.add(m);
          if (commands.containsKey(command.name())) {
            throw new RuntimeException("Duplicate commands " + command.name());
          }
          commands.put(command.name(), new Cmd(command.name(), obj, m));
        }
      }
      if (commands.isEmpty()) {
        throw new RuntimeException("No method with @Command in class: " + klas.getName());
      }
      SpecProvider specProvider = readSpec(endPoint, methods);
      return List.of(new AnnotatedApi(specProvider, endPoint, commands, null));
    } else {
      List<Api> apis = new ArrayList<>();
      for (Method m : klas.getMethods()) {
        EndPoint endPoint = m.getAnnotation(EndPoint.class);
        if (endPoint == null) continue;
        Cmd cmd = new Cmd("", obj, m);
        SpecProvider specProvider = readSpec(endPoint, List.of(m));
        apis.add(new AnnotatedApi(specProvider, endPoint, Map.of("", cmd), null));
      }
      if (!allowEmpty && apis.isEmpty()) {
        throw new RuntimeException("Invalid Class : " + klas.getName() + " No @EndPoints");
      }

      return apis;
    }
  }

  protected AnnotatedApi(
      SpecProvider specProvider, EndPoint endPoint, Map<String, Cmd> commands, Api fallback) {
    super(specProvider);
    this.endPoint = endPoint;
    this.fallback = fallback;
    this.commands = commands;
    this.singletonCommand = commands.get("");
  }

  @Override
  public Name getPermissionName(AuthorizationContext request) {
    return endPoint.permission();
  }

  private static SpecProvider readSpec(EndPoint endPoint, List<Method> m) {
    return () -> {
      Map<String, Object> map = new LinkedHashMap<>();
      List<String> methods = new ArrayList<>();
      for (SolrRequest.METHOD method : endPoint.method()) {
        methods.add(method.name());
      }
      map.put("methods", methods);
      map.put("url", new ValidatingJsonMap(Map.of("paths", Arrays.asList(endPoint.path()))));
      Map<String, Object> cmds = new HashMap<>();

      for (Method method : m) {
        Command command = method.getAnnotation(Command.class);
        if (command != null && !command.name().isEmpty()) {
          cmds.put(command.name(), AnnotatedApi.createSchema(method));
        }
      }
      if (!cmds.isEmpty()) {
        map.put("commands", cmds);
      }
      return new ValidatingJsonMap(map);
    };
  }

  @Override
  public void call(SolrQueryRequest req, SolrQueryResponse rsp) {
    if (singletonCommand != null) {
      singletonCommand.invoke(req, rsp, null, null);
      return;
    }

    List<CommandOperation> cmds = req.getCommands(true);
    boolean allExists = true;
    for (CommandOperation cmd : cmds) {
      if (!commands.containsKey(cmd.name)) {
        cmd.addError("No such command supported: " + cmd.name);
        allExists = false;
      }
    }
    if (!allExists) {
      if (fallback != null) {
        fallback.call(req, rsp);
        return;
      } else {
        throw new SolrErrorWrappingException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Error processing commands",
            CommandOperation.captureErrors(cmds));
      }
    }

    // Read all payloads first, so that an invalid one is rejected before any command runs
    final List<Object> payloads = new ArrayList<>(cmds.size());
    for (CommandOperation cmd : cmds) {
      payloads.add(commands.get(cmd.name).readPayload(cmd));
    }

    for (int i = 0; i < cmds.size(); i++) {
      final CommandOperation cmd = cmds.get(i);
      TraceUtils.ifNotNoop(req.getSpan(), (span) -> span.addEvent("Command: " + cmd.name));
      commands.get(cmd.name).invoke(req, rsp, cmd, payloads.get(i));
    }

    List<Map<String, Object>> errs = CommandOperation.captureErrors(cmds);
    if (!errs.isEmpty()) {
      log.error("{}{}", ERR, Utils.toJSONString(errs));
      throw new SolrErrorWrappingException(SolrException.ErrorCode.BAD_REQUEST, ERR, errs);
    }
  }

  static class Cmd {
    final String command;
    final MethodHandle method;
    final Object obj;

    int paramsCount;
    Class<?> parameterClass;
    boolean isWrappedInPayloadObj = false;

    Cmd(String command, Object obj, Method method) {
      this.command = command;
      this.obj = obj;
      try {
        this.method = MethodHandles.publicLookup().unreflect(method);
      } catch (IllegalAccessException e) {
        throw new RuntimeException("Unable to access method, may be not public or accessible ", e);
      }
      Class<?>[] parameterTypes = method.getParameterTypes();
      paramsCount = parameterTypes.length;
      if (parameterTypes.length == 1) {
        readPayloadType(method.getGenericParameterTypes()[0]);
      } else if (parameterTypes.length == 3) {
        if (parameterTypes[0] != SolrQueryRequest.class
            || parameterTypes[1] != SolrQueryResponse.class) {
          throw new RuntimeException("Invalid params for method " + method);
        }
        Type t = method.getGenericParameterTypes()[2];
        readPayloadType(t);
      }
      if (parameterTypes.length > 3) {
        throw new RuntimeException("Invalid params count for method " + method);
      }
    }

    private void readPayloadType(Type t) {
      if (t instanceof ParameterizedType typ) {
        if (typ.getRawType() == PayloadObj.class) {
          isWrappedInPayloadObj = true;
          if (typ.getActualTypeArguments().length == 0) {
            // this is a raw type
            parameterClass = Map.class;
            return;
          }
          Type t1 = typ.getActualTypeArguments()[0];
          if (t1 instanceof ParameterizedType parameterizedType) {
            parameterClass = (Class<?>) parameterizedType.getRawType();
          } else {
            parameterClass = (Class<?>) typ.getActualTypeArguments()[0];
          }
        }
      } else {
        parameterClass = (Class<?>) t;
      }
    }

    /** Converts the data of a command to the type that its method expects. */
    Object readPayload(CommandOperation cmd) {
      final Object data = cmd.getCommandData();
      if (parameterClass == null || parameterClass == Void.class) {
        return data;
      }
      if (data == null) {
        throw new SolrException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Command '" + cmd.name + "' requires a non-null payload");
      }
      // Only a single Map parameter gets the original parsed map, including its numeric types.
      final boolean asParsed = paramsCount == 1 && parameterClass == Map.class;
      if (asParsed || (!(data instanceof Map) && parameterClass.isInstance(data))) {
        return data;
      }
      try {
        return mapper.readValue(Utils.toJSONString(data), parameterClass);
      } catch (JsonProcessingException e) {
        throw UnknownPropertyHandler.toSolrException(e, "'" + cmd.name + "'");
      }
    }

    /** Reads the request body as the payload, for a method that doesn't implement a command. */
    private Object readBody(SolrQueryRequest req) {
      final Iterable<ContentStream> streams = req.getContentStreams();
      if (parameterClass == null || streams == null || !streams.iterator().hasNext()) {
        return null;
      }
      try {
        return mapper.readValue(streams.iterator().next().getStream(), parameterClass);
      } catch (JsonProcessingException e) {
        throw UnknownPropertyHandler.toSolrException(e, "the request body");
      } catch (IOException e) {
        throw new SolrException(SolrException.ErrorCode.BAD_REQUEST, "invalid payload", e);
      }
    }

    /**
     * @param cmd the command, or null if the request body is the payload itself
     * @param payload the result of {@link #readPayload}, or null if {@code cmd} is null
     */
    void invoke(SolrQueryRequest req, SolrQueryResponse rsp, CommandOperation cmd, Object payload) {
      // Read outside the try block: an invalid request body is not an error to log
      final Object o = cmd == null && paramsCount != 2 ? readBody(req) : payload;
      try {
        if (paramsCount == 2) {
          method.invoke(obj, req, rsp);
          return;
        }
        final PayloadObj<Object> payloadObj =
            new PayloadObj<>(
                cmd == null ? null : cmd.name,
                cmd == null ? null : cmd.getCommandData(),
                o,
                req,
                rsp);
        if (paramsCount == 1) {
          method.invoke(obj, payloadObj);
          checkForErrorInPayload(payloadObj);
        } else if (isWrappedInPayloadObj) {
          method.invoke(obj, req, rsp, payloadObj);
          checkForErrorInPayload(payloadObj);
        } else {
          method.invoke(obj, req, rsp, o);
          if (cmd != null) {
            checkForErrorInPayload(cmd);
          }
        }
      } catch (RuntimeException se) {
        log.error("Error executing command  ", se);
        throw se;
      } catch (Throwable e) {
        log.error("Error executing command : ", e);
        throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, e);
      }
    }

    @Override
    public int hashCode() {
      return Objects.hash(command, method, obj, paramsCount, parameterClass, isWrappedInPayloadObj);
    }

    @Override
    public boolean equals(Object rhs) {
      if (null == rhs) return false;
      if (this == rhs) return true;
      if (!(rhs instanceof Cmd rhsCast)) return false;

      return Objects.equals(command, rhsCast.command)
          && Objects.equals(method, rhsCast.method)
          && Objects.equals(obj, rhsCast.obj)
          && paramsCount == rhsCast.paramsCount
          && Objects.equals(parameterClass, rhsCast.parameterClass)
          && isWrappedInPayloadObj == rhsCast.isWrappedInPayloadObj;
    }

    private void checkForErrorInPayload(CommandOperation cmd) {
      if (cmd.hasError()) {
        throw new SolrErrorWrappingException(
            SolrException.ErrorCode.BAD_REQUEST,
            "Error executing command",
            CommandOperation.captureErrors(List.of(cmd)));
      }
    }
  }

  public static Map<String, Object> createSchema(Method m) {
    Type[] types = m.getGenericParameterTypes();
    Type t = null;
    if (types.length == 3)
      t = types[2]; // (SolrQueryRequest req, SolrQueryResponse rsp, PayloadObj<PluginMeta>)
    if (types.length == 1) t = types[0]; // (PayloadObj<PluginMeta>)
    if (t != null) {
      if (t instanceof ParameterizedType typ) {
        if (typ.getRawType() == PayloadObj.class) {
          t = typ.getActualTypeArguments()[0];
        }
      }
      return JsonSchemaCreator.getSchema(t);
    }
    return null;
  }
}
