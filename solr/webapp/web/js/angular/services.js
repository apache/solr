/*
 Licensed to the Apache Software Foundation (ASF) under one or more
 contributor license agreements.  See the NOTICE file distributed with
 this work for additional information regarding copyright ownership.
 The ASF licenses this file to You under the Apache License, Version 2.0
 (the "License"); you may not use this file except in compliance with
 the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

var solrAdminServices = angular.module('solrAdminServices', ['ngResource']);

// The generated v2 client caches GET responses by default. Set this here, once, since
// ApiClient.instance is shared across every *V2 factory below.
solrApi.ApiClient.instance.cache = false;

/** Returns a new instance of the named generated v2 API (e.g. 'CollectionsApi'). */
function newV2Api(apiName) {
  solrApi.ApiClient.instance.basePath = '/api';
  delete solrApi.ApiClient.instance.defaultHeaders["User-Agent"];
  return new solrApi[apiName]();
}

solrAdminServices.factory('Metrics',
  ['$resource', 'PrometheusParser', function($resource, PrometheusParser) {
    return $resource('/api/metrics', {"node": "@node", "_":Date.now()}, {
      get: {
        method: 'GET',
        headers: {'Accept': 'text/plain'},
        transformResponse: function(data) {
          // Parse the merged Prometheus text response
          try {
            return {metrics: PrometheusParser.parse(data)};
          } catch (e) {
            return {metrics: {}, error: e.message};
          }
        }
      },
      "raw": {
        method: 'GET',
        headers: {'Accept': 'text/plain'},
        params: {core: '@core'},
        transformResponse: function(data) {
          return {data: data};
        }
      }
    });
  }])
.factory('ApiErrorHandler',
    ['$rootScope', '$location', '$timeout', function($rootScope, $location, $timeout) {
      // v2 API calls go through the generated OpenAPI client, which uses superagent directly and
      // so never passes through Angular's $http -- meaning httpInterceptor in app.js (the global
      // error banner, 401 redirect, 403 handling) never fires for them. This mirrors
      // httpInterceptor's responseError handling for v2's superagent responses, so a failure looks
      // the same to the user regardless of which API generation served it. Call from any v2
      // callback's error branch: `if (error) { ApiErrorHandler.handle(response); return; }`
      function handle(response) {
        if (!response) {
          return;
        }
        // superagent callbacks fire outside Angular's digest cycle, so changes here are invisible
        // until the next digest -- $timeout both defers and triggers one.
        $timeout(function() {
          var url = (response.req && response.req.url) || '';
          if (response.status !== 401 && url.indexOf('/api/cluster/security/') !== -1) {
            // As in httpInterceptor, the Security screen shows these in its own dialog.
            var data = response.body && response.body.error ? response.body
                : {error: {msg: 'Request to ' + url + ' failed: HTTP ' + response.status
                    + (response.statusText ? ' ' + response.statusText : '')}};
            $rootScope.$broadcast('securityApiError',
                {status: response.status, data: data, config: {url: url}});
          } else if (response.status === 401) {
            var headers = response.headers || {};
            sessionStorage.setItem("auth.wwwAuthHeader", headers['www-authenticate']);
            sessionStorage.setItem("auth.authDataHeader", headers['x-solr-authdata']);
            sessionStorage.setItem("auth.statusText", response.statusText);
            sessionStorage.setItem("http401", "true");
            sessionStorage.removeItem("auth.scheme");
            sessionStorage.removeItem("auth.realm");
            sessionStorage.removeItem("auth.username");
            sessionStorage.removeItem("auth.header");
            sessionStorage.removeItem("auth.state");
            if ($location.path().includes('/login')) {
              if (!sessionStorage.getItem("auth.location")) {
                sessionStorage.setItem("auth.location", "/");
              }
            } else {
              sessionStorage.setItem("auth.location", $location.path());
              $location.path('/login');
            }
          } else if (response.status === 403) {
            $rootScope.showAuthzFailures = true;
          } else {
            url = url || (response.status + ' ' + $location.url());
            var body = response.body || {};
            var msg = (body.error && body.error.msg)
                || 'Request to ' + url + ' failed: HTTP ' + response.status
                    + (response.statusText ? ' ' + response.statusText : '');
            // MainController normally sets this up first, but don't assume that ordering here.
            $rootScope.exceptions = $rootScope.exceptions || {};
            $rootScope.exceptions[url] = {msg: msg};
          }
        });
      }
      return {handle: handle};
    }])
.factory('NodeTarget',
    ['$rootScope', function($rootScope) {
      var STORAGE_KEY = 'adminui.selectedNode';
      var state = {
        localNode: null,
        selectedNode: sessionStorage.getItem(STORAGE_KEY) || null,
        liveNodes: [],
        ready: false
      };

      function isRemote() {
        return !!(state.selectedNode && state.localNode && state.selectedNode !== state.localNode);
      }

      function persistSelected() {
        if (state.selectedNode) {
          sessionStorage.setItem(STORAGE_KEY, state.selectedNode);
        } else {
          sessionStorage.removeItem(STORAGE_KEY);
        }
      }

      function isNodeScopedUrl(url) {
        url = url || '';
        return /\/api\/node\/(system|threads|properties|logging\/messages)(?:\?|$)/.test(url)
            || /\/api\/cores(?:\?|$)/.test(url);
      }

      var pendingTarget = null;

      function withNodes(opts) {
        opts = opts || {};
        if (isRemote()) {
          pendingTarget = state.selectedNode;
        }
        return opts;
      }

      function unwrap(data, response) {
        if (!isRemote()) {
          return data;
        }
        var body = (response && response.body) || data || {};
        if (state.selectedNode && body[state.selectedNode]) {
          return body[state.selectedNode];
        }
        return data;
      }

      function needsSelection() {
        return state.liveNodes.length > 1 && !state.selectedNode;
      }

      function publish() {
        $rootScope.localNode = state.localNode;
        $rootScope.selectedNode = state.selectedNode;
        $rootScope.liveNodes = state.liveNodes;
        $rootScope.viewingRemoteNode = isRemote();
        $rootScope.needsNodeSelection = needsSelection();
      }

      function markReady() {
        if (!state.ready) {
          state.ready = true;
          publish();
        }
      }

      function whenReady(fn, scope) {
        if (state.ready) {
          fn();
          return angular.noop;
        }
        var unwatch = $rootScope.$watch(function() { return state.ready; }, function(ready) {
          if (!ready) {
            return;
          }
          unwatch();
          fn();
        });
        if (scope) {
          scope.$on('$destroy', unwatch);
        }
        return unwatch;
      }

      function setLocalNode(nodeName) {
        state.localNode = nodeName;
        publish();
      }

      function setLiveNodes(nodes) {
        state.liveNodes = (nodes || []).slice().sort();
        if (state.liveNodes.length <= 1) {
          state.selectedNode = state.localNode || state.liveNodes[0] || null;
          persistSelected();
        } else if (state.selectedNode && state.liveNodes.indexOf(state.selectedNode) === -1) {
          state.selectedNode = null;
          persistSelected();
        }
        publish();
        markReady();
      }

      function selectNode(nodeName) {
        if (!nodeName || nodeName === state.selectedNode) {
          return false;
        }
        state.selectedNode = nodeName;
        persistSelected();
        publish();
        return true;
      }

      function clear() {
        state.localNode = null;
        state.selectedNode = null;
        state.liveNodes = [];
        persistSelected();
        publish();
        markReady();
      }

      var plugins = solrApi.ApiClient.instance.plugins || [];
      plugins.push(function(request) {
        var target = pendingTarget;
        pendingTarget = null;
        if (!target) {
          return request;
        }
        var method = (request.method || 'GET').toUpperCase();
        if (method === 'GET' && isNodeScopedUrl(request.url)) {
          request.set('X-Solr-targetNode', target);
        }
        return request;
      });
      solrApi.ApiClient.instance.plugins = plugins;

      return {
        state: state,
        isRemote: isRemote,
        needsSelection: needsSelection,
        withNodes: withNodes,
        unwrap: unwrap,
        setLocalNode: setLocalNode,
        setLiveNodes: setLiveNodes,
        selectNode: selectNode,
        clear: clear,
        markReady: markReady,
        whenReady: whenReady
      };
    }])
.factory('CollectionsV2', function() { return newV2Api('CollectionsApi'); })
.factory('CoresV2', function() { return newV2Api('CoresApi'); })
.factory('LoggingV2', function() { return newV2Api('LoggingApi'); })
.factory('SystemV2', function() { return newV2Api('SystemApi'); })
.factory('AliasesV2', function() { return newV2Api('AliasesApi'); })
.factory('AuthenticationV2', function() { return newV2Api('AuthenticationApi'); })
.factory('AuthorizationV2', function() { return newV2Api('AuthorizationApi'); })
.factory('ShardsV2', function() { return newV2Api('ShardsApi'); })
.factory('ReplicasV2', function() { return newV2Api('ReplicasApi'); })
.factory('ConfigSetsV2', function() { return newV2Api('ConfigsetsApi'); })
.factory('ClusterV2', function() { return newV2Api('ClusterApi'); })
.factory('SegmentsV2', function() { return newV2Api('SegmentsApi'); })
.factory('SchemaDesignerV2', function() { return newV2Api('SchemaDesignerApi'); })
.factory('SchemaV2', function() { return newV2Api('SchemaApi'); })
.factory('ConfigV2', function() { return newV2Api('ConfigApi'); })
.factory('ConfigSetFiles',
 ['$http', function ($http) {
    // Fetches a single file from a configset via V2 /api/configsets/{name}/files/{path}.
    // Each path segment is encoded separately so subdirectory paths like "lang/stopwords.txt"
    // preserve their slashes (encoding them as %2F gets rejected by Jetty).
    // transformResponse is overridden to skip JSON parsing since files are raw text.
    return {
      get: function (params, successFn, errorFn) {
        var url = "/api/configsets/" + encodeURIComponent(params.configSet) +
                  "/files/" + params.filePath.split("/").map(encodeURIComponent).join("/");
        $http.get(url, {transformResponse: [function (data) { return data; }]}).then(
          function (response) { if (successFn) successFn({content: response.data}); },
          function (response) { if (errorFn) errorFn(response); }
        );
      }
    };
 }])
.factory('Zookeeper',
  ['$resource', function($resource) {
    // Tree browsing (formerly "simple"/"detail") moved to ZookeeperReadV2; this factory now only
    // covers the graph view's cluster state read, which has no v2 equivalent.
    return $resource('admin/zookeeper', {wt:'json', _:Date.now()}, {
      "clusterState": {params: {detail: "true", path: "/clusterstate.json"}}
    });
  }])
.factory('ZookeeperStatus',
  ['$resource', function($resource) {
    return $resource('admin/zookeeper/status', {wt:'json', _:Date.now()}, {
      "monitor": {}
    });
  }])
.factory('ZookeeperReadV2',
  ['$http', function($http) {
    // Hand-rolled rather than the generated solrApi.ZookeeperReadApi client: the generated
    // ApiClient.buildUrl() runs encodeURIComponent() on the whole zkPath value, turning its '/'
    // separators into %2F, which Jetty's URI-ambiguity checks reject for any path beyond a
    // single segment (even the root path "/" itself). SolrJ's generated Java client avoids this
    // by not encoding path params at all; we do the same here by building the URL ourselves.
    return {
      listNodes: function(zkPath, opts) {
        opts = opts || {};
        var params = {};
        if (opts.children !== undefined) {
          params.children = opts.children;
        }
        return $http.get('/api/cluster/zookeeper/children' + zkPath, {params: params});
      },
      readNode: function(zkPath) {
        // Content is raw znode bytes, not JSON -- skip Angular's default JSON-parsing attempt
        // (the server's Content-Type is negotiated and may say application/json even when the
        // body itself is plain text or XML).
        return $http.get('/api/cluster/zookeeper/data' + zkPath, {
          transformResponse: [function(data) { return data; }]
        });
      }
    };
  }])
.factory('NodeV2', function() { return newV2Api('NodeApi'); })
.factory('ReplicationV2', function() { return newV2Api('ReplicationApi'); })
.factory('Replication',
  ['$resource', function($resource) {
    return $resource(':core/replication', {'wt':'json', core: "@core", '_':Date.now()}, {
      "command": {params: {}}
    });
  }])
.factory('CoreInfo',
  ['$resource', function($resource) {
    return $resource(':core/admin/info', {wt:'json', core: "@core", _:Date.now()});
  }])
.factory('Update',
  ['$resource', function($resource) {
    return $resource(':core/:handler', {core: '@core', wt:'json', _:Date.now(), handler:'update'}, {
      "commit": {params: {commit: "true"}},
      "post": {headers: {'Content-type': 'application/json'}, method: "POST", params: {handler: '@handler'}},
      "postJson": {headers: {'Content-type': 'application/json'}, method: "POST", params: {handler: '@handler'}},
      "postXml": {headers: {'Content-type': 'text/xml'}, method: "POST", params: {handler: '@handler'}},
      "postCsv": {headers: {'Content-type': 'application/csv'}, method: "POST", params: {handler: '@handler'}}
    });
  }])
.factory('ParamSetsV2', function() { return newV2Api('ParamSetsApi'); })
.factory('ParamSet',
  ['$resource', function($resource) {
    // Creating, updating and deleting paramsets is still on ModifyParamSetAPI (/config/params) --
    // reading them goes through ParamSetsV2 instead (see paramsets.js, query.js).
    // NB: unlike v1's flexible routing, the v2 API requires knowing up front whether ":core" is a
    // collection name (SolrCloud) or an actual core name (standalone/user-managed) --
    // /api/collections/... 500s in standalone mode (it tries to resolve aliases, which needs ZK),
    // and there's no such thing as a "collection" there anyway. Callers must pass "indexType" as
    // "collections" or "cores" (see paramsets.js, driven by $scope.isCloudEnabled).
    return $resource('/api/:indexType/:core/config/params', {core: '@core', indexType: '@indexType', wt:'json', _:Date.now()}, {
      "submit": {headers: {'Content-type': 'application/json'}, method: "POST"}
    });
  }])
.service('FileUpload', function ($http) {
    this.upload = function(params, file, success, error){
        var url = "" + params.core + "/" + params.handler + "?";
        raw = params.raw;
        delete params.core;
        delete params.handler;
        delete params.raw;
        url += $.param(params);
        if (raw && raw.length>0) {
            if (raw[0] != "&") raw = "&" + raw;
            url += raw;
        }
        var fd = new FormData();
        fd.append('file', file);
        $http.post(url, fd, {
            transformRequest: angular.identity,
            headers: {'Content-Type': undefined}
        }).then(function(response) {
            success(response.data);
        }, function(response) {
            error(response.data);
        });
    }
})
.filter('splitByComma', function() {
  return function(input) {
    return input === undefined ? input : input.split(',');
  }
})
.factory('Luke',
  ['$resource', function($resource) {
    return $resource(':core/admin/luke', {core: '@core', wt:'json', _:Date.now()}, {
      "index":  {params: {numTerms: 0, show: 'index'}},
      "raw": {params: {numTerms: 0}},
      "schema": {params: {show:'schema'}},
      "field": {},
      "fields": {params: {show:'schema'}, interceptor: {
          response: function(response) {
              var fieldsAndTypes = [];
              for (var field in response.data.schema.fields) {
                fieldsAndTypes.push({group: "Fields", label: field, value: "fieldname=" + field});
              }
              for (var type in response.data.schema.types) {
                fieldsAndTypes.push({group: "Types", label: type, value: "fieldtype=" + type});
              }
              return fieldsAndTypes;
          }
      }}
    });
  }])
.factory('Analysis',
  ['$resource', function($resource) {
    return $resource(':core/analysis/field', {core: '@core', wt:'json', _:Date.now()}, {
      "field": {params: {"analysis.showmatch": true}}
    });
  }])
.factory('Ping',
  ['$resource', function($resource) {
    return $resource(':core/admin/ping', {wt:'json', core: '@core', ts:Date.now(), _:Date.now()}, {
     "ping": {},
     "enable": {params:{action:"enable"}, headers: {doNotIntercept: "true"}},
     "disable": {params:{action:"disable"}, headers: {doNotIntercept: "true"}},
     "status": {params:{action:"status"}, headers: {doNotIntercept: "true"}
    }});
  }])
.factory('Files',
  ['$resource', function($resource) {
    return $resource(':core/admin/file', {'wt':'json', core: '@core', '_':Date.now()}, {
      "list": {},
      "get": {method: "GET", interceptor: {
          response: function(config) {return config;}
      }, transformResponse: function(data) {
          return data;
      }}
    });
  }])
.factory('Query',
    ['$resource', function($resource) {
       var toQueryString = function(params) {
           var qs = [];
           for (var key in params) {
               if (key != "core" && key != "handler") {
                   for (var i in params[key]) {
                       qs.push(key + "=" + encodeURIComponent(params[key][i]));
                   }
               }
           }
           return qs.sort().join("&");
       }
       var wrapRawResponse = function(data) {
           return {data: data}
       }
       var resource = $resource(':core/:handler', {core: '@core', handler: '@handler', '_':Date.now()}, {
           "query": {
             method: "GET",
             transformResponse: wrapRawResponse,
             headers: {doNotIntercept: "true"}
           },
           // Same request as "query" above, but as a form-encoded POST body instead of a query
           // string - for request params (e.g. a streaming expression) too large for a URL/header.
           "queryPost": {
             method: "POST",
             transformRequest: toQueryString,
             transformResponse: wrapRawResponse,
             headers: {
               'Content-Type': 'application/x-www-form-urlencoded',
               doNotIntercept: "true"
             }
           }
       });
       resource.url = function(params) {
           return "" + params.core + "/" + params.handler + "?" + toQueryString(params);
       }
       return resource;
}])
.factory('SchemaDesigner',
   ['$resource', '$http', function($resource, $http) {
     // Schema Designer's analyze (sample-doc upload/paste, dynamic content-type) and query
     // (arbitrary forwarded Solr query params) endpoints read their request bodies/params in ways
     // the OpenAPI-generated SchemaDesignerApi client can't express: analyze() always sends a null
     // body (the server deliberately reads the raw content stream, dispatched by Content-Type,
     // rather than a formal parameter) and query() takes no query params at all (the server
     // forwards arbitrary SolrParams straight through). Both stay on this plain $resource, like
     // ParamSet. Every other Schema Designer endpoint uses SchemaDesignerV2.
     var resource = $resource('/api/schema-designer/:configSet/:path', {wt: 'json', path: '@path', configSet: '@configSet', filePath: '@filePath', _:Date.now()}, {
       get: {method: "GET"},
       upload: {method: "POST", transformRequest: angular.identity, headers: {'Content-Type': undefined}, timeout: 90000}
     });
     // Posts pasted sample docs. Not a $resource action: those copy a string body into a Resource
     // object one character at a time, which freezes the browser for a large sample.
     resource.analyze = function (params, body, contentType, success, error) {
       var query = angular.extend({wt: 'json', _: Date.now()}, params);
       var url = '/api/schema-designer/' + encodeURIComponent(query.configSet) + '/analyze';
       delete query.configSet;
       delete query.path;
       $http.post(url, body, {params: query, headers: {'Content-Type': contentType}, timeout: 90000})
           .then(function (response) { success(response.data); }, error);
     };
     return resource;
}])
.factory('Security',
    ['$resource', function($resource) {
          return $resource('/api/cluster/security/:path', {wt: 'json', path: '@path', _:Date.now()}, {
            get: {method: "GET"}, post: {method: "POST", timeout: 90000}
        })
}])
.factory('AuthenticationService',
    ['base64', '$resource', function (base64, $resource) {
      var service = {};

      service.getOAuthTokens = function (url, data) {
        var serializedData = serialize(data);
        var resource = $resource(url, {}, {
          getToken: {
            method: 'POST',
            timeout: 10000,
            headers: {
              'Content-Type': 'application/x-www-form-urlencoded',
              'X-Requested-With': undefined // Set this header to undefined to prevent preflight requests
            },
            transformResponse: function (data) {
              return angular.fromJson(data);
            }
          }
        });
        return resource.getToken({}, serializedData).$promise;
      };

      var codeChallengeMethod = "S256";
      service.getCodeChallengeMethod = function getCodeChallengeMethod() {
        return codeChallengeMethod;
      }

      service.generateCodeVerifier = function generateCodeVerifier() {
        var codeVerifier = '';
        var possibleChars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~';
        for (var i = 0; i < 96; i++) {
          codeVerifier += possibleChars.charAt(Math.floor(Math.random() * possibleChars.length));
        }
        return codeVerifier;
      }

      service.generateCodeChallengeFromVerifier = async function generateCodeChallengeFromVerifier(v) {
        var hashed = await sha256(v);
        var base64encoded = base64urlencode(hashed);
        return base64encoded;
      }

      function sha256(str) {
        const shaObj = new jsSHA("SHA-256", "TEXT", { encoding: "UTF8" });
        shaObj.update(str);
        return shaObj.getHash("UINT8ARRAY");
      }

      function base64urlencode(a) {
        var str = "";
        var bytes = new Uint8Array(a);
        var len = bytes.byteLength;
        for (var i = 0; i < len; i++) {
          str += String.fromCharCode(bytes[i]);
        }
        return btoa(str)
          .replace(/\+/g, "-")
          .replace(/\//g, "_")
          .replace(/=+$/, "");
      }

      var serialize = function (obj) {
        var str = [];
        for (var p in obj) {
          if (obj.hasOwnProperty(p)) {
            str.push(encodeURIComponent(p) + "=" + encodeURIComponent(obj[p]));
          }
        }
        return str.join("&");
      };

        service.SetCredentials = function (username, password) {
          var authdata = base64.encode(username + ':' + password);

          // The V2 solrApi client picks this up automatically via the superagent plugin
          // registered in app.js .config().
          sessionStorage.setItem("auth.header", "Basic " + authdata);
          sessionStorage.setItem("auth.username", username);
        };

        service.ClearCredentials = function () {
          sessionStorage.removeItem("auth.header");
          sessionStorage.removeItem("auth.scheme");
          sessionStorage.removeItem("auth.realm");
          sessionStorage.removeItem("auth.username");
          sessionStorage.removeItem("auth.wwwAuthHeader");
          sessionStorage.removeItem("auth.statusText");
          localStorage.removeItem("auth.stateRandom");
          sessionStorage.removeItem("auth.nonce");
          sessionStorage.removeItem("auth.flow");
        };

        service.getAuthDataHeader = function () {
          try {
            var header64 = sessionStorage.getItem("auth.authDataHeader");
            var headerJson = base64.decode(header64);
            return JSON.parse(headerJson);
          } catch (e) {
            console.log("WARN: Wrong or missing X-Solr-AuthData header on 401 response " + e);
            return null;
          }
        };

        service.decodeJwtPart = function (jwtPart) {
          try {
            return JSON.parse(base64.urldecode(jwtPart));
          } catch (e) {
            console.log("WARN: Invalid format of JWT part: " + e);
            return {};
          }
        };

        service.isJwtCallback = function (hash) {
          var hp = this.decodeHashParams(hash);
          // console.log("Decoded hash as " + JSON.stringify(hp, undefined, 2)); // For debugging callbacks
          return (hp['access_token'] && hp['token_type'] && hp['state']) || (hp['code'] && hp['state'])|| hp['error'];
        };

        service.decodeHashParams = function(hash) {
          // access_token, token_type, expires_in, state, code
          if (hash == null || hash.length === 0) {
            return {};
          }
          var params = {};
          var parts = hash.split("&");
          for (var p in parts) {
            var kv = parts[p].split("=");
            if (kv.length === 2) {
              params[kv[0]] = decodeURIComponent(kv[1]);
            } else {
              console.log("Invalid callback URI, got parameter " + parts[p] + " but expected key=value");
            }
          }
          return params;
        };

        return service;
      }]);

// Schema metadata: the "meta" maps of the schema, its fields, dynamic fields and field types.
(function() {
  var SOLR_PREFIX = "solr:";
  var DC_PREFIX = "dc:";

  var schemaInfoOf = function(data, response) {
    return data?.schema || response?.body?.schema || {};
  };

  var byName = function(list) {
    var map = Object.create(null);
    (list || []).forEach(function(item) {
      map[item.name] = item.meta || {};
    });
    return map;
  };

  // Looks up metadata by name; a declared item without metadata maps to an empty object.
  var lookup = function(schema) {
    return {
      schema: schema.meta || {},
      fields: byName(schema.fields),
      dynamicFields: byName(schema.dynamicFields),
      types: byName(schema.fieldTypes)
    };
  };

  // Prefixes are case-insensitive, and an unprefixed key is taken as "dc:" + key. The server does
  // the same for DCMI terms (SchemaMetadataVocabulary.qualifiedKey), the only unprefixed keys it
  // accepts; it rejects other unprefixed keys itself.
  var qualifiedKey = function(key) {
    var colon = key.indexOf(":");
    if (colon < 0) return DC_PREFIX + key;
    return key.substring(0, colon).toLowerCase() + key.substring(colon);
  };

  // The key under which meta holds a DCMI term: the unprefixed key, else the "dc:" one in any case.
  var termKey = function(meta, term) {
    if (!meta) return undefined;
    // Metadata keys come from users, so they may shadow Object.prototype members.
    if (Object.hasOwn(meta, term)) return term;
    var qualified = DC_PREFIX + term;
    return Object.keys(meta).find(function(key) {
      return qualifiedKey(key) === qualified;
    });
  };

  var isSolrKey = function(key) {
    return key.toLowerCase().indexOf(SOLR_PREFIX) === 0;
  };

  var isScalar = function(value) {
    return value === null || typeof value !== "object";
  };

  var formatValue = function(value) {
    if (isScalar(value)) return String(value);
    if (Array.isArray(value)) {
      return value.every(isScalar) ? value.map(String).join(", ") : JSON.stringify(value);
    }
    var keys = Object.keys(value);
    if (keys.every(function(k) { return isScalar(value[k]); })) {
      return keys.map(function(k) { return k + ": " + value[k]; }).join(", ");
    }
    return JSON.stringify(value);
  };

  var description = function(meta) {
    var key = termKey(meta, "description");
    return key === undefined || meta[key] == null ? undefined : formatValue(meta[key]);
  };

  // The rows of a metadata table: the title and description first, then the other keys in their
  // order. "solr:" entries are marked as derived by Solr. A map value also has its own rows, for
  // a nested table.
  var view = function(meta) {
    meta = meta || {};
    var leading = ["title", "description"].map(function(term) {
      return termKey(meta, term);
    }).filter(function(key) { return key !== undefined; });
    var keys = leading.concat(Object.keys(meta).filter(function(key) {
      return !leading.includes(key);
    }));
    return {
      entries: keys.map(function(key) {
        var value = meta[key];
        var entry = {key: key, value: formatValue(value), derived: isSolrKey(key)};
        if (!isScalar(value) && !Array.isArray(value) && Object.keys(value).length > 0) {
          entry.rows = Object.keys(value).map(function(subKey) {
            return {key: subKey, value: formatValue(value[subKey])};
          });
        }
        return entry;
      })
    };
  };

  var withoutSolrKeys = function(meta) {
    var result = {};
    Object.keys(meta || {}).forEach(function(key) {
      if (!isSolrKey(key)) result[key] = meta[key];
    });
    return result;
  };

  // Parses metadata typed as JSON and checks its keys; returns {meta} or {errors}.
  var parseJson = function(text) {
    var meta;
    if (!text?.trim()) {
      meta = {};
    } else {
      try {
        meta = JSON.parse(text);
      } catch (e) {
        return {errors: ["Metadata is not valid JSON: " + e.message]};
      }
    }
    if (meta === null || typeof meta !== "object" || Array.isArray(meta)) {
      return {errors: ["Metadata must be a JSON object."]};
    }
    var errors = [];
    var seen = Object.create(null);
    Object.keys(meta).forEach(function(key) {
      var qualified = qualifiedKey(key);
      if (isSolrKey(key)) {
        errors.push("\"" + key + "\": solr: keys are set by Solr.");
      } else if (Object.hasOwn(seen, qualified)) {
        errors.push("\"" + seen[qualified] + "\" and \"" + key + "\" are the same key.");
      } else {
        seen[qualified] = key;
      }
    });
    return errors.length > 0 ? {errors: errors} : {meta: meta};
  };

  solrAdminServices.factory('SchemaMeta', ['SchemaV2', function(SchemaV2) {
    return {
      // Gets the schema with its metadata, including the keys derived by Solr, and calls
      // callback(error, schema, response).
      load: function(indexType, core, callback) {
        SchemaV2.getSchemaInfo(indexType, core, {includeMetadata: true, showSolrMetadata: true},
            function(error, data, response) {
          callback(error, error ? null : schemaInfoOf(data, response), response);
        });
      },
      lookup: lookup,
      termKey: termKey,
      description: description,
      view: view,
      withoutSolrKeys: withoutSolrKeys,
      parseJson: parseJson
    };
  }]);
})();
