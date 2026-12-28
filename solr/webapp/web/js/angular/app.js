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

/* SOLR-14120: Providing a manual definition for the methods 'includes' and 'startsWith' to support Internet Explorer 11. */
if (!String.prototype.includes) {
  String.prototype.includes = function(search, start) { 'use strict';
  if (search instanceof RegExp) {
    throw TypeError('first argument must not be a RegExp');
  }
  if (start === undefined) { start = 0; }
    return this.indexOf(search, start) !== -1;
  };
}
if (!Array.prototype.includes) {
  Object.defineProperty(Array.prototype, "includes", {
    enumerable: false,
    value: function(obj) {
    var newArr = this.filter(function(el) {
      return el == obj;
    });
    return newArr.length > 0;
    }
  });
}
if (!String.prototype.startsWith) {
  Object.defineProperty(String.prototype, 'startsWith', {
    value: function(search, rawPos) {
    var pos = rawPos > 0 ? rawPos|0 : 0;
    return this.substring(pos, pos + search.length) === search;
    }
  });
}

var solrAdminApp = angular.module("solrAdminApp", [
  "ngResource",
  "ngRoute",
  "ngCookies",
  "ngtimeago",
  "solrAdminServices",
  "localytics.directives",
  "ab-base64",
  "ui.grid"
]);

solrAdminApp.config([
  '$locationProvider', function($locationProvider) {
    $locationProvider.hashPrefix('');
}])
.config([
  '$routeProvider', function($routeProvider) {
    $routeProvider.
      when('/', {
        templateUrl: 'partials/index.html',
        controller: 'IndexController'
      }).
      when('/ui', {
        redirectTo: 'ui/index.html'
      }).
      when('/unknown', {
        templateUrl: 'partials/unknown.html',
        controller: 'UnknownController'
      }).
      when('/login', {
        templateUrl: 'partials/login.html',
        controller: 'LoginController'
      }).
      when('/login/:route', {
        templateUrl: 'partials/login.html',
        controller: 'LoginController'
      }).
      when('/~logging', {
        templateUrl: 'partials/logging.html',
        controller: 'LoggingController'
      }).
      when('/~logging/level', {
        templateUrl: 'partials/logging-levels.html',
        controller: 'LoggingLevelController'
      }).
      when('/~cloud', {
        templateUrl: 'partials/cloud.html',
        controller: 'CloudController'
      }).
      when('/~cores', {
        templateUrl: 'partials/cores.html',
        controller: 'CoreAdminController'
      }).
      when('/~cores/:corename', {
        templateUrl: 'partials/cores.html',
        controller: 'CoreAdminController'
      }).
      when('/~collections', {
        templateUrl: 'partials/collections.html',
        controller: 'CollectionsController'
      }).
      when('/~collections/:collection', {
        templateUrl: 'partials/collections.html',
        controller: 'CollectionsController'
      }).
      when('/~threads', {
        templateUrl: 'partials/threads.html',
        controller: 'ThreadsController'
      }).
      when('/~java-properties', {
        templateUrl: 'partials/java-properties.html',
        controller: 'JavaPropertiesController'
      }).
      when('/:core/core-overview', {
        templateUrl: 'partials/core_overview.html',
        controller: 'CoreOverviewController'
      }).
      when('/:core/alias-overview', {
        templateUrl: 'partials/alias_overview.html',
        controller: 'AliasOverviewController'
      }).
      when('/:core/collection-overview', {
        templateUrl: 'partials/collection_overview.html',
        controller: 'CollectionOverviewController'
      }).
      when('/:core/analysis', {
        templateUrl: 'partials/analysis.html',
        controller: 'AnalysisController'
      }).
      when('/:core/documents', {
        templateUrl: 'partials/documents.html',
        controller: 'DocumentsController'
      }).
      when('/:core/paramsets', {
        templateUrl: 'partials/paramsets.html',
        controller: 'ParamSetsController'
      }).
      when('/:core/files', {
        templateUrl: 'partials/files.html',
        controller: 'FilesController'
      }).
      when('/:core/plugins', {
        templateUrl: 'partials/plugins.html',
        controller: 'PluginsController',
        reloadOnSearch: false
      }).
      when('/:core/plugins/:legacytype', {
        templateUrl: 'partials/plugins.html',
        controller: 'PluginsController',
        reloadOnSearch: false
      }).
      when('/:core/query', {
        templateUrl: 'partials/query.html',
        controller: 'QueryController'
      }).
      when('/:core/stream', {
        templateUrl: 'partials/stream.html',
        controller: 'StreamController'
      }).
      when('/:core/sqlquery', {
        templateUrl: 'partials/sqlquery.html',
        controller: 'SQLQueryController'
      }).
      when('/:core/replication', {
        templateUrl: 'partials/replication.html',
        controller: 'ReplicationController'
      }).
      when('/:core/schema', {
        templateUrl: 'partials/schema.html',
        controller: 'SchemaController'
      }).
      when('/:core/segments', {
        templateUrl: 'partials/segments.html',
        controller: 'SegmentsController'
      }).
      when('/~schema-designer', {
        templateUrl: 'partials/schema-designer.html',
        controller: 'SchemaDesignerController'
      }).
      when('/~security', {
        templateUrl: 'partials/security.html',
        controller: 'SecurityController'
      }).
      otherwise({
        templateUrl: 'partials/unknown.html',
        controller: 'UnknownController'
      });
}])
.constant('Constants', {
  IS_ROOT_PAGE: 1,
  IS_CORE_PAGE: 2,
  IS_COLLECTION_PAGE: 3,
  ROOT_URL: "/"
})
.filter('uriencode', function() {
  return window.encodeURIComponent;
})
.filter('highlight', function($sce) {
  return function(input, lang) {
    if (lang && input && hljs.getLanguage(lang)) return hljs.highlight(input, {language: lang}).value;
    return input;
  }
})
.filter('unsafe', function($sce) { return $sce.trustAsHtml; })
.directive('loadingStatusMessage', function() {
  return {
    link: function($scope, $element, attrs) {
      var show = function() {$element.css('display', 'block')};
      var hide = function() {$element.css('display', 'none')};
      $scope.$on('loadingStatusActive', show);
      $scope.$on('loadingStatusInactive', hide);
    }
  };
})
.directive('escapePressed', function () {
    return function (scope, element, attrs) {
        element.bind("keydown keypress", function (event) {
            if(event.which === 27) {
                scope.$apply(function (){
                    scope.$eval(attrs.escapePressed);
                });
                event.preventDefault();
            }
        });
    };
})
// A metadata view (SchemaMeta.view) as a key/value table.
.directive('metaTable', function() {
  return {
    restrict: 'E',
    scope: {view: '<'},
    templateUrl: 'partials/meta_table.html'
  };
})
// Sets the title of each <option> of an ng-options select from a map of option value to title.
// Chosen copies an option's title to its list item, so the title shows as a tooltip there too.
.directive('optionTitles', function($timeout) {
  return {
    link: function(scope, element, attrs) {
      scope.$watch(attrs.optionTitles, function(titles) {
        $timeout(function() {
          var changed = false;
          element.find('option').each(function() {
            var value = (this.value || '').replace(/^string:/, '');
            var title = titles?.[value] || '';
            if (this.title !== title) {
              this.title = title;
              changed = true;
            }
          });
          if (changed) {
            element.trigger('chosen:updated');
          }
        }, 0, false);
      });
    }
  };
})
.directive('focusWhen', function($timeout) {
  return {
    link: function(scope, element, attrs) {
      scope.$watch(attrs.focusWhen, function(value) {
        if(value === true) {
          $timeout(function() {
            element[0].focus();
          }, 100);
        }
      });
    }
  };
})
.directive('scrollableWhenSmall', function($window) {
  return {
    link: function(scope, element, attrs) {
      var w = angular.element($window);

      var checkFixedMenu = function() {
        var shouldScroll = w.height() < (element.height() + $('#header').height() + 40);
        element.toggleClass( 'scroll', shouldScroll);
      };
      w.bind('resize', checkFixedMenu);
      w.bind('load', checkFixedMenu);
    }
  }
})
.filter('readableSeconds', function() {
    return function(input) {
    seconds = parseInt(input||0, 10);
    var minutes = Math.floor( seconds / 60 );
    var hours = Math.floor( minutes / 60 );

    var text = [];
    if( 0 !== hours ) {
      text.push( hours + 'h' );
      seconds -= hours * 60 * 60;
      minutes -= hours * 60;
    }

    if( 0 !== minutes ) {
      text.push( minutes + 'm' );
      seconds -= minutes * 60;
    }

    if( 0 !== seconds ) {
      text.push( ( '0' + seconds ).substr( -2 ) + 's' );
    }
    return text.join(' ');
  };
})
.filter('number', function($locale) {
    return function(input) {
        var sep = {
          'de_CH' : '\'',
          'de' : '.',
          'en' : ',',
          'es' : '.',
          'it' : '.',
          'ja' : ',',
          'sv' : ' ',
          'tr' : '.',
          '_' : '' // fallback
        };

        var browser = {};
        var match = $locale.id.match( /^(\w{2})([-_](\w{2}))?$/ );
        if (match[1]) {
            browser.language = match[1].toLowerCase();
        }
        if (match[1] && match[3]) {
            browser.locale = match[1] + '_' + match[3];
        }

        return ( input || 0 ).toString().replace(/\B(?=(\d{3})+(?!\d))/g,
            sep[ browser.locale ] || sep[ browser.language ] || sep['_']);
    };
})
.filter('orderObjectBy', function() {
  return function(items, field, reverse) {
    var filtered = [];
    angular.forEach(items, function(item) {
      filtered.push(item);
    });
    filtered.sort(function (a, b) {
      return (a[field] > b[field] ? 1 : -1);
    });
    if(reverse) filtered.reverse();
    return filtered;
  };
})
.directive('jstree', function($parse) {
    return {
        restrict: 'EA',
        scope: {
          data: '=',
          onSelect: '&'
        },
        link: function(scope, element, attrs) {
            // Bind once; previously this was inside the $watch which stacked listeners
            // on every data change and could fire synchronously during a digest,
            // triggering $rootScope:inprog.
            element.on("select_node.jstree", function (event, data) {
                scope.$applyAsync(function() {
                  scope.onSelect({url: data.node.a_attr.href, data: data});
                });
            });

            scope.$watch("data", function(newValue, oldValue) {
              if (newValue && !jQuery.isEmptyObject(newValue)) {
                  var treeConfig = {
                    'core' : {
                      'animation' : 0,
                      'worker': false
                    }
                  };

                  $(element).jstree(treeConfig);

                  // This is done to ensure that the data can be refreshed if it is updated behind the scenes.
                  // Putting the data in the treeConfig makes it stack and doesn't update.
                  $(element).jstree(true).settings.core.data = scope.data;
                  $(element).jstree(true).refresh();

                  $(element).jstree('open_node','li:first');
                }
            }, true);
        }
    };
})
.directive('connectionMessage', function() {
  return {
    link: function($scope, $element, attrs) {
      var show = function() {$element.css('display', 'block')};
      var hide = function() {$element.css('display', 'none')};
      $scope.$on('connectionStatusActive', show);
      $scope.$on('connectionStatusInactive', hide);
    }
  };
})
.factory('httpInterceptor', function($q, $rootScope, $location, $timeout, $injector) {
  var activeRequests = 0;

  var started = function(config) {
    if (activeRequests == 0) {
      $rootScope.$broadcast('loadingStatusActive');
    }
    if ($rootScope.exceptions[config.url]) {
      delete $rootScope.exceptions[config.url];
    }
    if (config.url && config.url.startsWith("/api/cluster/security/")) {
      // Clear any stale security panel error when a new security request starts
      $rootScope.$broadcast('securityApiClearError');
    }
    activeRequests++;
    if (sessionStorage.getItem("auth.header")) {
      config.headers['Authorization'] = sessionStorage.getItem("auth.header");
    }
    if (!config.timeout) {
      config.timeout = 10000;
    }
    return config || $q.when(config);
  };

  var ended = function(response) {
    activeRequests--;
    if (activeRequests == 0) {
      $rootScope.$broadcast('loadingStatusInactive');
    }
    $rootScope.showAuthzFailures = false;
    if ($rootScope.retryCount>0) {
      $rootScope.connectionRecovered = true;
      $rootScope.retryCount=0;
      $timeout(function() {
        $rootScope.connectionRecovered=false;
        $rootScope.$broadcast('connectionStatusInactive');
      },2000);
    }
    if (!$location.path().startsWith('/login') && !$location.path().startsWith('/unknown')) {
      sessionStorage.removeItem("http401");
      sessionStorage.removeItem("auth.state");
      sessionStorage.removeItem("auth.statusText");
    }
    return response || $q.when(response);
  };

  // Not every failure carries Solr's {error: {msg}} body: a proxied node may be down, Jetty may
  // answer with HTML, or the request may time out with no response at all.
  var errorMessage = function(rejection) {
    var data = rejection.data;
    var error = data && data.error;
    if (error && error.msg) {
      return error.msg;
    }
    if (typeof error === 'string' && error) {
      return error;
    }
    var status = rejection.status > 0
        ? 'HTTP ' + rejection.status + (rejection.statusText ? ' ' + rejection.statusText : '')
        : 'no response';
    return 'Request to ' + rejection.config.url + ' failed: ' + status;
  };

  var failed = function(rejection) {
    activeRequests--;
    if (activeRequests == 0) {
      $rootScope.$broadcast('loadingStatusInactive');
    }
    if (rejection.config.headers.doNotIntercept) {
        return rejection;
    }

    // Schema Designer and Security panels handle errors internally to provide a better user experience than the global error handler
    var isHandledBySchemaDesigner = rejection.config.url && rejection.config.url.startsWith("/api/schema-designer/");
    var isHandledBySecurity = rejection.config.url && rejection.config.url.startsWith("/api/cluster/security/");
    // HTTP 510 means a feature is switched off in solr.xml, e.g. metrics collection. The screen
    // asking for that data explains it in place, so skip the global error banner.
    var isDisabledFeature = rejection.status === 510 && rejection.config.url && rejection.config.url.endsWith("/api/metrics");
    if (rejection.status === 0) {
      $rootScope.$broadcast('connectionStatusActive');
      if (!$rootScope.retryCount) $rootScope.retryCount=0;
      $rootScope.retryCount ++;
      var $http = $injector.get('$http');
      var result = $http(rejection.config);
      return result;
    } else if (rejection.status === 401 && !isHandledBySchemaDesigner) {
      // Authentication redirect
      var headers = rejection.headers();
      var wwwAuthHeader = headers['www-authenticate'];
      sessionStorage.setItem("auth.wwwAuthHeader", wwwAuthHeader);
      sessionStorage.setItem("auth.authDataHeader", headers['x-solr-authdata']);
      sessionStorage.setItem("auth.statusText", rejection.statusText);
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
    } else if (rejection.status === 403 && !isHandledBySchemaDesigner && !isHandledBySecurity) {
      // No permission
      $rootScope.showAuthzFailures = true;
    } else if (isHandledBySecurity) {
      // Let the security panel surface the detailed error in its own dialog
      $rootScope.$broadcast('securityApiError', rejection);
    } else if (!isDisabledFeature) {
      // schema designer prefers to handle errors itself
      if (!isHandledBySchemaDesigner) {
        $rootScope.exceptions[rejection.config.url] = {msg: errorMessage(rejection)};
      }
    }
    return $q.reject(rejection);
  };

  return {request: started, response: ended, responseError: failed};
})
.config(function($httpProvider, $qProvider) {
  $httpProvider.interceptors.push("httpInterceptor");
  // Force BasicAuth plugin to serve us a 'Authorization: xBasic xxxx' header so browser will not pop up login dialogue
  $httpProvider.defaults.headers.common['X-Requested-With'] = 'XMLHttpRequest';
  // The V2 solrApi client (superagent-based) never goes through $httpProvider, so X-Requested-With
  // (for the same popup-suppression trick) needs its own copy here.
  solrApi.ApiClient.instance.defaultHeaders['X-Requested-With'] = 'XMLHttpRequest';
  // Authorization is set via a superagent plugin instead of defaultHeaders, so it's re-read from
  // sessionStorage on every request -- same as $http gets via httpInterceptor.started above -- and
  // there's a single place to keep in sync (nowhere else should touch
  // solrApi.ApiClient.instance.defaultHeaders['Authorization']).
  solrApi.ApiClient.instance.plugins = [function(request) {
    if (sessionStorage.getItem("auth.header")) {
      request.set('Authorization', sessionStorage.getItem("auth.header"));
    }
    return request;
  }];
  // Suppress AngularJS 1.6+ "Possibly unhandled rejection" console noise; errors are handled via callbacks and the security/schema-designer error dialogs
  $qProvider.errorOnUnhandledRejections(false);
})
.directive('fileModel', function ($parse) {
    return {
        restrict: 'A',
        link: function(scope, element, attrs) {
            var model = $parse(attrs.fileModel);
            var modelSetter = model.assign;

            element.bind('change', function(){
                scope.$apply(function(){
                    modelSetter(scope, element[0].files[0]);
                });
            });
        }
    };
});

solrAdminApp.controller('MainController', function($scope, $route, $rootScope, $location, $timeout, CoresV2, CollectionsV2, AliasesV2, SystemV2, ClusterV2, Ping, Constants, SchemaDesigner, ApiErrorHandler, NodeTarget) {

  $rootScope.exceptions={};
  var cloudLandingDone = false;

  $rootScope.toggleException = function() {
    $scope.showException=!$scope.showException;
  };

  $scope.refresh = function() {
      $scope.cores = [];
      $scope.collections = [];
      $scope.aliases = [];
      $scope.liveNodes = [];
  }

  $scope.permissions = permissions;
  $scope.isPermitted = function (permissions) {
    return hasAllRequiredPermissions(permissions, $scope.usersPermissions);
  }

  var menuGeneration = 0;
  var loadCoresForSelectedNode = function(pageType, generation, currentCoreName) {
    if (NodeTarget.needsSelection()) {
      $scope.cores = [];
      delete $scope.currentCore;
      $scope.viewingRemoteNode = false;
      return;
    }
    CoresV2.getAllCoreStatus(NodeTarget.withNodes({indexInfo: false}), function(error, data, response) {
      $timeout(function() {
        if (generation !== menuGeneration) { return; }
        if (error) { ApiErrorHandler.handle(response); return; }
        var payload = NodeTarget.unwrap(data, response) || {};
        var status = payload.status || {};
        var initFailures = payload.initFailures || {};
        $scope.cores = [];
        delete $scope.currentCore;
        for (var key in status) {
          var core = status[key];
          if (core.name.startsWith("._designer_")) {
            continue;
          }
          $scope.cores.push(core);
          if ((!$scope.isCloudEnabled || pageType == Constants.IS_CORE_PAGE) && core.name == currentCoreName) {
              $scope.currentCore = core;
          }
        }
        $scope.showInitFailures = Object.keys(initFailures).length>0;
        $scope.initFailures = initFailures;
        $scope.viewingRemoteNode = NodeTarget.isRemote();
      });
    });
  };

  $scope.refresh();

  // Runs callback once isCloudEnabled is known. v2 paths depend on it (/api/collections or
  // /api/cores), and resetMenu sets it asynchronously, so a page opened directly may not know it
  // yet. Call it on a page's scope, so the watch ends with that page.
  $scope.whenModeKnown = function(callback) {
    if (this.isCloudEnabled !== undefined) {
      callback();
      return;
    }
    var unwatch = this.$watch('isCloudEnabled', function(value) {
      if (value === undefined) return;
      unwatch();
      callback();
    });
  };

  // The v2 path segment for the current page's core: v2 has no v1-style core-or-collection
  // routing, so a collection name needs "collections" and a core name "cores". Only meaningful
  // once whenModeKnown has fired.
  $scope.indexType = function() {
    return this.isCloudEnabled ? "collections" : "cores";
  };

  $scope.resetMenu = function(page, pageType) {
    var generation = ++menuGeneration;
    var currentCoreName = $route.current.params.core;
    var currentCollectionName = currentCoreName;
    // Keep a same-collection selection while refreshing, but never show links for a different route.
    if (pageType === Constants.IS_COLLECTION_PAGE && $scope.currentCollection &&
        $scope.currentCollection.name !== currentCollectionName) {
      delete $scope.currentCollection;
    }
    // Standalone never hits listClusterNodes; fetch cores here (also before mode is known).
    if (!$scope.isCloudEnabled) {
      loadCoresForSelectedNode(pageType, generation, currentCoreName);
    }

    SystemV2.getNodeSystemInfo({}, function(error, data, response) {
      $timeout(function() {
        if (generation !== menuGeneration) { return; }
        if (error) {
          ApiErrorHandler.handle(response);
          // Settle mode so pages waiting on isCloudEnabled do not hang.
          $scope.isCloudEnabled = false;
          NodeTarget.clear();
          return;
        }
        $scope.isCloudEnabled = !!(data.mode && data.mode.match(/solrcloud/i));
        if ($scope.isCloudEnabled) {
          if (!cloudLandingDone && $location.path() === '/' && !NodeTarget.state.selectedNode) {
            cloudLandingDone = true;
            $location.url('/~cloud?view=nodes');
          } else {
            cloudLandingDone = true;
          }
        }
        $scope.usersPermissions = data.security.permissions;
        $scope.isSecurityEnabled = data.security.authenticationPlugin != null;
        if (!$scope.isCloudEnabled) {
          NodeTarget.clear();
          $scope.liveNodes = [];
          $scope.selectedNode = null;
          $scope.viewingRemoteNode = false;
          $scope.needsNodeSelection = false;
        } else if (data.node) {
          NodeTarget.setLocalNode(data.node);
          $scope.localNode = data.node;
          $scope.selectedNode = NodeTarget.state.selectedNode;
        }

        $scope.isSchemaDesignerEnabled = $scope.isPermitted([
          permissions.CONFIG_EDIT_PERM,
          permissions.SCHEMA_EDIT_PERM,
          permissions.READ_PERM,
          permissions.UPDATE_PERM
        ]);

        if ($scope.isCloudEnabled) {
          ClusterV2.listClusterNodes(function(error, nodesData, response) {
            $timeout(function() {
              if (generation !== menuGeneration) { return; }
              if (error) {
                ApiErrorHandler.handle(response);
                NodeTarget.setLiveNodes([]);
              } else {
                NodeTarget.setLiveNodes(nodesData.nodes || []);
              }
              // Core pages only show cores of the node serving the UI, so that node is the target.
              if (pageType === Constants.IS_CORE_PAGE && NodeTarget.needsSelection()) {
                NodeTarget.selectNode(NodeTarget.state.localNode);
              }
              $scope.liveNodes = NodeTarget.state.liveNodes;
              $scope.selectedNode = NodeTarget.state.selectedNode;
              $scope.viewingRemoteNode = NodeTarget.isRemote();
              $scope.needsNodeSelection = NodeTarget.needsSelection();
              if (pageType === Constants.IS_CORE_PAGE && NodeTarget.isRemote()) {
                $location.url('/');
                return;
              }
              loadCoresForSelectedNode(pageType, generation, currentCoreName);
            });
          });
          CollectionsV2.listCollections({}, function (error, cdata, response) {
            $timeout(function() {
              if (generation !== menuGeneration) { return; }
              if (error) { ApiErrorHandler.handle(response); return; }
              AliasesV2.getAliases(function (error, adata, response) {
                $timeout(function() {
                  if (generation !== menuGeneration) { return; }
                  if (error) { ApiErrorHandler.handle(response); return; }
                  var aliases = [];
                  var collections = [];
                  var currentCollection;
                  for (var key in adata.aliases) {
                    var details = adata.aliases[key];
                    var alias = {name: details.name, collections: details.collections, type: 'alias', properties: details.properties};
                    aliases.push(alias);
                    if (pageType == Constants.IS_COLLECTION_PAGE && alias.name == currentCollectionName) {
                      currentCollection = alias;
                    }
                  }
                  for (var key in cdata.collections) {
                    if (cdata.collections[key].startsWith("._designer_")) {
                      continue; // ignore temp designer collections
                    }
                    var collection = {name: cdata.collections[key], type: 'collection'};
                    collections.push(collection);
                    if (pageType == Constants.IS_COLLECTION_PAGE && collection.name == currentCollectionName) {
                      currentCollection = collection;
                    }
                  }

                  var aliasesAndCollections = aliases;
                  if (aliases.length > 0) {
                    aliasesAndCollections = aliasesAndCollections.concat({name:'-----'});
                  }
                  $scope.aliases = aliases;
                  $scope.collections = collections;
                  $scope.aliases_and_collections = aliasesAndCollections.concat(collections);
                  $scope.currentCollection = currentCollection;
                });
              });
            });
          });
        }

        $scope.showEnvironment = data.environment !== undefined;
        if (data.environment) {
          $scope.environment = data.environment;
          var env_labels = {'prod': 'Production', 'stage': 'Staging', 'test': 'Test', 'dev': 'Development'};
          $scope.environment_label = env_labels[data.environment];
          if (data.environment_label) {
            $scope.environment_label = data.environment_label;
          }
          if (data.environment_color) {
            $scope.environment_color = data.environment_color;
          }
        }
      });
    });

    $scope.showingLogging = page.lastIndexOf("logging", 0) === 0;
    $scope.showingCloud = page.lastIndexOf("cloud", 0) === 0;
    $scope.page = page;
    $scope.pageType = pageType;
    // logging-levels is cluster-wide (nodes=all), so omit it from the Node badge pages.
    $scope.isNodeScopedPage =
      (pageType === Constants.IS_CORE_PAGE && !NodeTarget.isRemote()) ||
      /^(index|logging|java-props|threads|cores)$/.test(page);
    $scope.currentUser = sessionStorage.getItem("auth.username");
    $scope.http401 = sessionStorage.getItem("http401");
  };

  // Keep long node names scrollable in the open Chosen list; #menu-wrapper steals wheel otherwise.
  var stretchNodeResultRows = function(ul) {
    if (!ul) {
      return;
    }
    var lis = ul.querySelectorAll('li.active-result');
    var max = ul.clientWidth;
    var i;
    for (i = 0; i < lis.length; i++) {
      lis[i].style.minWidth = '';
      if (lis[i].scrollWidth > max) {
        max = lis[i].scrollWidth;
      }
    }
    for (i = 0; i < lis.length; i++) {
      lis[i].style.minWidth = max + 'px';
    }
    if (ul.scrollWidth > max) {
      max = ul.scrollWidth;
      for (i = 0; i < lis.length; i++) {
        lis[i].style.minWidth = max + 'px';
      }
    }
  };
  var bindNodeResultsWheel = function(el) {
    if (!el || el.getAttribute('data-node-wheel') === '1') {
      return;
    }
    el.setAttribute('data-node-wheel', '1');
    el.addEventListener('wheel', function(e) {
      var canX = el.scrollWidth > el.clientWidth;
      var canY = el.scrollHeight > el.clientHeight;
      var absX = Math.abs(e.deltaX);
      var absY = Math.abs(e.deltaY);
      if (canX && (e.shiftKey || absX > absY || !canY)) {
        el.scrollLeft += (e.shiftKey && !e.deltaX) ? e.deltaY : (e.deltaX || e.deltaY);
        e.preventDefault();
        e.stopPropagation();
      } else if (canY) {
        e.stopPropagation();
      }
    }, {passive: false});
  };
  var syncNodeSelectorTitle = function() {
    var chosen = document.querySelector('#node_selector_select_chosen > a.chosen-single');
    if (chosen) {
      chosen.title = $scope.selectedNode || '';
    }
  };
  $scope.$watch('selectedNode', function() {
    $timeout(syncNodeSelectorTitle);
  });
  $scope.$watchCollection('liveNodes', function() {
    $timeout(syncNodeSelectorTitle);
  });
  angular.element(document).on('chosen:showing_dropdown', '#node_selector_select', function() {
    $timeout(function() {
      var results = document.querySelector('#node_selector_select_chosen .chosen-results');
      stretchNodeResultRows(results);
      bindNodeResultsWheel(results);
    });
  });
  $scope.$on('$destroy', function() {
    angular.element(document).off('chosen:showing_dropdown', '#node_selector_select');
  });

  $scope.onSelectedNodeChange = function() {
    if (!$scope.selectedNode) {
      return;
    }
    if (!NodeTarget.selectNode($scope.selectedNode)) {
      return;
    }
    $scope.viewingRemoteNode = NodeTarget.isRemote();
    $scope.needsNodeSelection = NodeTarget.needsSelection();
    if ($scope.isNodeScopedPage && !($scope.pageType === Constants.IS_CORE_PAGE && NodeTarget.isRemote())) {
      $route.reload();
      return;
    }
    $location.url('/');
  };

  $scope.showHideMenu = function() {
    $scope.http401 = sessionStorage.getItem("http401");
  };

  $scope.isMultiDestAlias = function(selectedColl) {
    return selectedColl && selectedColl.type === 'alias' && selectedColl.collections.length > 1;
  };

  $scope.ping = function() {
    Ping.ping({core: $scope.currentCore.name}, function(data) {
      $scope.showPing = true;
      $scope.pingMS = data.responseHeader.QTime;
    });
    // @todo .attr( 'title', '/admin/ping is not configured (' + xhr.status + ': ' + error_thrown + ')' );
  };

  $scope.dumpCloud = function() {
      $scope.$broadcast("cloud-dump");
  }

  $scope.showCore = function(core) {
    if (core && !NodeTarget.isRemote()) {
      $location.url("/" + core.name + "/core-overview");
    }
  }

  $scope.showCollection = function(collection) {
    if (!collection || !collection.type) {
      return;
    }
    if ($route.current && $route.current.params && $route.current.params.core === collection.name) {
      return;
    }
    if (collection.type === 'collection') {
      $location.url("/" + collection.name + "/collection-overview")
    } else if (collection.type === 'alias') {
      $location.url("/" + collection.name + "/alias-overview")
    }
  };

  $scope.$on('$routeChangeStart', function() {
      ++menuGeneration;
      $rootScope.exceptions = {};
  });
});
