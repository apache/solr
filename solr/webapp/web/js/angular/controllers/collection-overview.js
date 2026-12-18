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

solrAdminApp.controller('CollectionOverviewController',
function($scope, $routeParams, $timeout, CollectionsV2, SchemaV2, SchemaMeta, Constants, ApiErrorHandler) {
  $scope.resetMenu("collection-overview", Constants.IS_COLLECTION_PAGE);
  $scope.collectionName = $routeParams.core;

  // The schema metadata, shown when it has keys other than those derived by Solr.
  var loadSchemaMeta = function() {
    SchemaV2.getSchemaInfo("collections", $routeParams.core,
        {includeMetadata: true, showSolrMetadata: true}, function(error, data, response) {
      $timeout(function() {
        $scope.schemaMetaLoaded = true;
        if (error) {
          console.warn("Could not load schema metadata", error);
          $scope.schemaMetaView = null;
          return;
        }
        var view = SchemaMeta.view(SchemaMeta.schemaInfoOf(data, response).meta);
        var declared = view.entries.some(function(entry) { return !entry.derived; });
        $scope.schemaMetaView = declared ? view : null;
      });
    });
  };

  $scope.refresh = function() {
    loadSchemaMeta();
    CollectionsV2.listCollections({detailed: true, collection: $routeParams.core}, function(error, data, response) {
      $timeout(function() {
        if (error) { ApiErrorHandler.handle(response); return; }
        var collection = data.collectionsDetail && data.collectionsDetail[$routeParams.core];
        if (!collection) {
          return;
        }
        $scope.selectedCollection = collection;
        $scope.selectedCollection.name = $routeParams.core;
        $scope.rootUrl = Constants.ROOT_URL;
      });
    });
  };

  $scope.showReplica = function(replica) {
    replica.show = !replica.show;
  }

  $scope.hideShard = function(shard) {
    shard.hide = !shard.hide;
  }

  $scope.refresh();
});
