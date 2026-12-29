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
//helper for formatting JSON and others

solrAdminApp.controller('ParamSetsController',
  function($scope, $location, $routeParams, $timeout, ParamSet, ParamSetsV2, Constants, ApiErrorHandler) {

    $scope.paramsetList = [];

    $scope.resetMenu("paramsets", Constants.IS_COLLECTION_PAGE);

    $scope.sampleAPICommand = {
      "set": {
        "myQueries": {
          "defType": "edismax",
          "rows": "5",
          "df": "text_all"
        }
      }
    }

    $scope.selectParamset = function() {
      $location.search("paramset", $scope.name);
      $scope.getParamset($scope.name);
    }

    $scope.getParamset = function (paramset) {
      $scope.refresh();

      // The dropdown's blank option (deselecting) fires this with an empty name; the generated
      // client requires a real paramSetName, so just leave the content cleared in that case.
      if (!paramset) {
        return;
      }

      ParamSetsV2.getParamSet($scope.indexType(), $routeParams.core, paramset, function(error, data, response) {
        $timeout(function() {
          if (error) { ApiErrorHandler.handle(response); $scope.responseStatus = response; return; }

          $scope.responseStatus = "success";
          $scope.response = JSON.stringify(data, null, '  ');
          var apiPayload = {
            "set": data.params
          };
          // remove json key that is defined as "", it can't be submitted via the API.
          var paramsetName = Object.keys(apiPayload.set)[0];
          delete apiPayload.set[paramsetName][""]

          $scope.paramsetContent = JSON.stringify(apiPayload, null, '  ');
        });
      });
    }


    $scope.getParamsets = function () {
      $scope.refresh();

      ParamSetsV2.listParamSets($scope.indexType(), $routeParams.core, function(error, data, response) {
        $timeout(function() {
          if (error) { ApiErrorHandler.handle(response); $scope.responseStatus = response; return; }

          $scope.responseStatus = "success";
          $scope.response = JSON.stringify(data, null, '  ');
          $scope.paramsetList = data.params ? Object.keys(data.params) : [];
        });
      });
    }

    $scope.whenModeKnown(function() {
      $scope.getParamsets();
      if ($routeParams.paramset){
        $scope.name = $routeParams.paramset;
        $scope.getParamset($routeParams.paramset);
      }
    });

    $scope.refresh = function () {
      $scope.paramsetContent = "";
      $scope.placeholder = JSON.stringify($scope.sampleAPICommand, null, '  ');
    };
    $scope.refresh();

    $scope.submit = function () {
      if (!$scope.paramsetContent || !$scope.paramsetContent.trim()) {
        $scope.responseStatus = "error";
        $scope.response = "Please enter a Paramset(s) JSON payload before submitting. " +
          "(Checking \"Sample Paramset\" only shows an example -- copy it into the text area to use it.)";
        return;
      }

      var params = {};

      params.core = $routeParams.core;
      params.indexType = $scope.indexType();
      params.wt = "json";

      ParamSet.submit(params, $scope.paramsetContent, callback, failure);

      ///////
      function callback(success) {
        $scope.responseStatus = "success";
        delete success.$promise;
        delete success.$resolved;
        $scope.response = JSON.stringify(success, null, '  ');
        $scope.name = null;
        $scope.getParamsets();
      }
      function failure (failure) {
        $scope.responseStatus = failure;
      }
    }

    $scope.deleteParamset = function () {
      var params = {};

      params.core = $routeParams.core;
      params.indexType = $scope.indexType();
      params.wt = "json";

      var apiPayload = {
        "delete": [$scope.name]
      };

      ParamSet.submit(params, apiPayload, callback, failure);

      ///////
      function callback(success) {
        $scope.responseStatus = "success";
        delete success.$promise;
        delete success.$resolved;
        $scope.response = JSON.stringify(success, null, '  ');
        $scope.getParamsets();
      }
      function failure (failure) {
        $scope.responseStatus = failure;
      }
    }

  });
