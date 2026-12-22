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

var cookie_schema_browser_autoload = 'schema-browser_autoload';

// SchemaV2 (the generated OpenAPI client) uses superagent directly, so genuine transport/auth
// failures (401/403, network errors) surface as the callback's `error` argument. A schema
// validation failure (e.g. "field type already exists") is now a proper non-200 status too
// (server-side fix), so `error` alone would suffice going forward -- but this also checks
// `data && data.error` defensively, in case some other schema response ever reports a failure
// with a 200 status the way this one used to.
//
// The ErrorInfo body carries two messages: a generic top-level `msg` (e.g. "error processing
// commands", the same for every failure) and, for schema-bulk/field-type operations, a `details`
// array of per-operation failures each with their own specific `errorMessages`. Prefer the
// specific per-operation message when present -- it's what's actually actionable -- and only
// fall back to the generic `msg` when there's no per-operation detail to show instead.
function schemaApiErrorMessage(data, response) {
    var err = (data && data.error) || (response && response.body && response.body.error) || {};
    if (Array.isArray(err.details)) {
        var messages = [];
        err.details.forEach(function(detail) {
            if (Array.isArray(detail.errorMessages)) {
                messages = messages.concat(detail.errorMessages);
            }
        });
        if (messages.length > 0) {
            return messages.join(" ");
        }
    }
    if (err.msg) {
        return err.msg;
    }
    return (response && response.statusText) || "Unknown error";
}

function isAuthError(response) {
    return response?.status === 401 || response?.status === 403;
}

solrAdminApp.controller('SchemaController',
    function($scope, $routeParams, $location, $cookies, $timeout, Luke, Constants, SchemaV2, ConfigV2, ApiErrorHandler, SchemaMeta) {
        $scope.resetMenu("schema", Constants.IS_COLLECTION_PAGE);

        var schemaIndexType = function() {
            return $scope.isCloudEnabled ? "collections" : "cores";
        };

        $scope.refresh = function () {
            Luke.schema({core: $routeParams.core}, function (schema) {
                Luke.raw({core: $routeParams.core}, function (index) {
                    var data = mergeIndexAndSchemaData(index, schema.schema);

                    $scope.fieldsAndTypes = getFieldsAndTypes(data);
                    $scope.is = {};

                    var search = $location.search();
                    leftbar = {};
                    $scope.isField = $scope.isDynamicField = $scope.isType = false;
                    $scope.showing = true;
                    if (search.field) {
                        $scope.selectedType = "Field";
                        $scope.is.field = true;
                        $scope.name = search.field;
                        leftbar.fields = [$scope.name];
                        var field = data.fields[$scope.name];
                        leftbar.types = [field.type];
                        if (field.dynamicBase) leftbar.dynamicFields = [field.dynamicBase];
                        if (field.copySources && field.copySources.length>0) {
                            leftbar.copyFieldSources = copyFieldReferences(
                                field.copySources, schema.schema.fields, $scope.name, true);
                        }
                        if (field.copyDests && field.copyDests.length>0) {
                            leftbar.copyFieldDests = copyFieldReferences(
                                field.copyDests, schema.schema.fields, $scope.name, false);
                        }
                        $scope.fieldOrType = "field=" + $scope.name;
                    } else if (search["dynamic-field"]) {
                        $scope.selectedType = "Dynamic Field";
                        $scope.is.dynamicField = true;
                        $scope.name = search["dynamic-field"];
                        leftbar.dynamicFields = [$scope.name];
                        leftbar.types = [data.dynamic_fields[$scope.name].type];
                        $scope.fieldOrType = "dynamic-field=" + $scope.name;
                    } else if (search.type) {
                        $scope.selectedType = "Type";
                        $scope.is.type = true;
                        $scope.name = search.type;
                        leftbar.types = [$scope.name];
                        leftbar.fields = filterFields("fields", data, $scope.name);
                        leftbar.dynamicFields = filterFields("dynamic_fields", data, $scope.name);
                        $scope.fieldOrType = "type=" + $scope.name;
                    } else {
                        $scope.showing = false;
                    }
                    $scope.leftbar = leftbar;
                    $scope.core = $routeParams.core;
                    $scope.uniqueKeyField = data.unique_key_field;
                    $scope.similarity = data.similarity; 
                    if ($scope.similarity && $scope.similarity.className) {
                        $scope.similarity.className = shortenPackages($scope.similarity.className); 
                    }
                    $scope.isUniqueKeyField = ($scope.selectedType == "Field" && $scope.name == $scope.uniqueKeyField);

                    $scope.display = getFieldProperties(data, $routeParams.core, $scope.is, $scope.name);
                    $scope.analysis = getAnalysisInfo(data, $scope.is, $scope.name);

                    $scope.isAutoload = $cookies[cookie_schema_browser_autoload] == "true";
                    if ($scope.isAutoload) {
                        $scope.toggleTerms();
                    }

                    $scope.types = Object.keys(schema.schema.types);

                    $scope.dynamicBases = Object.create(null);
                    for (var fieldName in data.fields) {
                        if (data.fields[fieldName].dynamicBase) {
                            $scope.dynamicBases[fieldName] = data.fields[fieldName].dynamicBase;
                        }
                    }
                    updateMetaView();
                });
            });
            $scope.whenModeKnown(function() {
                loadMetadata();
                loadConfig();
            });
        };

        var loadMetadata = function() {
            SchemaMeta.load(schemaIndexType(), $routeParams.core, function(error, schema, response) {
                $timeout(function() {
                    if (error) {
                        if (isAuthError(response)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            console.warn("Could not load schema metadata", error);
                        }
                        $scope.meta = null;
                    } else {
                        $scope.meta = SchemaMeta.lookup(schema);
                    }
                    updateMetaView();
                });
            });
        };

        var loadConfig = function() {
            ConfigV2.getConfig(schemaIndexType(), $routeParams.core, {}, function(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        ApiErrorHandler.handle(response);
                        return;
                    }
                    var schemaFactory = data.config && data.config.schemaFactory;
                    $scope.isSchemaUpdatable = !schemaFactory || schemaFactory.class == "ManagedIndexSchemaFactory";
                });
            });
        };
        $scope.refresh();

        // What each kind of schema item needs for showing and editing its metadata.
        var META_KINDS = {
            field: {map: "fields", label: "field", get: "getFieldInfo",
                op: "replace-field", key: "field"},
            dynamicField: {map: "dynamicFields", label: "dynamic field", get: "getDynamicFieldInfo",
                op: "replace-dynamic-field", key: "dynamicField"},
            type: {map: "types", label: "field type", get: "getFieldTypeInfo",
                op: "replace-field-type", key: "fieldType"}
        };

        var selectedKind = function() {
            var is = $scope.is || {};
            if (is.field) return META_KINDS.field;
            if (is.dynamicField) return META_KINDS.dynamicField;
            if (is.type) return META_KINDS.type;
            return null;
        };

        // Metadata of a declared field, or of the dynamic field that a field name matches.
        var fieldMeta = function(name) {
            if (!$scope.meta) return undefined;
            if ($scope.meta.fields[name] !== undefined) return $scope.meta.fields[name];
            var base = $scope.dynamicBases?.[name];
            return base ? $scope.meta.dynamicFields[base] : undefined;
        };

        var updateMetaView = function() {
            var meta = $scope.meta;
            $scope.schemaMetaView = meta ? SchemaMeta.view(meta.schema) : null;
            $scope.selectedMeta = null;
            $scope.pickerTitles = {};
            if (!meta) return;

            var kind = $scope.showing ? selectedKind() : null;
            var selected;
            if (kind === META_KINDS.field) {
                selected = fieldMeta($scope.name);
            } else if (kind) {
                selected = meta[kind.map][$scope.name];
            }
            if (selected !== undefined) {
                $scope.selectedMeta = SchemaMeta.view(selected);
                if (kind === META_KINDS.field && meta.fields[$scope.name] === undefined) {
                    $scope.selectedMeta.inheritedFrom = $scope.dynamicBases[$scope.name];
                }
            }

            // Descriptions by picker value (field=, dynamic-field=, type=), also used as tooltips.
            var titles = {};
            ($scope.fieldsAndTypes || []).forEach(function(entry) {
                var eq = entry.value.indexOf("=");
                var prefix = entry.value.substring(0, eq);
                var name = entry.value.substring(eq + 1);
                var itemMeta;
                if (prefix === "field") {
                    itemMeta = fieldMeta(name);
                } else {
                    itemMeta = meta[prefix === "dynamic-field" ? "dynamicFields" : "types"][name];
                }
                var description = SchemaMeta.description(itemMeta);
                if (description) titles[entry.value] = description;
            });
            $scope.pickerTitles = titles;
        };

        $scope.editMeta = function(target) {
            var kind = target === "schema" ? null : selectedKind();
            if (target !== "schema" && !kind) return;
            $scope.hideAll();
            var current = kind ? $scope.meta[kind.map][$scope.name] : $scope.meta.schema;
            $scope.metaEditor = {
                kind: kind,
                name: $scope.name,
                label: kind ? kind.label + " " + $scope.name : "the schema",
                derived: {entries: SchemaMeta.view(current).entries.filter(function(e) { return e.derived; })},
                // The metadata as loaded, to tell on save whether it was changed since.
                loaded: SchemaMeta.withoutSolrKeys(current),
                json: JSON.stringify(SchemaMeta.withoutSolrKeys(current), null, 2)
            };
            $scope.showMetaEditor = true;
        };

        $scope.saveMeta = function() {
            var editor = $scope.metaEditor;
            // Ignores Save while a save is running, and after one succeeded: the editor closes
            // shortly, and editor.loaded is still the metadata from before that save, so another
            // save would warn about the user's own change.
            if (editor.saving || editor.saved) return;
            delete editor.errors;
            delete editor.changed;
            var parsed = SchemaMeta.parseJson(editor.json);
            if (parsed.errors) {
                editor.errors = parsed.errors;
                return;
            }
            var indexType = schemaIndexType();
            var core = $routeParams.core;
            editor.saving = true;

            // A response callback that runs onSuccess(response), or shows the error in the editor.
            // A step that sends another request sets editor.saving again.
            var handled = function(onSuccess) {
                return function(error, data, response) {
                    $timeout(function() {
                        delete editor.saving;
                        if (!error && !data?.error) {
                            onSuccess(response);
                        } else if (isAuthError(response)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            editor.errors = [schemaApiErrorMessage(data, response)];
                        }
                    });
                };
            };
            var change = function(operation) {
                editor.saving = true;
                SchemaV2.bulkSchemaModification(indexType, core, {schemaChange: [operation]},
                    handled(function(response) {
                        var header = response?.body?.responseHeader;
                        editor.noReindex = !!header && header.reindexRequired === false;
                        editor.saved = true;
                        $timeout(function() {
                            if ($scope.metaEditor === editor) $scope.hideAll();
                            loadMetadata();
                        }, 1500);
                    }));
            };

            // Saving replaces the whole metadata map, so a change made since the editor was opened,
            // such as a key added from another tab, would be lost. Stops and shows the current
            // metadata instead, and returns false, if the metadata is no longer what was loaded.
            var unchangedSinceLoaded = function(currentMeta) {
                var current = SchemaMeta.withoutSolrKeys(currentMeta);
                if (angular.equals(current, editor.loaded)) return true;
                editor.changed = {meta: current, view: SchemaMeta.view(current)};
                return false;
            };

            var kind = editor.kind;
            if (!kind) {
                SchemaMeta.load(indexType, core, function(error, schema, response) {
                    handled(function() {
                        if (unchangedSinceLoaded(schema.meta)) {
                            change({operationType: "set-schema-meta", meta: parsed.meta});
                        }
                    })(error, null, response);
                });
                return;
            }
            // Re-read the definition right before replacing it, so the properties sent are current.
            SchemaV2[kind.get](indexType, core, editor.name, {includeMetadata: true}, handled(function(response) {
                var definition = response?.body?.[kind.key];
                if (!definition) {
                    editor.errors = ["Could not read the current definition of " + editor.label + "."];
                    return;
                }
                if (!unchangedSinceLoaded(definition.meta)) return;
                change(angular.extend({}, definition, {operationType: kind.op, meta: parsed.meta}));
            }));
        };

        // After a warning that the metadata was changed since the editor was opened: puts the
        // current metadata in the editor, dropping the edits made there.
        $scope.reloadMeta = function() {
            var editor = $scope.metaEditor;
            editor.loaded = editor.changed.meta;
            editor.json = JSON.stringify(editor.changed.meta, null, 2);
            delete editor.changed;
        };

        // After that warning: saves the edits anyway, replacing the current metadata. Warns again
        // if the metadata changes once more before the save.
        $scope.overwriteMeta = function() {
            var editor = $scope.metaEditor;
            editor.loaded = editor.changed.meta;
            $scope.saveMeta();
        };

        // Builds the meta of a new field from the Add form; returns {meta} or {errors}.
        var newFieldMeta = function() {
            var parsed = SchemaMeta.parseJson($scope.newMeta.json);
            if (parsed.errors) return parsed;
            var description = ($scope.newMeta.description || "").trim();
            if (!description) return parsed;
            if (SchemaMeta.termKey(parsed.meta, "description") !== undefined) {
                return {errors: ["Description set twice: in the description input and in the JSON."]};
            }
            return {meta: angular.extend({"dc:description": description}, parsed.meta)};
        };

        var newFieldOperation = function() {
            var built = newFieldMeta();
            if (built.errors) {
                $scope.addErrors = built.errors;
                return null;
            }
            var operation = angular.extend({}, $scope.newField);
            if (Object.keys(built.meta).length > 0) {
                operation.meta = built.meta;
            }
            return operation;
        };

        $scope.selectFieldTypeManipulationOption = function() {
            $scope.fieldTypeObj = $scope.fieldTypeManipulationOption.template;
        }

        $scope.showHelp = function (id) {
            if ($scope.helpId && ($scope.helpId === id || id === '')) {
                delete $scope.helpId;
            } else {
                $scope.helpId = id;
            }
        };

        $scope.selectFieldOrType = function() {
            $location.search($scope.fieldOrType);
        }

        $scope.toggleAnalyzer = function(analyzer) {
            analyzer.show = !analyzer.show;
        }

        $scope.loadTermInfo = function() {
            var params = {fl: $scope.name, core: $routeParams.core};
            if ($scope.topTermsCount) {
                params.numTerms = $scope.topTermsCount;
            }
            $scope.isLoadingTerms = true;
            Luke.field(params, function (data) {
                $scope.isLoadingTerms = false;
                $scope.termInfo = getTermInfo(data.fields[$scope.name]);
                if (!$scope.topTermsCount) {
                    $scope.topTermsCount = $scope.termInfo.termCount;
                }
            });
        }

        $scope.toggleTerms = function() {
            $scope.showTerms = !$scope.showTerms;

            if ($scope.showTerms) {
                $scope.loadTermInfo();
            }
        }

        $scope.loadAllTerms = function() {
            $scope.topTermsCount = $scope.termInfo.maxTerms;
            $scope.loadTermInfo();
        }

        $scope.toggleAutoload = function() {
            $scope.isAutoload = !$scope.isAutoload;
            $cookies[cookie_schema_browser_autoload] = $scope.isAutoload;
            console.log("cookie: " + $cookies[cookie_schema_browser_autoload]);
        }

        $scope.hideAll = function() {
            $scope.showAddField = false;
            $scope.showAddDynamicField = false;
            $scope.showAddCopyField = false;
            $scope.showManipulateFieldType = false;
            $scope.showMetaEditor = false;
            $scope.metaEditor = null;
        }

        var resetNewMeta = function() {
            $scope.newMeta = {description: "", json: ""};
            $scope.showMeta = false;
        };

        $scope.toggleAddField = function() {
            if ($scope.showAddField && $scope.adding == "field") {
                $scope.hideAll();
            } else {
                $scope.hideAll();
                $scope.showAddField = true;
                $scope.adding = "field";

                $scope.newField = {
                    stored: "true",
                    indexed: "true",
                    uninvertible: "true"
                }
                resetNewMeta();
                delete $scope.addErrors;
            }
        }

        $scope.addField = function() {
            delete $scope.addErrors;
            var operation = newFieldOperation();
            if (!operation) return;
            var indexType = schemaIndexType();
            SchemaV2.addField(indexType, $routeParams.core, $scope.newField.name,
                {upsertFieldOperation: operation}, function(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            $scope.addErrors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    $scope.added = true;
                    $timeout(function() {
                        $scope.showAddField = false;
                        $scope.added = false;
                        $scope.refresh();
                    }, 1500);
                });
            });
        }

        $scope.toggleAddDynamicField = function() {
            if ($scope.showAddField && $scope.adding == "dynamicField") {
                $scope.hideAll();
            } else {
                $scope.hideAll();
                $scope.showAddField = true;
                $scope.adding = "dynamicField";

                $scope.newField = {
                    stored: "true",
                    indexed: "true"
                }
                resetNewMeta();
                delete $scope.addErrors;
            }
        }

        $scope.addDynamicField = function() {
            delete $scope.addErrors;
            var operation = newFieldOperation();
            if (!operation) return;
            var indexType = schemaIndexType();
            SchemaV2.addDynamicField(indexType, $routeParams.core, $scope.newField.name,
                {upsertDynamicFieldOperation: operation}, function(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            $scope.addErrors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    $scope.added = true;
                    $timeout(function() {
                        $scope.showAddField = false;
                        $scope.added = false;
                        $scope.refresh();
                    }, 1500);
                });
            });
        }

        $scope.toggleAddCopyField = function() {
            if ($scope.showAddCopyField) {
                $scope.hideAll();
            } else {
                $scope.hideAll();
                $scope.showAddCopyField = true;

                $scope.copyField = {};
                delete $scope.addCopyFieldErrors;
            }
        }
        $scope.addCopyField = function() {
            delete $scope.addCopyFieldErrors;
            if (!$scope.copyField.source || !$scope.copyField.dest) {
                $scope.addCopyFieldErrors = ["Both source and destination fields are required."];
                return;
            }
            var indexType = schemaIndexType();
            var rule = {dest: $scope.copyField.dest};
            if ($scope.copyField.maxChars != null) {
                rule.maxChars = $scope.copyField.maxChars;
            }
            SchemaV2.appendCopyFields(indexType, $routeParams.core, $scope.copyField.source,
                [rule], function(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            $scope.addCopyFieldErrors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    $scope.showAddCopyField = false;
                    $timeout($scope.refresh, 1500);
                });
            });
        }

        $scope.toggleDelete = function() {
            $scope.showDelete = !$scope.showDelete;
        }

        $scope.delete = function() {
            var indexType = schemaIndexType();
            function callback(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            $scope.deleteErrors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    $scope.deleted = true;
                    $timeout(function() {
                        $location.search("");
                    }, 1500);
                });
            }
            if ($scope.is.field) {
                SchemaV2.deleteField(indexType, $routeParams.core, $scope.name, callback);
            } else if ($scope.is.dynamicField) {
                SchemaV2.deleteDynamicField(indexType, $routeParams.core, $scope.name, callback);
            } else {
                alert("TYPE NOT KNOWN");
            }
        }
        $scope.toggleDeleteCopyField = function(field) {
            field.show = !field.show;
            delete field.errors;
        }
        $scope.deleteCopyField = function(field, source, dest) {
            var indexType = schemaIndexType();
            SchemaV2.deleteCopyFieldsByDestination(indexType, $routeParams.core, source, dest,
                function(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            field.errors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    field.deleted = true;
                    $timeout($scope.refresh, 1500);
                });
            });
        }
        $scope.toggleManipulateFieldType = function() {
            if ($scope.showManipulateFieldType) {
                $scope.hideAll();
            } else {
                $scope.hideAll();
                $scope.showManipulateFieldType = true;

                $scope.adding = "fieldType";

                $scope.fieldTypeObj = ""
                delete $scope.addErrors;
            }
            $scope.fieldTypeManipulationOptions = getFieldTypeManipulationOptions();
            $scope.fieldTypeManipulationOption = $scope.fieldTypeManipulationOptions[0];
            $scope.selectFieldTypeManipulationOption();
        }

        $scope.manipulateFieldType = function() {
            delete $scope.manipulateFieldTypeErrors;
            var indexType = schemaIndexType();
            var parsed = JSON.parse($scope.fieldTypeObj);
            function callback(error, data, response) {
                $timeout(function() {
                    if (error || (data && data.error)) {
                        if (response && (response.status === 401 || response.status === 403)) {
                            ApiErrorHandler.handle(response);
                        } else {
                            $scope.manipulateFieldTypeErrors = [schemaApiErrorMessage(data, response)];
                        }
                        return;
                    }
                    $scope.added = true;
                    $timeout(function() {
                        $scope.showManipulateFieldType = false;
                        $scope.added = false;
                        $scope.refresh();
                    }, 1500);
                });
            }
            var fieldType = parsed["add-field-type"] || parsed["replace-field-type"];
            if (parsed["replace-field-type"]) {
                var schemaChange = [angular.extend({}, fieldType, {
                    operationType: "replace-field-type"
                })];
                SchemaV2.bulkSchemaModification(indexType, $routeParams.core, {schemaChange: schemaChange}, callback);
            } else if (fieldType) {
                SchemaV2.addFieldType(indexType, $routeParams.core, fieldType.name,
                    {upsertFieldTypeOperation: fieldType}, callback);
            } else if (parsed["delete-field-type"]) {
                SchemaV2.deleteFieldType(indexType, $routeParams.core, parsed["delete-field-type"].name, callback);
            } else {
                $scope.manipulateFieldTypeErrors = [
                    "Unrecognized operation - expected add-field-type, delete-field-type, or replace-field-type"
                ];
            }
        }
    }
);

var getFieldsAndTypes = function(data) {
    var fieldsAndTypes = [];
    var fields = Object.keys(data.fields).sort();
    for (var i in fields) {
        fieldsAndTypes.push({
            group: "Fields",
            value: "field=" + fields[i],
            label: fields[i]
        });
    }
    var dynamic_fields = Object.keys(data.dynamic_fields).sort();
    for (var i in dynamic_fields) {
        fieldsAndTypes.push({
            group: "Dynamic Fields",
            value: "dynamic-field=" + dynamic_fields[i],
            label: dynamic_fields[i]
        });
    }
    var types = Object.keys(data.types).sort();
    for (var i in types) {
        fieldsAndTypes.push({
            group: "Types",
            value: "type=" + types[i],
            label: types[i]
        });
    }
    return fieldsAndTypes;
};

var filterFields = function(type, data, name) {
    var fields = [];
    for (var i in data.types[name].fields) {
        var field = data.types[name].fields[i];
        if (data[type][field]) {
            fields.push(field)
        }
    }
    return fields.sort();
}

var mergeIndexAndSchemaData = function(index, schema) {

    var data = {
        unique_key_field: null,
        similarity: null,
        key: {},
        fields: {},
        dynamic_fields: {},
        types: {},
        relations: {
            f_df: {},
            f_t: {},
            df_f: {},
            df_t: {},
            t_f: {},
            t_df: {}
        }
    };

    data.fields = index.fields;

    data.key = index.info.key;

    data.unique_key_field = schema.uniqueKeyField;
    data.similarity = schema.similarity;

    data.dynamic_fields = schema.dynamicFields;
    data.types = schema.types;

    for (var field in schema.fields) {
        data.fields[field] =
            $.extend({}, data.fields[field], schema.fields[field]);
    }

    for (var field in data.fields) {
        var copy_dests = data.fields[field].copyDests;
        for (var i in copy_dests) {
            var copy_dest = copy_dests[i];
            if (!data.fields[copy_dest]) {
                data.fields[copy_dest] = {
                    partial: true,
                    copySources: []
                };
            }

            if (data.fields[copy_dest].partial) {
                data.fields[copy_dest].copySources.push(field);
            }
        }

        var copy_sources = data.fields[field].copySources;
        for (var i in copy_sources) {
            var copy_source = copy_sources[i];
            if (!data.fields[copy_source]) {
                data.fields[copy_source] = {
                    partial: true,
                    copyDests: []
                };
            }

            if (data.fields[copy_source].partial) {
                data.fields[copy_source].copyDests.push(field);
            }
        }

        data.relations.f_t[field] = data.fields[field].type;

        if (!data.relations.t_f[data.fields[field].type]) {
            data.relations.t_f[data.fields[field].type] = [];
        }
        data.relations.t_f[data.fields[field].type].push(field);

        if (data.fields[field].dynamicBase) {
            data.relations.f_df[field] = data.fields[field].dynamicBase;

            if (!data.relations.df_f[data.fields[field].dynamicBase]) {
                data.relations.df_f[data.fields[field].dynamicBase] = [];
            }
            data.relations.df_f[data.fields[field].dynamicBase].push(field);
        }
    }

    for (var dynamic_field in data.dynamic_fields) {
        data.relations.df_t[dynamic_field] = data.dynamic_fields[dynamic_field].type;

        if (!data.relations.t_df[data.dynamic_fields[dynamic_field].type]) {
            data.relations.t_df[data.dynamic_fields[dynamic_field].type] = [];
        }
        data.relations.t_df[data.dynamic_fields[dynamic_field].type].push(dynamic_field);
    }
    return data;
};

var getFieldProperties = function(data, core, is, name) {

    var display = {};

    display.partialState = is.field && !!data.fields[name].partial;

    display.columns = [];
    display.rows = [];
    var allFlags = "";

    var addRow = function(name, flags) {
        if (flags[0]!='(') {
            display.rows.push({name:name, flags:flags});
            for (var i in flags) {
                if (flags[i]!="-" && allFlags.indexOf(flags[i])<0) {
                    allFlags+=flags[i];
                }
            }
        } else {
            display.rows.push({name:name, comment:flags});
        }
    }

    // Identify the rows for our field property table
    if (is.field && data.fields[name]) {
        if (data.fields[name].flags) {
            addRow('Properties', data.fields[name].flags);
        }
        if (data.fields[name].schema) {
            addRow('Schema', data.fields[name].schema);
        }
        if (data.fields[name].index) {
            addRow('Index', data.fields[name].index);
        }
        display.docs = data.fields[name].docs;
        display.docsUrl = "#/" + core + "/query?q=" + name + ":[* TO *]";
        display.distinct = data.fields[name].distinct;
        display.positionIncrementGap = data.fields[name].positionIncrementGap;
        if (data.types[data.fields[name].type]) {
          display.similarity = data.types[data.fields[name].type].similarity;
        } else {
          display.similarity = null;
        }
    } else if (is.dynamicField && data.dynamic_fields[name] && data.dynamic_fields[name].flags) {
        addRow('Properties', data.dynamic_fields[name].flags);
        display.similarity = data.types[data.dynamic_fields[name].type].similarity;
    } else if (is.type && data.types[name]) {
        display.similarity = data.types[name].similarity;
    }
    if (display.similarity && display.similarity.className) {
        display.similarity.className = shortenPackages(display.similarity.className);
    }

    // identify columns in field property table:
    for (var key in data.key) {
        if (allFlags.indexOf(key)>=0) {
            display.columns.push({key: key, name: data.key[key]});
        }
    }

    // identify rows and cell values in field property table:
    for (var i in display.rows) {
        var row = display.rows[i];
        row.cells = [];

        if (!row.flags) {
            continue; // Match the special case in the LukeRequestHandler
        }

        for (var j in display.columns) {
            var flag = display.columns[j].key;
            row.cells.push({key: flag, value: row.flags.indexOf(flag)>=0});
        }
    }

    return display;
};

var getAnalysisInfo = function(data, is, name) {

    var analysis = {};

    if (is.field) {
        var type = data.relations.f_t[name];
        analysis.query = "analysis.fieldname=" + name;
    }
    else if (is.dynamicField) {
        var type = data.relations.df_t[name];
        analysis.query = "analysis.dynamicfield=" + name;
    }
    else if (is.type) {
        var type = name;
        analysis.query = "analysis.fieldtype=" + name;
    }

    var processComponentType = function (label, key, componentTypeData) {
        if (componentTypeData) {
            var components = [];
            for (var componentName in componentTypeData) {
                var componentData = componentTypeData[componentName];
                var component = {className: componentData.className, args:[]};
                if (componentData.args) {
                    for (var argName in componentData.args) {
                        var argValue = componentData.args[argName];
                        if (argValue == "1" || argValue == "true") {
                            component.args.push({name: argName, booleanValue:true});
                        } else if (argValue == "0" || argValue == "false") {
                            component.args.push({name: argName, booleanValue:false});
                        } else {
                            component.args.push({name: argName, value:argValue});
                        }
                    }
                }
                components.push(component);
            }
            return {label: label, key: key, components: components};
        } else {
            return {label: label, key: key};
        }
    }

    var buildAnalyzer = function (analyzerData) {
        var analyzer = {};
        analyzer.className = analyzerData.className;
        analyzer.componentTypes = [];
        if (analyzerData.tokenizer) {
            analyzer.componentTypes.push(processComponentType("Char Filters", "charFilters", analyzerData.charFilters));
            analyzer.componentTypes.push(processComponentType("Tokenizer", "tokenizer", {tokenizer: analyzerData.tokenizer}));
            analyzer.componentTypes.push(processComponentType("Token Filters", "tokenFilters", analyzerData.filters));
        }
        return analyzer;
    }

    analysis.data = data.types[type];
    if (analysis.data) {
        analysis.analyzers = [
            {key: "index", name: "Index", detail: buildAnalyzer(analysis.data.indexAnalyzer)},
            {key: "query", name: "Query", detail: buildAnalyzer(analysis.data.queryAnalyzer)}
        ];
    }
    return analysis;
}

var getTermInfo = function(data) {

    var termInfo = {};
    if (data && data.topTerms) {
        termInfo.topTerms = [];

        var currentGroup = {count: 0};
        var topTerms = namedListEntries(data.topTerms)
            .map(function(entry, index) { return {key: entry.key, value: entry.value, index: index}; })
            .sort(function(a, b) { return b.value - a.value || a.index - b.index; });
        for (var i = 0; i < topTerms.length; i++) {
            var count = topTerms[i].value;
            if (currentGroup.count != count) {
                currentGroup = {count: count, terms: []};
                termInfo.topTerms.push(currentGroup);
            }
            currentGroup.terms.push(topTerms[i].key);
        }
        termInfo.termCount = topTerms.length;
        termInfo.maxTerms = data.distinct;
    }

    if (data && data.histogram) {
        termInfo.histogram = namedListEntries(data.histogram);
        termInfo.histogramMax = 0;
        for (var j = 0; j < termInfo.histogram.length; j++) {
            termInfo.histogramMax = Math.max(termInfo.histogramMax, termInfo.histogram[j].value);
        }
    }
    return termInfo;
};

/**
  * Luke renders topTerms and histogram as JSON objects since Solr 11; older servers rendered them
  * as a flat [name, value, name, value, ...] array under the default json.nl. Accept both.
  */
var namedListEntries = function(namedList) {
    var entries = [];
    if (Array.isArray(namedList)) {
        for (var i = 0; i < namedList.length; i += 2) {
            entries.push({key: namedList[i], value: namedList[i + 1]});
        }
    } else if (namedList) {
        for (var key in namedList) {
            if (Object.prototype.hasOwnProperty.call(namedList, key)) {
                entries.push({key: key, value: namedList[key]});
            }
        }
    }
    return entries;
};

var getFieldTypeManipulationOptions = function() {
    return [
        {
            value: "Add FieldType Template",
            label: "Add FieldType",
            template: "{\n" +
                "  \"add-field-type\": {\n" +
                "    \"name\": \"myNewTxtField\",\n" +
                "    \"class\": \"solr.TextField\",\n" +
                "    \"positionIncrementGap\": \"100\",\n" +
                "    \"meta\": {\n" +
                "      \"dc:description\": \"Text split on whitespace\"\n" +
                "    },\n" +
                "    \"analyzer\": {\n" +
                "      \"charFilters\": [\n" +
                "        {\n" +
                "          \"class\": \"solr.PatternReplaceCharFilterFactory\",\n" +
                "          \"replacement\": \"$1$1\",\n" +
                "          \"pattern\": \"([a-zA-Z])\\\\\\\\1+\"\n" +
                "        }\n" +
                "      ],\n" +
                "      \"tokenizer\": {\n" +
                "        \"class\": \"solr.WhitespaceTokenizerFactory\"\n" +
                "      }\n" +
                "    }\n" +
                "  }\n" +
                "}"
        },
        {
            value: "Delete FieldType Template",
            label: "Delete FieldType",
            template: "{\n" +
                "  \"delete-field-type\": {\n" +
                "    \"name\": \"myNewTxtField\"\n" +
                "  }\n" +
                "}"
        },
        {
            value: "Replace FieldType Template",
            label: "Replace FieldType",
            template: "{\n" +
                "  \"replace-field-type\": {\n" +
                "    \"name\": \"myNewTxtField\",\n" +
                "    \"class\": \"solr.TextField\",\n" +
                "    \"positionIncrementGap\": \"100\",\n" +
                "    \"meta\": {\n" +
                "      \"dc:description\": \"Text split with the standard tokenizer\"\n" +
                "    },\n" +
                "    \"analyzer\": {\n" +
                "      \"tokenizer\": {\n" +
                "        \"class\": \"solr.StandardTokenizerFactory\"\n" +
                "      }\n" +
                "    }\n" +
                "  }\n" +
                "}"
        }
    ];
};

var copyFieldReferences = function(list, schemaFields, selectedField, incoming) {
    return list.filter(function(name, index) {
        return list.indexOf(name) === index;
    }).sort().map(function(name) {
        var source = incoming ? name : selectedField;
        var destination = incoming ? selectedField : name;
        var field = schemaFields[destination];
        return {
            name: name,
            deletable: !field || (field.copySources || []).indexOf(source) !== -1
        };
    });
};

var shortenPackages = function(className) {
    return className.replace("org.apache.solr", "o.a.s").replace("org.apache.lucene", "o.a.l");
};
