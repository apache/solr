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

import org.jetbrains.kotlin.gradle.ExperimentalWasmDsl
import org.jetbrains.kotlin.gradle.tasks.KotlinCompilationTask

plugins {
    alias(libs.plugins.kotlin.multiplatform)
    alias(libs.plugins.kotlin.serialization)
}

val generatedSources = rootProject.layout.projectDirectory.dir("../solr/api/build/generated/kotlin/src/commonMain/kotlin")
val verifyGeneratedClient = tasks.register("verifyGeneratedClient") {
    doLast {
        check(generatedSources.asFile.resolve("org/apache/solr/client/apis/SystemApi.kt").isFile) {
            "Generated Solr Kotlin client is missing. Run ./gradlew :solr:api:buildKotlinClient from the Solr root first."
        }
    }
}

tasks.withType<KotlinCompilationTask<*>>().configureEach {
    dependsOn(verifyGeneratedClient)
}

kotlin {
    jvm()
    @OptIn(ExperimentalWasmDsl::class)
    wasmJs { browser() }
    sourceSets {
        commonMain {
            kotlin.srcDir(generatedSources)
            dependencies {
                api(project.dependencies.platform(libs.ktor.bom))
                api(libs.ktor.client.core)
                implementation(libs.ktor.client.contentNegotiation)
                implementation(libs.ktor.client.serialization.json)
                api(libs.kotlinx.serialization.json)
            }
        }
        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.kotlinx.coroutines.test)
            implementation(libs.ktor.client.mock)
        }
    }
}
