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

import com.diffplug.gradle.spotless.SpotlessExtension

plugins {
    alias(libs.plugins.kotlin.multiplatform)
    alias(libs.plugins.kotlin.serialization)
    alias(rootLibs.plugins.diffplug.spotless)
}

group = "org.apache.solr.cli"
version = "0.1.0"

apply(from = rootProject.file("../build-tools/build-infra/declare-repositories.gradle"))

spotless {
    kotlin {
        target("src/**/*.kt", "*.kts")
    }
}

kotlin {
    jvmToolchain(21)

    jvm {
        // End-to-end tests run the CLI in-process against an unpacked Solr distribution.
        val main = compilations.getByName("main")
        compilations.create("e2eTest") {
            associateWith(main)
            defaultSourceSet {
                kotlin.srcDir("src/e2eTest/kotlin")
                dependencies {
                    implementation(kotlin("test-junit5"))
                    implementation(libs.kotlinx.coroutines.core)
                    implementation(project.dependencies.platform(libs.junit.bom))
                    implementation(libs.junit.jupiter)
                    runtimeOnly(libs.junit.platform.launcher)
                }
            }
        }
    }

    sourceSets {
        commonMain.dependencies {
            implementation(libs.ajalt.clikt)
            implementation(libs.kaml)
            implementation(libs.kotlinx.io.core)
            implementation(libs.kotlinx.coroutines.core)
            implementation(libs.kotlinx.datetime)
            implementation(libs.kotlinx.serialization.json)
            implementation(project.dependencies.platform(libs.ktor.bom))
            implementation(libs.ktor.client.core)
            implementation(libs.ktor.network)
            implementation(libs.ktor.client.contentNegotiation)
            implementation(libs.ktor.serialization.json)
            implementation(libs.oshai.logging)
        }

        commonTest.dependencies {
            implementation(kotlin("test"))
            implementation(libs.kotlinx.coroutines.test)
            implementation(libs.ktor.client.mock)
        }

        jvmMain.dependencies {
            implementation(libs.ktor.client.cio)
            implementation(libs.solr.solrj)
            implementation(libs.solr.solrj.zookeeper)
            implementation(libs.solr.solrj.streaming)
            runtimeOnly(rootLibs.apache.log4j.slf4j2impl)
        }

        jvmTest.dependencies {
            implementation(project.dependencies.platform(libs.junit.bom))
            implementation(libs.junit.jupiter)
            runtimeOnly(libs.junit.platform.launcher)
        }
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}

// The Gradle `application` plugin does not combine with Kotlin Multiplatform, so the launcher
// scripts (the only scripts left in the distribution) are generated here.
val jvmMainCompilation = kotlin.jvm().compilations.getByName("main")
val runtimeFiles = files(tasks.named("jvmJar"), jvmMainCompilation.runtimeDependencyFiles)

val startScripts = tasks.register<CreateStartScripts>("startScripts") {
    applicationName = "solr"
    mainClass.set("org.apache.solr.cli.MainKt")
    outputDir = layout.buildDirectory.dir("scripts").get().asFile
    classpath = runtimeFiles
}

tasks.register<Sync>("installDist") {
    destinationDir = layout.buildDirectory.dir("install/solr").get().asFile
    into("bin") {
        from(startScripts)
        filePermissions { unix("0755") }
    }
    into("lib") { from(runtimeFiles) }
}

// Needs a Solr distribution: `./gradlew -p solr/packaging dev`, or pass -Psolr.dist=<directory>.
tasks.register<Test>("e2eTest") {
    group = "verification"
    description = "Runs the end-to-end tests against a Solr distribution."
    val e2e = kotlin.jvm().compilations.getByName("e2eTest")
    classpath = files(e2e.output.allOutputs, e2e.runtimeDependencyFiles)
    testClassesDirs = e2e.output.classesDirs
    (findProperty("solr.dist") as String?)?.let { systemProperty("solr.cli.dist", it) }
    systemProperty("solr.cli.e2e.ports", layout.buildDirectory.dir("e2e-ports").get().asFile.path)
    testLogging { events("failed", "skipped") }
    outputs.upToDateWhen { false }
}
