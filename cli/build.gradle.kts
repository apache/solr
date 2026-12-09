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
import org.gradle.api.artifacts.component.ModuleComponentIdentifier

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
            implementation(rootLibs.j256.simplemagic)
            runtimeOnly(rootLibs.apache.log4j.slf4j2impl)
        }

        jvmTest.dependencies {
            implementation(project.dependencies.platform(libs.junit.bom))
            implementation(libs.junit.jupiter)
            runtimeOnly(libs.junit.platform.launcher)
            // ZooKeeper's server, used by the ZooKeeper client tests, needs these at runtime
            runtimeOnly(libs.dropwizard.metrics.core)
            runtimeOnly(libs.xerial.snappy.java)
        }
    }
}

tasks.withType<Test>().configureEach {
    useJUnitPlatform()
}

// The main class of the launcher is compiled for Java 8, so that an older Java gets a message
// instead of a class version error.
val compileLauncher = tasks.register<JavaCompile>("compileLauncher") {
    source = fileTree("src/launcher/java")
    classpath = files()
    destinationDirectory = layout.buildDirectory.dir("classes/java/launcher")
    options.release = 8
    // javac warns that release 8 is obsolete
    options.compilerArgs.add("-Xlint:-options")
}

tasks.named<Jar>("jvmJar") { from(compileLauncher) }

tasks.named<Test>("jvmTest") { classpath += files(compileLauncher) }

// The Gradle `application` plugin does not combine with Kotlin Multiplatform, so the launcher
// scripts (the only scripts left in the distribution) are generated here.
val jvmMainCompilation = kotlin.jvm().compilations.getByName("main")
val runtimeFiles = files(tasks.named("jvmJar"), jvmMainCompilation.runtimeDependencyFiles)

// Gradle offers no way to refer to the application home in default JVM options; the generated
// scripts are patched instead.
val APP_HOME_PLACEHOLDER = "__APP_HOME__"

val startScripts = tasks.register<CreateStartScripts>("startScripts") {
    applicationName = "solr"
    // SOLR_OPTS, which the name would pick, is for the nodes; the CLI's own JVM takes SOLR_TOOL_OPTS, as with bin/solr
    optsEnvironmentVar = "SOLR_TOOL_OPTS"
    mainClass.set("org.apache.solr.cli.Launcher")
    outputDir = layout.buildDirectory.dir("scripts").get().asFile
    classpath = runtimeFiles
    // The launcher is the distribution's bin/solr, so the Solr installation is the application home.
    defaultJvmOpts = listOf("-Dsolr.cli.install-dir=$APP_HOME_PLACEHOLDER")
    doLast {
        // The class path is the lib directory: listing every jar overruns the 8191 characters of a
        // Windows command line in deeply nested installation directories.
        unixScript.writeText(
            unixScript.readText()
                .replace(APP_HOME_PLACEHOLDER, "'\"\$APP_HOME\"'")
                .replace(Regex("(?m)^CLASSPATH=[^\r\n]*"), Regex.escapeReplacement("CLASSPATH=\$APP_HOME/lib/cli/*")),
        )
        windowsScript.writeText(
            windowsScript.readText()
                .replace(APP_HOME_PLACEHOLDER, "%APP_HOME%")
                .replace(Regex("(?m)^set CLASSPATH=[^\r\n]*"), Regex.escapeReplacement("set CLASSPATH=%APP_HOME%\\lib\\cli\\*")),
        )
    }
}

tasks.register<Sync>("installDist") {
    destinationDir = layout.buildDirectory.dir("install/solr").get().asFile
    into("bin") {
        from(startScripts)
        filePermissions { unix("0755") }
    }
    // lib/ of a distribution is Solr's shared library directory: the CLI's jars stay apart from it
    into("lib/cli") { from(runtimeFiles) }
}

// The external jars of lib/cli, one `group:name:version file` line each, for the license and
// checksum checks of the Solr build (gradle/validation/jar-checks.gradle).
tasks.register("runtimeArtifacts") {
    val artifacts = configurations.named(requireNotNull(jvmMainCompilation.runtimeDependencyConfigurationName))
        .flatMap { it.incoming.artifacts.resolvedArtifacts }
    val output = layout.buildDirectory.file("runtime-artifacts.txt")
    inputs.files(runtimeFiles)
    outputs.file(output)
    doLast {
        val lines = artifacts.get().mapNotNull { artifact ->
            val id = artifact.id.componentIdentifier as? ModuleComponentIdentifier ?: return@mapNotNull null
            "${id.group}:${id.module}:${id.version} ${artifact.file.name}"
        }
        output.get().asFile.writeText(lines.sorted().joinToString("\n", postfix = "\n"))
    }
}

// Needs a Solr distribution: `./gradlew -p solr/packaging dev`, or pass -Psolr.dist=<directory>.
tasks.register<Test>("e2eTest") {
    group = "verification"
    description = "Runs the end-to-end tests against a Solr distribution."
    val e2e = kotlin.jvm().compilations.getByName("e2eTest")
    classpath = files(e2e.output.allOutputs, e2e.runtimeDependencyFiles)
    testClassesDirs = e2e.output.classesDirs
    dependsOn("installDist")
    systemProperty("solr.cli.launcher", layout.buildDirectory.dir("install/solr").get().asFile.path)
    (findProperty("solr.dist") as String?)?.let { systemProperty("solr.cli.dist", it) }
    systemProperty("solr.cli.e2e.ports", layout.buildDirectory.dir("e2e-ports").get().asFile.path)
    testLogging { events("failed", "skipped") }
    outputs.upToDateWhen { false }
}

// The command reference pages of the ref guide are generated from the CLI's help.
val deploymentGuide = layout.projectDirectory.dir("../solr/solr-ref-guide/modules/deployment-guide")

tasks.register<JavaExec>("generateRefGuidePages") {
    group = "documentation"
    description = "Writes the ref guide's command reference pages from the CLI's help."
    classpath = runtimeFiles
    mainClass.set("org.apache.solr.cli.refguide.RefGuidePagesKt")
    args("generate", deploymentGuide.asFile.path)
}

val checkRefGuidePages = tasks.register<JavaExec>("checkRefGuidePages") {
    group = "verification"
    description = "Fails when the ref guide's command reference pages differ from the CLI's help."
    classpath = runtimeFiles
    mainClass.set("org.apache.solr.cli.refguide.RefGuidePagesKt")
    args("check", deploymentGuide.asFile.path)
    inputs.files(runtimeFiles)
    inputs.dir(deploymentGuide.dir("pages/cli"))
    inputs.file(deploymentGuide.file("deployment-nav.adoc"))
    val stamp = layout.buildDirectory.file("ref-guide-pages.checked")
    outputs.file(stamp)
    doLast { stamp.get().asFile.writeText("") }
}

tasks.named("check") { dependsOn(checkRefGuidePages) }
