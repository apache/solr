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

import java.security.MessageDigest
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.artifacts.result.ResolvedArtifactResult
import org.jetbrains.compose.desktop.application.dsl.TargetFormat

plugins {
  alias(libs.plugins.kotlin.jvm)
  alias(libs.plugins.compose.multiplatform)
  alias(libs.plugins.compose.compiler)
}

val desktopRuntimePlatforms =
  listOf("linux-arm64", "linux-x64", "macos-x64", "macos-arm64", "windows-x64")

fun createDesktopRuntimeClasspath(name: String, platform: String) =
  configurations.create("${name}RuntimeClasspath") {
    isCanBeConsumed = false
    isCanBeResolved = true
    extendsFrom(configurations.runtimeClasspath.get())
    for (os in desktopRuntimePlatforms.filter { it != platform }) {
      exclude(group = "org.jetbrains.compose.desktop", module = "desktop-jvm-$os")
      exclude(group = "org.jetbrains.skiko", module = "skiko-awt-runtime-$os")
    }
  }

val desktopRuntimeClasspaths =
  desktopRuntimePlatforms.map { platform ->
    val name = platform.split("-").joinToString("") { it.replaceFirstChar(Char::uppercase) }
      .replaceFirstChar(Char::lowercase)
    createDesktopRuntimeClasspath(name, platform)
  }

dependencies {
  implementation(projects.shared)

  implementation(compose.desktop.currentOs)
  implementation(libs.kotlinx.coroutines.swing)
  implementation(libs.compose.material3)

  implementation(libs.compose.uiToolingPreview)

  val desktopDeps = listOf(
    compose.desktop.linux_arm64, compose.desktop.linux_x64,
    compose.desktop.macos_x64, compose.desktop.macos_arm64,
    compose.desktop.windows_x64)
  desktopRuntimeClasspaths.zip(desktopDeps).forEach { (cfg, dep) -> add(cfg.name, dep) }
}

val licensesDir = rootProject.file("licenses")

fun sha1Hex(file: File): String =
  MessageDigest.getInstance("SHA-1").digest(file.readBytes()).joinToString("") { "%02x".format(it) }

fun extraClasspaths(): List<org.gradle.api.artifacts.Configuration> =
  listOf(":shared" to "wasmJsRuntimeClasspath", ":shared" to "jvmTestRuntimeClasspath",
         ":shared" to "wasmJsTestRuntimeClasspath", ":webApp" to "wasmJsRuntimeClasspath")
    .mapNotNull { (proj, cfg) -> rootProject.project(proj).configurations.findByName(cfg) }

fun externalJars(): List<ResolvedArtifactResult> =
  (desktopRuntimeClasspaths + extraClasspaths())
    .flatMap { it.incoming.artifacts.artifacts }
    .filter { it.id.componentIdentifier is ModuleComponentIdentifier }
    .distinctBy(::checksumFileName)

fun checksumFileName(artifact: ResolvedArtifactResult): String {
  val id = artifact.id.componentIdentifier as ModuleComponentIdentifier
  return "${id.group}-${artifact.file.name}.sha1"
}

val updateJarChecksums by tasks.registering {
  group = "Dependency validation"
  description = "Writes SHA-1 checksum files for UI dependency artifacts across desktop, wasmJs, and test classpaths."
  inputs.files(desktopRuntimeClasspaths + extraClasspaths())
  doLast {
    licensesDir.mkdirs()
    licensesDir.listFiles { f -> f.name.endsWith(".sha1") }?.forEach { it.delete() }
    externalJars().forEach { artifact ->
      licensesDir.resolve(checksumFileName(artifact)).writeText(sha1Hex(artifact.file) + "\n")
    }
  }
}

val validateJarChecksums by tasks.registering {
  group = "Dependency validation"
  description = "Checks UI dependency artifacts across desktop, wasmJs, and test classpaths against their SHA-1 checksum files."
  inputs.files(desktopRuntimeClasspaths + extraClasspaths())
  inputs.files(project.fileTree(licensesDir))
  doLast {
    val errors = mutableListOf<String>()
    externalJars().forEach { artifact ->
      val checksumFile = licensesDir.resolve(checksumFileName(artifact))
      when {
        !checksumFile.exists() -> errors += "missing checksum file ${checksumFile.name}"
        checksumFile.readText().trim() != sha1Hex(artifact.file) -> errors += "checksum mismatch for ${artifact.file.name}"
      }
    }
    val known = externalJars().map { checksumFileName(it) }.toSet()
    licensesDir.listFiles { f -> f.name.endsWith(".sha1") && f.name !in known }?.forEach {
      errors += "stale checksum file ${it.name}"
    }
    if (errors.isNotEmpty()) {
      throw GradleException("Dependency checksum validation failed:\n  - " + errors.joinToString("\n  - ") +
          "\n\nRegenerate with: ./gradlew -p ui :desktopApp:updateJarChecksums")
    }
  }
}

tasks.named("check") {
  dependsOn(validateJarChecksums)
}

compose.desktop {
  application {
    mainClass = "org.apache.solr.ui.MainKt"

    buildTypes.release.proguard {
      version.set("7.6.0")
      configurationFiles.from("proguard.pro")
    }

    nativeDistributions {
      targetFormats(TargetFormat.Dmg, TargetFormat.Msi, TargetFormat.Deb)

      packageVersion = "1.0.0"

      windows {
        packageName = "Apache Solr Desktop"
        // App icon (needs to be .ico)
        iconFile.set(project.file("assets/logo.ico"))
        // Directory name (if not per user "C:\Program Files\[installationPath]")
        installationPath = "Apache Solr Desktop"
        // Create desktop shortcut
        shortcut = true
      }

      linux {
        packageName = "solr-desktop"
        iconFile.set(project.file("assets/logo.png"))
      }

      macOS {
        packageName = "ApacheSolrDesktop"
        iconFile.set(project.file("assets/logo.png"))
      }
    }
  }
}
