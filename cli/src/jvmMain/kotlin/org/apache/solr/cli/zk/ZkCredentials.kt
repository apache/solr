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

package org.apache.solr.cli.zk

import org.apache.curator.framework.api.ACLProvider
import org.apache.solr.common.cloud.SolrZkClient
import org.apache.solr.common.cloud.VMParamsZkCredentialsInjector
import org.apache.solr.common.cloud.ZkCredentialsInjector
import org.apache.solr.common.cloud.ZkCredentialsInjector.ZkCredential
import org.apache.solr.common.cloud.ZkCredentialsProvider

/**
 * The ZooKeeper credentials and ACL providers that the `-D` options of `solr.zk.creds-and-acls`
 * name, as Solr builds them from system properties, but from the options themselves: the CLI's JVM
 * keeps its system properties, so commands run in one JVM do not share credentials.
 */
internal class ZkCredentials(credsAndAcls: List<String>) {

    private val properties: Map<String, String> = credsAndAcls
        .filter { it.startsWith("-D") && '=' in it }
        .associate { it.removePrefix("-D").substringBefore('=') to it.substringAfter('=') }

    private val injector: ZkCredentialsInjector by lazy {
        val name = properties[INJECTOR]
        if (name == null || name == VMParamsZkCredentialsInjector::class.java.name) {
            OptionsCredentialsInjector(properties)
        } else {
            instantiate(name, ZkCredentialsInjector::class.java)
        }
    }

    /** Applies the providers the options name; without options, the client keeps Solr's defaults. */
    fun applyTo(builder: SolrZkClient.Builder): SolrZkClient.Builder {
        properties[CREDENTIALS_PROVIDER]?.let { builder.withZkCredentialsProvider(instantiate(it, ZkCredentialsProvider::class.java)) }
        properties[ACL_PROVIDER]?.let { builder.withAclProvider(instantiate(it, ACLProvider::class.java)) }
        return builder
    }

    /** An instance of [className], built with the [injector] if it takes one, as Solr does. */
    private fun <T> instantiate(className: String, type: Class<T>): T {
        val cls = try {
            Class.forName(className).asSubclass(type)
        } catch (e: ReflectiveOperationException) {
            throw ZkException("Cannot load $className of solr.zk.creds-and-acls: ${e.message}", e)
        } catch (e: ClassCastException) {
            throw ZkException("$className of solr.zk.creds-and-acls is not a ${type.simpleName}", e)
        }
        return try {
            if (type != ZkCredentialsInjector::class.java) {
                cls.constructors.firstOrNull { it.parameterTypes.contentEquals(arrayOf(ZkCredentialsInjector::class.java)) }
                    ?.let { return type.cast(it.newInstance(injector)) }
            }
            cls.getConstructor().newInstance()
        } catch (e: ReflectiveOperationException) {
            throw ZkException("Cannot create $className of solr.zk.creds-and-acls: ${e.message}", e)
        }
    }

    private companion object {
        const val INJECTOR = "zkCredentialsInjector"
        const val CREDENTIALS_PROVIDER = "zkCredentialsProvider"
        const val ACL_PROVIDER = "zkACLProvider"
    }
}

/** [VMParamsZkCredentialsInjector] reading the options instead of system properties, with the same names. */
private class OptionsCredentialsInjector(private val properties: Map<String, String>) : ZkCredentialsInjector {

    override fun getZkCredentials(): List<ZkCredential> {
        val file = properties[VMParamsZkCredentialsInjector.DEFAULT_DIGEST_FILE_VM_PARAM_NAME]
            ?.let(VMParamsZkCredentialsInjector::readCredentialsFile)
        fun value(name: String): String? = properties[name] ?: file?.getProperty(name)
        return listOfNotNull(
            credential(
                value(VMParamsZkCredentialsInjector.DEFAULT_DIGEST_USERNAME_VM_PARAM_NAME),
                value(VMParamsZkCredentialsInjector.DEFAULT_DIGEST_PASSWORD_VM_PARAM_NAME),
                ZkCredential.Perms.ALL,
            ),
            credential(
                value(VMParamsZkCredentialsInjector.DEFAULT_DIGEST_READONLY_USERNAME_VM_PARAM_NAME),
                value(VMParamsZkCredentialsInjector.DEFAULT_DIGEST_READONLY_PASSWORD_VM_PARAM_NAME),
                ZkCredential.Perms.READ,
            ),
        )
    }

    private fun credential(user: String?, password: String?, perms: ZkCredential.Perms): ZkCredential? =
        if (user != null && password != null) ZkCredential(user, password, perms) else null
}
