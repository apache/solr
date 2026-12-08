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
package org.apache.solr.security;

import java.security.PublicKey;
import java.security.interfaces.RSAKey;
import java.util.EnumSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.EnvUtils;

/** Signature profiles for PKI inter-node authentication, see {@link PKIAuthenticationPlugin}. */
public enum PKISignatureProfile {
  /** Legacy profile, sent in the {@code SolrAuthV2} header. */
  V2("v2", "SHA256withRSA", 0),
  /** RSA with SHA-384, requires a key of at least 2048 bits. */
  RSA_SHA384("rsa-sha384", "SHA384withRSA", 2048);

  public static final String SEND_PROFILES_PROP = "solr.security.pki.profiles.send";
  public static final String ACCEPT_PROFILES_PROP = "solr.security.pki.profiles.accept";
  private static final List<String> DEFAULT_SEND_PROFILES = List.of(V2.name);
  private static final List<String> DEFAULT_ACCEPT_PROFILES = List.of(V2.name, RSA_SHA384.name);

  private final String name;
  private final String algorithm;
  private final int minKeyBits;

  PKISignatureProfile(String name, String algorithm, int minKeyBits) {
    this.name = name;
    this.algorithm = algorithm;
    this.minKeyBits = minKeyBits;
  }

  /** The name used in configuration and in the {@code SolrAuthV3} header. */
  public String getName() {
    return name;
  }

  /** The JCA signature algorithm. */
  public String getAlgorithm() {
    return algorithm;
  }

  /** Whether the key is large enough for this profile. */
  public boolean supportsKey(PublicKey key) {
    return !(key instanceof RSAKey rsaKey) || rsaKey.getModulus().bitLength() >= minKeyBits;
  }

  /** Returns the profile with the given name, or null if there is none. */
  public static PKISignatureProfile fromName(String name) {
    for (PKISignatureProfile profile : values()) {
      if (profile.name.equals(name)) {
        return profile;
      }
    }
    return null;
  }

  /** Profiles to sign outgoing requests with. */
  public static Set<PKISignatureProfile> sendProfiles() {
    return fromProperty(SEND_PROFILES_PROP, DEFAULT_SEND_PROFILES);
  }

  /** Profiles accepted on incoming requests. */
  public static Set<PKISignatureProfile> acceptProfiles() {
    return fromProperty(ACCEPT_PROFILES_PROP, DEFAULT_ACCEPT_PROFILES);
  }

  private static Set<PKISignatureProfile> fromProperty(
      String property, List<String> defaultProfiles) {
    Set<PKISignatureProfile> profiles = EnumSet.noneOf(PKISignatureProfile.class);
    for (String name : EnvUtils.getPropertyAsList(property, defaultProfiles)) {
      PKISignatureProfile profile = fromName(name.trim().toLowerCase(Locale.ROOT));
      if (profile == null) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Unknown PKI signature profile '" + name + "' in " + property);
      }
      profiles.add(profile);
    }
    if (profiles.isEmpty()) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR, property + " must name at least one profile");
    }
    return profiles;
  }
}
