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
package org.apache.solr.util;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.NoSuchAlgorithmException;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.Signature;
import java.security.SignatureException;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.interfaces.RSAKey;
import java.security.spec.InvalidKeySpecException;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.solr.common.SolrException;
import org.apache.solr.common.util.EnvUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** A utility class with helpers for various signature and certificate tasks */
public final class CryptoKeys {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  /**
   * Deprecated opt-in that also accepts legacy SHA1withRSA signatures and RSA keys shorter than
   * {@value #MIN_KEY_BITS} bits.
   */
  public static final String SHA1_ENABLED_PROP = "solr.packages.sha1.enabled";

  public static final int MIN_KEY_BITS = 2048;

  /** Appended to errors raised when no trusted key verifies a signature. */
  public static final String SIGNATURE_HINT =
      " Signatures must be SHA512withRSA with a key of at least "
          + MIN_KEY_BITS
          + " bits. Legacy SHA1 signatures are only accepted with -D"
          + SHA1_ENABLED_PROP
          + "=true.";

  private static final String SHA512_WITH_RSA = "SHA512withRSA";
  private static final String SHA1_WITH_RSA = "SHA1withRSA";

  private final Map<String, PublicKey> keys;
  private final Set<String> weakKeys = new HashSet<>();
  private final boolean sha1Enabled = EnvUtils.getPropertyAsBool(SHA1_ENABLED_PROP, false);

  public CryptoKeys(Map<String, byte[]> trustedKeys) throws Exception {
    HashMap<String, PublicKey> m = new HashMap<>();
    for (Map.Entry<String, byte[]> e : trustedKeys.entrySet()) {
      PublicKey key = getX509PublicKey(e.getValue());
      int bits = ((RSAKey) key).getModulus().bitLength();
      if (bits < MIN_KEY_BITS && !sha1Enabled) {
        log.warn(
            "Ignoring public key {} of {} bits, minimum is {}. Set {}=true to allow it.",
            e.getKey(),
            bits,
            MIN_KEY_BITS,
            SHA1_ENABLED_PROP);
        continue;
      }
      if (bits < MIN_KEY_BITS) {
        weakKeys.add(e.getKey());
      }
      m.put(e.getKey(), key);
    }
    this.keys = Map.copyOf(m);
  }

  /** Try with all keys and return the name of the key that matched, or null */
  public String verify(String sig, ByteBuffer data) {
    return verify(sig, new ByteArrayInputStream(data.array(), data.arrayOffset(), data.limit()));
  }

  /** Try with all keys and return the name of the key that matched, or null */
  public String verify(String sig, InputStream is) {
    record Candidate(String keyName, String algorithm, Signature signature) {}
    List<Candidate> candidates = new ArrayList<>();
    for (Map.Entry<String, PublicKey> entry : keys.entrySet()) {
      for (String algorithm :
          sha1Enabled ? List.of(SHA512_WITH_RSA, SHA1_WITH_RSA) : List.of(SHA512_WITH_RSA)) {
        try {
          Signature signature = Signature.getInstance(algorithm);
          signature.initVerify(entry.getValue());
          candidates.add(new Candidate(entry.getKey(), algorithm, signature));
        } catch (NoSuchAlgorithmException e) {
          throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, e);
        } catch (InvalidKeyException e) {
          if (log.isDebugEnabled()) {
            log.debug("Cannot use key {}", entry.getKey(), e);
          }
        }
      }
    }
    try {
      byte[] sigBytes = Base64.getDecoder().decode(sig);
      byte[] buf = new byte[8192];
      int sz;
      while ((sz = is.read(buf)) != -1) {
        for (Candidate c : candidates) {
          c.signature.update(buf, 0, sz);
        }
      }
      for (Candidate c : candidates) {
        try {
          if (c.signature.verify(sigBytes)) {
            if (SHA1_WITH_RSA.equals(c.algorithm) || weakKeys.contains(c.keyName)) {
              log.warn(
                  "Accepted deprecated {} signature by key {} (key shorter than {} bits: {}). Re-sign with SHA512 and a key of at least {} bits; {} will be removed.",
                  c.algorithm,
                  c.keyName,
                  MIN_KEY_BITS,
                  weakKeys.contains(c.keyName),
                  MIN_KEY_BITS,
                  SHA1_ENABLED_PROP);
            }
            return c.keyName;
          }
        } catch (SignatureException e) {
          if (log.isDebugEnabled()) {
            log.debug("NOT verified with key {}", c.keyName, e);
          }
        }
      }
    } catch (IOException | SignatureException | IllegalArgumentException e) {
      if (log.isDebugEnabled()) {
        log.debug("NOT verified", e);
      }
    }
    return null;
  }

  /** Create PublicKey from a .DER file */
  public static PublicKey getX509PublicKey(byte[] buf) throws InvalidKeySpecException {
    X509EncodedKeySpec spec = new X509EncodedKeySpec(buf);
    try {
      KeyFactory kf = KeyFactory.getInstance("RSA");
      return kf.generatePublic(spec);
    } catch (NoSuchAlgorithmException e) {
      throw new AssertionError("JVM spec is required to support RSA", e);
    }
  }

  public static PublicKey deserializeX509PublicKey(String pubKey) {
    try {
      KeyFactory keyFactory = KeyFactory.getInstance("RSA");
      X509EncodedKeySpec publicKeySpec = new X509EncodedKeySpec(Base64.getDecoder().decode(pubKey));
      return keyFactory.generatePublic(publicKeySpec);
    } catch (Exception e) {
      throw new SolrException(SolrException.ErrorCode.SERVER_ERROR, e);
    }
  }

  public static boolean verifySha256(byte[] data, byte[] sig, PublicKey key)
      throws SignatureException, InvalidKeyException {
    try {
      Signature signature = Signature.getInstance("SHA256withRSA");
      signature.initVerify(key);
      signature.update(data);
      return signature.verify(sig);
    } catch (NoSuchAlgorithmException e) {
      throw new InternalError("SHA256withRSA must be supported by the JVM.");
    }
  }

  /**
   * Tries for find X509 certificates in the input stream in DER or PEM format. Supports multiple
   * certs in same stream if multiple PEM certs are concatenated.
   *
   * @param certsStream input stream with the contents of either PEM (plaintext) or DER (binary)
   *     certs
   * @return collection of found certificates, else throws exception
   */
  public static Collection<X509Certificate> parseX509Certs(InputStream certsStream) {
    try {
      CertificateFactory cf = CertificateFactory.getInstance("X.509");
      Collection<? extends Certificate> parsedCerts = cf.generateCertificates(certsStream);
      List<X509Certificate> certs =
          parsedCerts.stream()
              .filter(c -> c instanceof X509Certificate)
              .map(c -> (X509Certificate) c)
              .collect(Collectors.toList());
      if (certs.size() > 0) {
        return certs;
      } else {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR,
            "Wrong type of certificates. Must be DER or PEM format");
      }
    } catch (CertificateException e) {
      throw new SolrException(
          SolrException.ErrorCode.SERVER_ERROR,
          "Failed loading certificate(s) from input stream",
          e);
    }
  }

  /**
   * Given a file, will try to
   *
   * @param pemContents the raw string content of the PEM file
   * @return the certificate content between BEGIN and END markers
   */
  public static String extractCertificateFromPem(String pemContents) {
    int from = pemContents.indexOf("-----BEGIN CERTIFICATE-----");
    int end = pemContents.lastIndexOf("-----END CERTIFICATE-----") + 25;
    return pemContents.substring(from, end);
  }

  public static class RSAKeyPair {
    private final String pubKeyStr;
    private final PublicKey publicKey;
    private final PrivateKey privateKey;

    // If this ever comes back to haunt us see the discussion at
    // SOLR-9609 for background and code allowing this to go
    // into security.json. Also see SOLR-12103.
    private static final int DEFAULT_KEYPAIR_LENGTH = 2048;

    /** Create an RSA key pair with newly generated keys. */
    public RSAKeyPair() {
      KeyPairGenerator keyGen;
      try {
        keyGen = KeyPairGenerator.getInstance("RSA");
      } catch (NoSuchAlgorithmException e) {
        throw new AssertionError("JVM spec is required to support RSA", e);
      }
      keyGen.initialize(DEFAULT_KEYPAIR_LENGTH);
      KeyPair keyPair = keyGen.genKeyPair();
      privateKey = keyPair.getPrivate();
      publicKey = keyPair.getPublic();
      pubKeyStr = Base64.getEncoder().encodeToString(publicKey.getEncoded());
    }

    /**
     * Initialize an RSA key pair from previously saved keys. The formats listed below have been
     * tested, other formats may also be acceptable but are not guaranteed to work.
     *
     * @param privateKeyResourceName path to private key file, encoded as a PKCS#8 in a PEM file
     * @param publicKeyResourceName path to public key file, encoded as X509 in a DER file
     * @throws IOException if an I/O error occurs reading either key file
     * @throws InvalidKeySpecException if either key file is inappropriate for an RSA key
     */
    public RSAKeyPair(URL privateKeyResourceName, URL publicKeyResourceName)
        throws IOException, InvalidKeySpecException {
      try (InputStream inPrivate = privateKeyResourceName.openStream()) {
        String privateString =
            new String(inPrivate.readAllBytes(), StandardCharsets.UTF_8)
                .replaceAll("-----(BEGIN|END) PRIVATE KEY-----", "");

        PKCS8EncodedKeySpec privateSpec =
            new PKCS8EncodedKeySpec(Base64.getMimeDecoder().decode(privateString));
        KeyFactory rsaFactory = KeyFactory.getInstance("RSA");
        privateKey = rsaFactory.generatePrivate(privateSpec);
      } catch (NoSuchAlgorithmException e) {
        throw new AssertionError("JVM spec is required to support RSA", e);
      }

      try (InputStream inPublic = publicKeyResourceName.openStream()) {
        publicKey = getX509PublicKey(inPublic.readAllBytes());
        pubKeyStr = Base64.getEncoder().encodeToString(publicKey.getEncoded());
      }
    }

    public String getPublicKeyStr() {
      return pubKeyStr;
    }

    public PublicKey getPublicKey() {
      return publicKey;
    }

    public byte[] signSha256(byte[] bytes) {
      Signature dsa = null;
      try {
        dsa = Signature.getInstance("SHA256withRSA");
      } catch (NoSuchAlgorithmException e) {
        throw new InternalError("SHA256withRSA is required to be supported by the JVM.", e);
      }
      try {
        dsa.initSign(privateKey);
        dsa.update(bytes, 0, bytes.length);
        return dsa.sign();
      } catch (InvalidKeyException | SignatureException e) {
        throw new SolrException(
            SolrException.ErrorCode.SERVER_ERROR, "Error generating PKI Signature", e);
      }
    }
  }
}
