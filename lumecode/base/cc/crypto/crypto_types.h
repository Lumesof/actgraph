#pragma once

#include <cstddef>
#include <cstdint>
#include <span>

namespace lumesof::crypto {

using Byte = std::uint8_t;
using ByteSpan = std::span<const Byte>;
using MutableByteSpan = std::span<Byte>;

/**
 * Canonical encoding formats for key material.
 */
enum class KeyFormat {
  /** PEM-encoded key data. */
  kPem,
  /** DER-encoded key data. */
  kDer,
  /** PKCS#8 PEM-encoded private key. */
  kPkcs8Pem,
  /** PKCS#8 DER-encoded private key. */
  kPkcs8Der,
  /** SubjectPublicKeyInfo PEM-encoded public key. */
  kSubjectPublicKeyInfoPem,
  /** SubjectPublicKeyInfo DER-encoded public key. */
  kSubjectPublicKeyInfoDer,
  /** Legacy/traditional PEM private key encoding. */
  kTraditionalPem,
  /** Legacy/traditional DER private key encoding. */
  kTraditionalDer,
};

/**
 * Canonical encoding formats for X.509 certificates.
 */
enum class CertificateFormat {
  /** PEM-encoded certificate. */
  kPem,
  /** DER-encoded certificate. */
  kDer,
};

/**
 * Canonical encoding formats for PKCS#10 certificate requests.
 */
enum class CertificateRequestFormat {
  /** PEM-encoded certificate request. */
  kPem,
  /** DER-encoded certificate request. */
  kDer,
};

}  // namespace lumesof::crypto
