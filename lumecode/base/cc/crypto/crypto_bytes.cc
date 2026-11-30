#include "lumecode/base/cc/crypto/crypto_bytes.h"

#include <openssl/crypto.h>

namespace lumesof::crypto {
namespace {
CleansingMemoryResource* _globalCleansingResource() {
  static CleansingMemoryResource resource;
  return &resource;
}
}  // namespace

CryptoBytes::CryptoBytes() : data_(_secureResource()) {}

CryptoBytes::CryptoBytes(size_type size) : data_(_secureResource()) {
  data_.resize(size);
}

CryptoBytes::CryptoBytes(std::initializer_list<value_type> init)
    : data_(init, _secureResource()) {}

CryptoBytes::size_type CryptoBytes::size() const noexcept {
  return data_.size();
}

bool CryptoBytes::empty() const noexcept {
  return data_.empty();
}

CryptoBytes::value_type* CryptoBytes::data() noexcept {
  return data_.data();
}

const CryptoBytes::value_type* CryptoBytes::data() const noexcept {
  return data_.data();
}

std::span<CryptoBytes::value_type> CryptoBytes::span() noexcept {
  return std::span<value_type>(data_.data(), data_.size());
}

std::span<const CryptoBytes::value_type> CryptoBytes::span() const noexcept {
  return std::span<const value_type>(data_.data(), data_.size());
}

MutableByteSpan CryptoBytes::mutableByteSpan() noexcept {
  return MutableByteSpan(data_.data(), data_.size());
}

ByteSpan CryptoBytes::byteSpan() const noexcept {
  return ByteSpan(data_.data(), data_.size());
}

CryptoBytes::operator MutableByteSpan() noexcept {
  return mutableByteSpan();
}

CryptoBytes::operator ByteSpan() const noexcept {
  return byteSpan();
}

void CryptoBytes::resize(size_type size) {
  data_.resize(size);
}

void CryptoBytes::resize(size_type size, value_type fillValue) {
  data_.resize(size, fillValue);
}

void CryptoBytes::reserve(size_type size) {
  data_.reserve(size);
}

void CryptoBytes::clear() noexcept {
  data_.clear();
}

void CryptoBytes::secureClear() noexcept {
  if (!data_.empty()) {
    OPENSSL_cleanse(data_.data(), data_.size());
  }
  data_.clear();
}

void CryptoBytes::push_back(value_type value) {
  data_.push_back(value);
}

std::back_insert_iterator<CryptoBytes> CryptoBytes::backInserter() noexcept {
  return std::back_inserter(*this);
}

std::pmr::memory_resource* CryptoBytes::_secureResource() noexcept {
  return _globalCleansingResource();
}

ByteSpan asByteSpan(const CryptoBytes& bytes) noexcept {
  return bytes.byteSpan();
}

MutableByteSpan asMutableByteSpan(CryptoBytes& bytes) noexcept {
  return bytes.mutableByteSpan();
}

std::back_insert_iterator<CryptoBytes> asBackInserter(
    CryptoBytes& bytes) noexcept {
  return bytes.backInserter();
}

}  // namespace lumesof::crypto
