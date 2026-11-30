#pragma once

#include <memory>

namespace lumesof::crypto {
class ICryptoProvider;
}  // namespace lumesof::crypto

namespace lumesof {

void initLumesof(int& argc, char**& argv);

void initLumesof(
    int& argc,
    char**& argv,
    std::unique_ptr<crypto::ICryptoProvider>&& cryptoProvider);

}  // namespace lumesof
