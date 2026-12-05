// bytes-hex.cpp: byte arrays, hex text and checksums.
#include <logkv/bytes.h>
#include <logkv/crc.h>

#include <cstdio>
#include <iostream>
#include <stdexcept>

// logkv::Bytes is std::vector<char>, so argument-dependent lookup does not
// find the operator<< of namespace logkv. Bring it in.
using logkv::operator<<;

int main() {
  logkv::Bytes b = logkv::makeBytes("hi?");
  std::cout << "size: " << b.size() << "\n";
  std::cout << "hex: " << logkv::bytesEncodeHex(b) << "\n";
  std::cout << "HEX: " << logkv::bytesEncodeHex(b, true) << "\n";
  std::cout << "decoded: " << logkv::bytesDecodeHex("68693F") << "\n";
  try {
    logkv::bytesDecodeHex("6g");
  } catch (const std::invalid_argument& e) {
    std::cout << "bad hex: " << e.what() << "\n";
  }

  // The standard check input of CRC algorithms.
  const char check[] = "123456789";
  std::printf("CRC16 (XMODEM): %04x\n", logkv::computeCRC16(check, 9));
  std::printf("CRC32C: %08x\n", logkv::computeCRC32(check, 9));
}
