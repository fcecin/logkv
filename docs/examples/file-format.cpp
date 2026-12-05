// file-format.cpp: the bytes of an events file and of a snapshot file.
#include <logkv/store.h>

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <string>
#include <vector>

using Store = logkv::Store<std::map, std::string, std::string>;

void dump(const std::string& path) {
  std::ifstream f(path, std::ios::binary);
  std::vector<unsigned char> bytes((std::istreambuf_iterator<char>(f)),
                                   std::istreambuf_iterator<char>());
  std::cout << std::filesystem::path(path).filename().string() << ":";
  for (unsigned char b : bytes) {
    std::printf(" %02x", b);
    std::fflush(stdout);
  }
  std::cout << "\n";
}

int main() {
  Store store("data", logkv::StoreFlags::createDir);
  store.update("k", "v");
  store.flush();  // frame 1, CRC16
  store.setForceCRC32(true);
  store.update("k", "w");
  store.flush();  // frame 2, CRC32C
  dump("data/00000000000000000000.events");
  store.save();
  dump("data/00000000000000000001.snapshot");
}
