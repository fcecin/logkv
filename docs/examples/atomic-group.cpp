// atomic-group.cpp: put the two updates of a transfer in the same frame,
// then cut the end of the frame to show that a reload applies neither update.
#include <logkv/store.h>

#include <cstdint>
#include <filesystem>
#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, uint64_t>;

// The number of bytes that one update of `key` to `value` adds to the buffer.
size_t updateSize(const std::string& key, uint64_t value) {
  return logkv::serializer<std::string>::get_size(key) +
         logkv::serializer<uint64_t>::get_size(value);
}

void transfer(Store& store, const std::string& from, const std::string& to,
              uint64_t amount) {
  const uint64_t newFrom = store[from] - amount;
  const uint64_t newTo = store[to] + amount;
  // If the two updates do not fit in the buffer, start a new frame now.
  // Then the two updates go into the same frame.
  if (store.getBufferWriteRemaining() <
      updateSize(from, newFrom) + updateSize(to, newTo)) {
    store.flush();
  }
  store.update(from, newFrom);
  store.update(to, newTo);
  store.flush();
}

void print(const char* title, Store& store) {
  std::cout << title << ": alice=" << store["alice"]
            << " bob=" << store["bob"] << "\n";
}

int main() {
  {
    Store store("data", logkv::StoreFlags::createDir);
    store.update("alice", 100);
    store.update("bob", 0);
    store.flush();
    transfer(store, "alice", "bob", 30);
    print("before the crash", store);
  }
  // Simulate a crash during the write of the last frame:
  // remove the last byte of the events file.
  const auto events = std::filesystem::path("data") / "00000000000000000000.events";
  std::filesystem::resize_file(events, std::filesystem::file_size(events) - 1);
  {
    Store store("data", logkv::StoreFlags::deferLoad);
    const bool clean = store.load();
    std::cout << "load() returned " << (clean ? "true" : "false") << "\n";
    print("after the reload", store);
  }
}
