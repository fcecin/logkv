#include <filesystem>
#include <iostream>
#include <logkv/store.h>
#include <string>
#include <unordered_map>

#if !LOGKV_WINDOWS
#include <csignal>
#include <sys/wait.h>
#include <unistd.h>
#endif

template <typename K, typename V> using StdMap = std::unordered_map<K, V>;

using namespace logkv;
using TestStore = Store<StdMap, std::string, std::string>;

// A value that the serializer says is larger than `MaxBufferSize`. It has no
// data, so the test needs no large allocation.
struct Huge {
  size_t size = 0;
  bool operator==(const Huge&) const = default;
};

namespace logkv {
template <> struct serializer<Huge> {
  static size_t get_size(const Huge& h) { return h.size; }
  static bool is_empty(const Huge& h) { return h.size == 0; }
  static size_t write(char*, size_t, const Huge& h) { return h.size; }
  static size_t read(const char*, size_t, Huge&) { return 0; }
};
} // namespace logkv

// The frame header holds a payload size of at most 29 bits. A buffer of 2^29
// bytes can make a frame whose size the header cannot hold, so the store must
// refuse that buffer size in the constructor and in `setBufferSize()`.
static bool throws(auto&& fn) {
  try {
    fn();
  } catch (const std::runtime_error&) {
    return true;
  }
  return false;
}

int main() {
  const std::string dir = "./buffersizedata";
  const size_t tooLarge = size_t(1) << 29;
  if (TestStore::MaxBufferSize != tooLarge - 1) {
    std::cerr << "FAIL: MaxBufferSize is not 2^29 - 1" << std::endl;
    return 1;
  }
  if (!throws([&] { TestStore s(dir, StoreFlags::createDir, tooLarge); })) {
    std::cerr << "FAIL: the constructor accepted a 2^29 buffer" << std::endl;
    return 1;
  }
  if (!throws([&] { TestStore s(dir, StoreFlags::createDir, 0); })) {
    std::cerr << "FAIL: the constructor accepted a 0 buffer" << std::endl;
    return 1;
  }
  {
    TestStore store(dir, StoreFlags::createDir | StoreFlags::deleteData);
    if (!throws([&] { store.setBufferSize(tooLarge); })) {
      std::cerr << "FAIL: setBufferSize() accepted a 2^29 buffer" << std::endl;
      return 1;
    }
  }
#if !LOGKV_WINDOWS
  // A value larger than `MaxBufferSize` must stop the process with `abort()`.
  // The buffer cannot grow for it, and a retry would never end.
  pid_t pid = fork();
  if (pid == 0) {
    Store<StdMap, std::string, Huge> store(
      dir, StoreFlags::createDir | StoreFlags::deleteData);
    store.update("huge", Huge{TestStore::MaxBufferSize + 1});
    _exit(0);
  }
  int status = 0;
  waitpid(pid, &status, 0);
  if (!WIFSIGNALED(status) || WTERMSIG(status) != SIGABRT) {
    std::cerr << "FAIL: an object larger than MaxBufferSize did not abort"
              << std::endl;
    return 1;
  }
#endif
  std::filesystem::remove_all(dir);
  std::cout << "PASS" << std::endl;
  return 0;
}
