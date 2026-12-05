// zero-value.cpp: keep a value that can be zero, with std::optional.
#include <logkv/store.h>

#include <cstdint>
#include <iostream>
#include <map>
#include <optional>
#include <string>

int main() {
  using Plain = logkv::Store<std::map, std::string, int64_t>;
  using Optional = logkv::Store<std::map, std::string, std::optional<int64_t>>;
  {
    Plain plain("plain", logkv::StoreFlags::createDir);
    plain.update("count", 0);  // 0 is the empty value of int64_t
    plain.flush();

    Optional opt("optional", logkv::StoreFlags::createDir);
    opt.update("count", 0);  // a present 0 is not empty
    opt.update("gone", std::nullopt);  // no value is the empty value
    opt.flush();
  }
  Plain plain("plain");
  Optional opt("optional");
  std::cout << "int64_t: count is there: " << plain().count("count") << "\n";
  std::cout << "std::optional<int64_t>: count is there: " << opt().count("count")
            << ", value " << *opt["count"] << "\n";
  std::cout << "std::optional<int64_t>: gone is there: " << opt().count("gone")
            << "\n";
}
