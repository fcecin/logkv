// custom-serializer.cpp: write the serializer of a type by hand.
#include <logkv/store.h>

#include <cstdint>
#include <iostream>
#include <map>
#include <string>

enum class Color : uint8_t { none = 0, red, green, blue };

namespace logkv {
template <> struct serializer<Color> {
  static size_t get_size(const Color&) { return 1; }
  // The empty value. The store treats a key with this value as absent.
  static bool is_empty(const Color& c) { return c == Color::none; }
  static size_t write(char* dest, size_t size, const Color& c) {
    if (size < 1) {
      return 1;  // not enough space: write nothing, return the size needed
    }
    dest[0] = static_cast<char>(c);
    return 1;
  }
  static size_t read(const char* src, size_t size, Color& c) {
    if (size < 1) {
      return 1;  // not enough bytes: change nothing, return the size needed
    }
    c = static_cast<Color>(src[0]);
    return 1;
  }
};
} // namespace logkv

int main() {
  using Store = logkv::Store<std::map, std::string, Color>;
  {
    Store store("data", logkv::StoreFlags::createDir);
    store.update("sky", Color::blue);
    store.update("grass", Color::green);
    store.flush();
  }
  Store store("data");
  for (const auto& [key, color] : store) {
    std::cout << key << " = " << static_cast<int>(color) << "\n";
  }
}
