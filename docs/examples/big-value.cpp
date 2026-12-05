// big-value.cpp: check the size of a value before you store it.
#include <logkv/store.h>

#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;

// A value larger than `Store::MaxBufferSize` stops the process with abort().
bool fits(const std::string& value) {
  return logkv::serializer<std::string>::get_size(value) <=
         Store::MaxBufferSize;
}

int main() {
  Store store("data", logkv::StoreFlags::createDir);
  std::string value(1000, 'x');
  if (fits(value)) {
    store.update("small", value);
  }
  store.flush();
  std::cout << "MaxBufferSize: " << Store::MaxBufferSize << " bytes\n";
  std::cout << "stored: " << store().count("small") << "\n";
}
