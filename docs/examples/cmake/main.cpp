#include <logkv/store.h>

#include <iostream>
#include <map>
#include <string>

int main() {
  logkv::Store<std::map, std::string, std::string> store(
    "data", logkv::StoreFlags::createDir);
  store.update("built", "with cmake");
  store.flush();
  std::cout << store["built"] << "\n";
}
