// in-place.cpp: change a value through an iterator, then log it with persist().
#include <logkv/store.h>

#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;

int main() {
  {
    Store store("data", logkv::StoreFlags::createDir);
    store.update("greeting", "hello");
    auto it = store.find("greeting");
    it->second += ", world";  // change the value in the map
    store.persist(it);        // write an event with the new value
    store.flush();
  }
  Store store("data");
  std::cout << store["greeting"] << "\n";
}
