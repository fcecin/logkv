// direct-map.cpp: change the map directly, with no events, then save().
#include <logkv/store.h>

#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;

int main() {
  {
    Store store("data", logkv::StoreFlags::createDir);
    store()["a"] = "1";  // no event
    store.flush();       // the buffer is empty, so this writes nothing
  }
  {
    Store store("data");
    std::cout << "after flush: " << store().count("a") << " key\n";
    store()["a"] = "1";  // no event
    store.save();        // the snapshot has the whole map
  }
  Store store("data");
  std::cout << "after save: " << store().count("a") << " key\n";
}
