// fork-save.cpp: write the snapshot in a child process, and keep working.
// docs-check: posix-only
#include <logkv/store.h>

#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;

int main() {
  {
    Store store("data", logkv::StoreFlags::createDir);
    store.update("a", "1");
    // The child writes the snapshot of the map as it is now. The parent does
    // not wait for it: the store collects the child at its next forkSave.
    store.save(logkv::StoreSaveMode::forkSave);
    // The parent continues at once. This update goes to the new events file.
    store.update("b", "2");
    store.flush();
  }
  // A reload has both keys, from the snapshot or from the events files.
  Store store("data");
  std::cout << "keys after reload: " << store().size() << "\n";
}
