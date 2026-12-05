// first-store.cpp: make a store, change it, close it, and open it again.
#include <logkv/store.h>

#include <filesystem>
#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;

// Print the name and the size of each file in the directory, in name order.
void listFiles(const std::string& dir) {
  std::map<std::string, std::uintmax_t> files;
  for (const auto& entry : std::filesystem::directory_iterator(dir)) {
    files[entry.path().filename().string()] = entry.file_size();
  }
  for (const auto& [name, size] : files) {
    std::cout << "  " << name << "  " << size << " bytes\n";
  }
}

int main() {
  {
    // Make the directory "data" if it does not exist, then load it.
    Store store("data", logkv::StoreFlags::createDir);
    store.update("apple", "red");
    store.update("banana", "yellow");
    store.update("cherry", "red");
    store.erase("banana");
    // Write the buffered events to the events file.
    // The destructor does not do this.
    store.flush();
    std::cout << "after flush:\n";
    listFiles("data");
  }
  {
    // Open the same directory. The constructor loads the data.
    Store store("data");
    std::cout << "after load:\n";
    for (const auto& [key, value] : store) {
      std::cout << "  " << key << " = " << value << "\n";
    }
    // Write a snapshot of the map, and delete the older files.
    store.save();
    std::cout << "after save:\n";
    listFiles("data");
  }
}
