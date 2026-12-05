// durability.cpp: what a reload finds after each way to change a store.
// Each case uses its own directory. A reload is a new Store on that directory.
#include <logkv/store.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <string>

using Store = logkv::Store<std::map, std::string, std::string>;
namespace fs = std::filesystem;
using logkv::StoreFlags;

std::string files(const std::string& dir) {
  std::map<std::string, std::uintmax_t> sorted;
  for (const auto& e : fs::directory_iterator(dir)) {
    sorted[e.path().filename().string()] = e.file_size();
  }
  std::string out;
  for (const auto& [name, size] : sorted) {
    out += (out.empty() ? "" : ", ") + name + " (" + std::to_string(size) + ")";
  }
  return out;
}

void row(const std::string& change, const std::string& result) {
  std::cout << change << "\n    -> " << result << "\n";
}

std::string after(const std::string& dir, const std::string& key) {
  Store store(dir);
  return store().count(key) ? "the key is there" : "the key is not there";
}

int main() {
  { Store s("d1", StoreFlags::createDir); s.update("k", "v"); }
  row("update(), no flush(), destroy the store", after("d1", "k"));

  { Store s("d2", StoreFlags::createDir); s.update("k", "v"); s.flush(); }
  row("update(), flush()", after("d2", "k"));

  { Store s("d3", StoreFlags::createDir); s()["k"] = "v"; s.flush(); }
  row("change the map directly, flush()", after("d3", "k"));

  { Store s("d4", StoreFlags::createDir); s()["k"] = "v"; s.save(); }
  row("change the map directly, save()", after("d4", "k"));

  { Store s("d5", StoreFlags::createDir); s.update("k", "v"); s.erase("k"); s.flush(); }
  row("update(), erase(), flush()", after("d5", "k"));

  {
    Store s("d6", StoreFlags::createDir);
    s.update("k", "");
    s.flush();
    std::cout << "update() with the empty value, flush()\n    -> in memory: "
              << s().count("k") << " key, ";
  }
  std::cout << "after a reload: " << after("d6", "k") << "\n";

  // A crash cuts the last frame: remove its last byte.
  {
    Store s("d7", StoreFlags::createDir);
    s.update("first", "1");
    s.flush();
    s.update("second", "2");
    s.flush();
  }
  fs::resize_file("d7/00000000000000000000.events",
                  fs::file_size("d7/00000000000000000000.events") - 1);
  {
    Store s("d7", StoreFlags::deferLoad);
    const bool clean = s.load();
    row("two frames, then the last byte of the file is cut",
        std::string("load() returns ") + (clean ? "true" : "false") +
          ", first: " + std::to_string(s().count("first")) +
          ", second: " + std::to_string(s().count("second")) +
          ", files: " + files("d7"));
  }

  // A crash leaves garbage after the last frame. The garbage header says
  // that a payload of 536870911 bytes follows.
  {
    Store s("d8", StoreFlags::createDir);
    s.update("first", "1");
    s.flush();
  }
  {
    std::ofstream f("d8/00000000000000000000.events", std::ios::binary | std::ios::app);
    const char garbage[] = {char(0xDF), char(0xFF), char(0xFF), char(0xFF), 0, 0, 0};
    f.write(garbage, sizeof garbage);
  }
  {
    Store s("d8", StoreFlags::deferLoad);
    const bool clean = s.load();
    row("one frame, then 7 bytes of garbage",
        std::string("load() returns ") + (clean ? "true" : "false") +
          ", first: " + std::to_string(s().count("first")) +
          ", files: " + files("d8"));
  }

  // The flags of the constructor stay for each later setDirectory().
  {
    Store other("d9-other", StoreFlags::createDir);
    other.update("k", "v");
    other.flush();
  }
  {
    Store s("d9", StoreFlags::createDir | StoreFlags::deleteData);
    s.setDirectory("d9-other");
  }
  row("a store made with deleteData calls setDirectory(\"d9-other\")",
      after("d9-other", "k"));
}
