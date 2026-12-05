// own-type.cpp: store values of your own types with automatic serialization.
#include <logkv/autoser.h>
#include <logkv/autoser/pfr.h>
#include <logkv/autoser/pushback.h>
#include <logkv/store.h>

#include <cstdint>
#include <iostream>
#include <map>
#include <string>
#include <vector>

// A class: list the members to serialize, in order.
struct Player : logkv::AutoSerializableObject<Player> {
  std::string name;
  uint32_t level = 0;
  std::vector<std::string> items;
  AUTO_SERIALIZABLE_MEMBERS(name, level, items)
};

// An aggregate: <logkv/autoser/pfr.h> serializes all its members.
struct Point {
  int32_t x;
  int32_t y;
};

int main() {
  {
    logkv::Store<std::map, uint64_t, Player> players("players",
                                                     logkv::StoreFlags::createDir);
    Player p;
    p.name = "ana";
    p.level = 7;
    p.items = {"map", "lamp"};
    players.update(1, p);
    players.flush();

    logkv::Store<std::map, std::string, Point> points("points",
                                                      logkv::StoreFlags::createDir);
    points.update("home", Point{3, 4});
    points.update("origin", Point{0, 0});  // all members are empty
    points.flush();
  }
  {
    logkv::Store<std::map, uint64_t, Player> players("players");
    const Player& p = players[1];
    std::cout << p.name << " level " << p.level << " items " << p.items.size()
              << "\n";

    logkv::Store<std::map, std::string, Point> points("points");
    std::cout << "points after reload: " << points().size() << "\n";
    std::cout << "has origin: " << points().count("origin") << "\n";
  }
}
