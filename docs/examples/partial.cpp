// partial.cpp: log only the small members of a value on each update.
#include <logkv/autoser/partial.h>
#include <logkv/store.h>

#include <cstdint>
#include <iostream>
#include <map>
#include <string>

struct Account : logkv::AutoPartialSerializableObject<Account> {
  std::string owner;
  std::string history;  // large, and changes rarely
  uint64_t balance = 0;
  // All members: snapshots, and updates in full mode.
  AUTO_SERIALIZABLE_MEMBERS(owner, history, balance)
  // Only these members: updates in partial mode, which is the default.
  AUTO_PARTIAL_SERIALIZABLE_MEMBERS(balance)
};

using Store = logkv::Store<std::map, uint64_t, Account>;

void print(Store& store, uint64_t id) {
  const Account& a = store[id];
  std::cout << "  " << id << ": owner=\"" << a.owner << "\" history=\""
            << a.history << "\" balance=" << a.balance << "\n";
}

int main() {
  {
    Store store("data", logkv::StoreFlags::createDir);
    Account a;
    a.owner = "ana";
    a.history = "opened";
    a.balance = 10;

    // Key 1: the first update is in full mode, so the event has all members.
    Account::_setFullSerialization(true);
    store.update(1, a);
    Account::_setFullSerialization(false);

    // Key 2: the first update is in partial mode, so the event has only
    // the balance.
    store.update(2, a);

    // A partial update of key 1: the event has only the new balance.
    a.balance = 25;
    a.history = "opened, paid 15";
    store.update(1, a);
    store.flush();

    std::cout << "in memory:\n";
    print(store, 1);
    print(store, 2);
  }
  Store store("data");
  std::cout << "after reload:\n";
  print(store, 1);
  print(store, 2);
}
