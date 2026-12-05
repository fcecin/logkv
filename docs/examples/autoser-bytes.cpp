// autoser-bytes.cpp: the bytes that the supplied serializers write.
#include <logkv/autoser.h>
#include <logkv/autoser/asio.h>
#include <logkv/autoser/associative.h>
#include <logkv/autoser/bytes.h>
#include <logkv/autoser/pushback.h>

#include <array>
#include <cstdint>
#include <cstdio>
#include <iostream>
#include <map>
#include <optional>
#include <string>
#include <tuple>
#include <variant>
#include <vector>

template <typename T> void show(const char* what, const T& value) {
  std::vector<char> buf(logkv::serializer<T>::get_size(value));
  logkv::serializer<T>::write(buf.data(), buf.size(), value);
  std::printf("%-44s", what);
  for (char c : buf) {
    std::printf(" %02x", static_cast<unsigned char>(c));
  }
  std::printf("   empty: %s\n", logkv::serializer<T>::is_empty(value) ? "yes" : "no");
}

int main() {
  namespace ip = boost::asio::ip;
  show("uint16_t 0x1234", uint16_t{0x1234});
  show("int32_t -2", int32_t{-2});
  show("bool false", false);
  show("bool true", true);
  show("VarUint<uint64_t> 300", logkv::VarUint<uint64_t>{300});
  show("std::string \"hi\"", std::string("hi"));
  show("std::string \"\"", std::string());
  show("std::array<uint8_t, 3> {1, 2, 3}", std::array<uint8_t, 3>{1, 2, 3});
  show("std::array<uint16_t, 2> {1, 2}", std::array<uint16_t, 2>{1, 2});
  show("std::vector<uint16_t> {1, 2}", std::vector<uint16_t>{1, 2});
  show("std::map<std::string, uint8_t> {a: 1}", std::map<std::string, uint8_t>{{"a", 1}});
  show("std::pair<uint8_t, uint8_t> {1, 0}", std::pair<uint8_t, uint8_t>{1, 0});
  show("std::tuple<uint8_t, std::string> {0, \"\"}", std::tuple<uint8_t, std::string>{0, ""});
  show("std::variant<uint8_t, std::string> \"x\"", std::variant<uint8_t, std::string>{std::string("x")});
  show("std::variant<uint8_t, std::string> 0", std::variant<uint8_t, std::string>{uint8_t{0}});
  show("std::optional<int32_t> (no value)", std::optional<int32_t>());
  show("std::optional<int32_t> 0", std::optional<int32_t>(0));
  show("std::optional<bool> false", std::optional<bool>(false));
  show("ip::address 10.0.0.1", ip::address(ip::make_address_v4("10.0.0.1")));
  show("ip::udp::endpoint 10.0.0.1:80", ip::udp::endpoint(ip::make_address_v4("10.0.0.1"), 80));
  show("ip::address 0.0.0.0", ip::address(ip::make_address_v4("0.0.0.0")));
}
