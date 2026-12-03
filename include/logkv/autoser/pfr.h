#ifndef _LOGKV_AUTOSER_PFR_H_
#define _LOGKV_AUTOSER_PFR_H_

#include <boost/pfr.hpp>
#include <logkv/autoser.h>

namespace logkv {

// ----------------------------------------------------------------------------
// The primary template of logkv::serializer, for aggregates (via Boost PFR).
// Each specialization of serializer<T> wins over it, so it serializes only an
// aggregate type that has no other serializer. The members are written in
// order, as for a composite type. Boost PFR does not support aggregates with
// base classes.
// ----------------------------------------------------------------------------

template <typename T, typename Enable> struct serializer {
  static_assert(std::is_aggregate_v<T>,
                "no logkv::serializer<T> for this type, and it is not an "
                "aggregate that <logkv/autoser/pfr.h> can serialize");

  static size_t get_size(const T& obj) {
    return get_size_for_members(boost::pfr::structure_tie(obj));
  }

  static bool is_empty(const T& obj) {
    return are_members_empty(boost::pfr::structure_tie(obj));
  }

  static size_t write(char* dest, size_t size, const T& obj) {
    Writer writer(dest, size);
    try {
      write_members(writer, boost::pfr::structure_tie(obj));
    } catch (const insufficient_buffer& e) {
      return writer.bytes_processed() + e.get_required_bytes();
    }
    return writer.bytes_processed();
  }

  static size_t read(const char* src, size_t size, T& obj) {
    Reader reader(src, size);
    try {
      auto members = boost::pfr::structure_tie(obj);
      read_members(reader, members);
    } catch (const insufficient_buffer& e) {
      return reader.bytes_processed() + e.get_required_bytes();
    }
    return reader.bytes_processed();
  }
};

} // namespace logkv

#endif
