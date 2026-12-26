#pragma once

#include <cstddef>

namespace nuraft {

/** Byte accounting for the ASIO request data section, excluding the fixed RPC header.
 * The receiver decodes a signed length and accepts at most one GiB in total. */
struct request_size {
    /** Receiver contract shared by the wire encoder, decoder and log-store batch selection. */
    static constexpr std::size_t max_data = 0x40000000;

    /** Term, type, signed length and the optional timestamp and CRC fields. */
    static constexpr std::size_t entry_header(bool timestamp, bool crc) {
        return 13 + (timestamp ? 8 : 0) + (crc ? 5 : 0);
    }

    /** Add a framed extent without narrowing. A rejection leaves the accepted prefix unchanged. */
    static bool add(std::size_t& used, std::size_t header, std::size_t bytes) {
        if (used > max_data || header > max_data - used || bytes > max_data - used - header)
            return false;
        used += header + bytes;
        return true;
    }
};

} // namespace nuraft
