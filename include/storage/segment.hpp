#pragma once

#include <fstream>
#include <map>
#include <string>
#include <vector>

#include "common/types.hpp"
#include "message/message.hpp"

namespace mq {

/// A Segment is a single WAL (Write-Ahead Log) file on disk.
/// Records are appended sequentially and can be read back by offset.
/// The segment maintains an in-memory index: offset → file position.
class Segment {
  public:
    /// @param filepath  Path to the segment file (e.g., "data/topic-0/00000000.log")
    /// @param base_offset  The offset of the first record in this segment
    Segment(std::string filepath, Offset base_offset);
    ~Segment();

    // Non-copyable, movable
    Segment(const Segment&) = delete;
    Segment& operator=(const Segment&) = delete;
    Segment(Segment&& other) noexcept;
    Segment& operator=(Segment&& other) noexcept;

    /// Append a message to the segment. Returns the assigned offset.
    Offset Append(const Message& msg);

    /// Read messages starting from `start` offset, up to `max_records`.
    std::vector<Message> ReadFrom(Offset start, std::size_t max_records) const;

    Offset BaseOffset() const { return base_offset_; }
    Offset NextOffset() const { return next_offset_; }

    /// Current file size in bytes.
    std::size_t FileSize() const { return file_size_; }

    /// Flush pending writes to disk.
    void Flush();

    /// Close the segment file. After this, Append() will fail.
    void Close();

    /// Delete the underlying file from disk.
    void Remove();

    /// Get the timestamp of the last record (for retention checks).
    TimestampMs LastTimestamp() const { return last_timestamp_; }

    /// Check if segment file is open for writing.
    bool IsOpen() const;

  private:
    void OpenForAppend();
    void RebuildIndex();

    std::string filepath_;
    Offset base_offset_;
    Offset next_offset_;
    std::size_t file_size_ = 0;
    TimestampMs last_timestamp_ = 0;

    // offset → byte position in file
    std::map<Offset, std::size_t> index_;

    mutable std::fstream file_;
    bool writable_ = false;
};

}  // namespace mq
