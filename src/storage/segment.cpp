#include "storage/segment.hpp"

#include <algorithm>
#include <cstdio>
#include <stdexcept>

#include "common/logger.hpp"
#include "message/serialization.hpp"

namespace mq {

Segment::Segment(std::string filepath, Offset base_offset)
    : filepath_(std::move(filepath)),
      base_offset_(base_offset),
      next_offset_(base_offset) {
    // If file already exists, rebuild the index from it
    {
        std::ifstream test(filepath_, std::ios::binary);
        if (test.good() && test.peek() != std::ifstream::traits_type::eof()) {
            test.close();
            RebuildIndex();
            return;
        }
    }
    // Create new file
    OpenForAppend();
}

Segment::~Segment() {
    if (file_.is_open()) {
        file_.close();
    }
}

Segment::Segment(Segment&& other) noexcept
    : filepath_(std::move(other.filepath_)),
      base_offset_(other.base_offset_),
      next_offset_(other.next_offset_),
      file_size_(other.file_size_),
      last_timestamp_(other.last_timestamp_),
      index_(std::move(other.index_)),
      file_(std::move(other.file_)),
      writable_(other.writable_) {
    other.writable_ = false;
}

Segment& Segment::operator=(Segment&& other) noexcept {
    if (this != &other) {
        if (file_.is_open()) file_.close();
        filepath_ = std::move(other.filepath_);
        base_offset_ = other.base_offset_;
        next_offset_ = other.next_offset_;
        file_size_ = other.file_size_;
        last_timestamp_ = other.last_timestamp_;
        index_ = std::move(other.index_);
        file_ = std::move(other.file_);
        writable_ = other.writable_;
        other.writable_ = false;
    }
    return *this;
}

void Segment::OpenForAppend() {
    // Open for both reading and appending
    file_.open(filepath_,
               std::ios::in | std::ios::out | std::ios::binary | std::ios::app);
    if (!file_.is_open()) {
        // File doesn't exist yet, create it
        file_.open(filepath_,
                   std::ios::out | std::ios::binary);
        file_.close();
        file_.open(filepath_,
                   std::ios::in | std::ios::out | std::ios::binary | std::ios::app);
    }
    if (!file_.is_open()) {
        MQ_LOG_ERROR("Failed to open segment file: %s", filepath_.c_str());
        return;
    }
    writable_ = true;
    MQ_LOG_DEBUG("Opened segment %s (base_offset=%lld)", filepath_.c_str(),
                 static_cast<long long>(base_offset_));
}

void Segment::RebuildIndex() {
    MQ_LOG_INFO("Rebuilding index for segment: %s", filepath_.c_str());
    std::ifstream in(filepath_, std::ios::binary);
    if (!in.is_open()) return;

    index_.clear();
    std::size_t pos = 0;

    while (true) {
        // Read total_size (first 4 bytes of record)
        uint8_t size_buf[4];
        in.read(reinterpret_cast<char*>(size_buf), 4);
        if (in.gcount() < 4) break;

        uint32_t total_size = PeekRecordSize(size_buf, 4);
        if (total_size == 0) break;

        // total record on disk = 4 (total_size field) + total_size
        std::size_t record_bytes = 4 + total_size;

        // Read the full record to get the offset
        std::vector<uint8_t> record(record_bytes);
        std::memcpy(record.data(), size_buf, 4);
        in.read(reinterpret_cast<char*>(record.data() + 4),
                static_cast<std::streamsize>(total_size));
        if (static_cast<std::size_t>(in.gcount()) < total_size) break;

        Message msg;
        if (Deserialize(record.data(), record.size(), msg)) {
            index_[msg.offset] = pos;
            next_offset_ = msg.offset + 1;
            last_timestamp_ = msg.timestamp_ms;
        }

        pos += record_bytes;
    }

    in.close();
    file_size_ = pos;

    MQ_LOG_INFO("Rebuilt index: %zu records, next_offset=%lld",
                index_.size(), static_cast<long long>(next_offset_));

    OpenForAppend();
}

Offset Segment::Append(const Message& msg) {
    if (!writable_ || !file_.is_open()) {
        OpenForAppend();
        if (!writable_) {
            MQ_LOG_ERROR("Cannot append: segment not writable");
            return -1;
        }
    }

    // Build the record with assigned offset and timestamp
    Message stored = msg;
    stored.offset = next_offset_;
    if (stored.timestamp_ms == 0) {
        auto now = std::chrono::system_clock::now();
        stored.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                  now.time_since_epoch())
                                  .count();
    }

    std::vector<uint8_t> record = Serialize(stored);

    // Record position in index before writing
    index_[next_offset_] = file_size_;

    // Write to file
    file_.write(reinterpret_cast<const char*>(record.data()),
                static_cast<std::streamsize>(record.size()));
    file_.flush();

    file_size_ += record.size();
    last_timestamp_ = stored.timestamp_ms;

    return next_offset_++;
}

std::vector<Message> Segment::ReadFrom(Offset start,
                                        std::size_t max_records) const {
    std::vector<Message> out;
    if (index_.empty()) return out;

    // Find the starting position
    auto it = index_.lower_bound(start);
    if (it == index_.end()) return out;

    // Open a separate read stream
    std::ifstream in(filepath_, std::ios::binary);
    if (!in.is_open()) {
        MQ_LOG_ERROR("Cannot open segment for reading: %s", filepath_.c_str());
        return out;
    }

    for (; it != index_.end() && out.size() < max_records; ++it) {
        in.seekg(static_cast<std::streamoff>(it->second));

        // Read total_size
        uint8_t size_buf[4];
        in.read(reinterpret_cast<char*>(size_buf), 4);
        if (in.gcount() < 4) break;

        uint32_t total_size = PeekRecordSize(size_buf, 4);
        if (total_size == 0) break;

        std::size_t record_bytes = 4 + total_size;
        std::vector<uint8_t> record(record_bytes);
        std::memcpy(record.data(), size_buf, 4);
        in.read(reinterpret_cast<char*>(record.data() + 4),
                static_cast<std::streamsize>(total_size));
        if (static_cast<std::size_t>(in.gcount()) < total_size) break;

        Message msg;
        if (Deserialize(record.data(), record.size(), msg)) {
            out.push_back(std::move(msg));
        } else {
            MQ_LOG_WARN("CRC mismatch at offset %lld in %s",
                        static_cast<long long>(it->first), filepath_.c_str());
        }
    }

    return out;
}

void Segment::Flush() {
    if (file_.is_open()) {
        file_.flush();
    }
}

void Segment::Close() {
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
    writable_ = false;
}

void Segment::Remove() {
    Close();
    std::remove(filepath_.c_str());
    MQ_LOG_INFO("Removed segment file: %s", filepath_.c_str());
}

bool Segment::IsOpen() const {
    return file_.is_open() && writable_;
}

}  // namespace mq
