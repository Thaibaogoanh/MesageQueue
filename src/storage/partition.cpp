#include "storage/partition.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <iomanip>
#include <sstream>

#include "common/logger.hpp"

// Platform-specific directory creation
#ifdef _WIN32
#include <direct.h>
#define MKDIR(path) _mkdir(path)
#else
#include <sys/stat.h>
#define MKDIR(path) mkdir(path, 0755)
#endif

namespace mq {

namespace {

void MakeDirRecursive(const std::string& path) {
    std::string current;
    for (std::size_t i = 0; i < path.size(); ++i) {
        current += path[i];
        if (path[i] == '/' || path[i] == '\\' || i == path.size() - 1) {
            MKDIR(current.c_str());
        }
    }
}

}  // anonymous namespace

PartitionLog::PartitionLog(TopicName topic, PartitionId partition,
                           std::string base_dir,
                           std::size_t segment_max_bytes)
    : topic_(std::move(topic)),
      partition_(partition),
      segment_max_bytes_(segment_max_bytes) {
    // Build directory: data/{topic}-{partition}/
    dir_path_ = base_dir + "/" + topic_ + "-" + std::to_string(partition_);
    EnsureDir();
    LoadExistingSegments();

    if (segments_.empty()) {
        // Create the first segment
        segments_.push_back(
            std::make_unique<Segment>(SegmentFilePath(0), 0));
        MQ_LOG_INFO("Created initial segment for %s-%d",
                    topic_.c_str(), partition_);
    }
}

void PartitionLog::EnsureDir() {
    MakeDirRecursive(dir_path_);
}

std::string PartitionLog::SegmentFilePath(Offset base_offset) const {
    // Format: 00000000000000000000.log (20 digits, zero-padded)
    std::ostringstream oss;
    oss << dir_path_ << "/"
        << std::setfill('0') << std::setw(20) << base_offset << ".log";
    return oss.str();
}

void PartitionLog::LoadExistingSegments() {
    // Scan directory for .log files and load them
    // Simple approach: try offsets we know about
    // For a robust implementation, we'd list directory contents.
    // For now, we just start fresh if no files exist.
    // A production system would scan the directory.

    // Try to open the initial segment
    std::string initial = SegmentFilePath(0);
    std::ifstream test(initial, std::ios::binary);
    if (test.good() && test.peek() != std::ifstream::traits_type::eof()) {
        test.close();
        auto seg = std::make_unique<Segment>(initial, 0);
        Offset next = seg->NextOffset();
        segments_.push_back(std::move(seg));
        MQ_LOG_INFO("Loaded existing segment for %s-%d, next_offset=%lld",
                    topic_.c_str(), partition_,
                    static_cast<long long>(next));
    }
}

Offset PartitionLog::Append(Message msg) {
    msg.topic = topic_;
    msg.partition = partition_;

    // Check if we need to roll to a new segment
    Segment* active = segments_.back().get();
    if (active->FileSize() >= segment_max_bytes_) {
        RollSegment();
        active = segments_.back().get();
    }

    return active->Append(msg);
}

void PartitionLog::RollSegment() {
    Segment* old = segments_.back().get();
    Offset new_base = old->NextOffset();
    old->Close();

    MQ_LOG_INFO("Rolling segment for %s-%d: new base_offset=%lld",
                topic_.c_str(), partition_,
                static_cast<long long>(new_base));

    segments_.push_back(
        std::make_unique<Segment>(SegmentFilePath(new_base), new_base));
}

std::vector<Message> PartitionLog::Fetch(Offset start,
                                          std::size_t max_records) const {
    std::vector<Message> result;
    if (segments_.empty()) return result;

    // Find the segment that contains `start`
    // Segments are ordered by base_offset. Find the last segment whose
    // base_offset <= start.
    std::size_t seg_idx = 0;
    for (std::size_t i = 0; i < segments_.size(); ++i) {
        if (segments_[i]->BaseOffset() <= start) {
            seg_idx = i;
        } else {
            break;
        }
    }

    // Read across segments
    std::size_t remaining = max_records;
    for (std::size_t i = seg_idx; i < segments_.size() && remaining > 0; ++i) {
        Offset read_from = (i == seg_idx) ? start : segments_[i]->BaseOffset();
        auto msgs = segments_[i]->ReadFrom(read_from, remaining);
        remaining -= msgs.size();
        for (auto& m : msgs) {
            result.push_back(std::move(m));
        }
    }

    return result;
}

int PartitionLog::CleanExpiredSegments(TimestampMs retention_ms) {
    if (segments_.size() <= 1) return 0;  // Keep at least the active segment

    auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::system_clock::now().time_since_epoch())
                      .count();

    int removed = 0;
    // Never remove the last (active) segment
    auto it = segments_.begin();
    while (it != segments_.end() && segments_.size() > 1) {
        if ((*it)->LastTimestamp() > 0 &&
            now_ms - (*it)->LastTimestamp() > retention_ms) {
            MQ_LOG_INFO("Removing expired segment: base_offset=%lld, age=%lld ms",
                        static_cast<long long>((*it)->BaseOffset()),
                        static_cast<long long>(now_ms - (*it)->LastTimestamp()));
            (*it)->Remove();
            it = segments_.erase(it);
            ++removed;
        } else {
            ++it;
        }
    }

    return removed;
}

}  // namespace mq
