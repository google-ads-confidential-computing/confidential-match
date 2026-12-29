// Copyright 2025 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "cc/core/data_table/src/internal/marked_data_table_storage.h"

#include <sys/types.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/call_once.h"
#include "absl/hash/hash.h"
#include "absl/log/check.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "absl/types/span.h"
#include "cc/core/data_table/src/error_codes.h"
#include "cc/core/data_table/src/internal/entry_arena.h"
#include "cc/public/core/interface/execution_result.h"
#include "protos/core/data_value.pb.h"
#include "protos/core/packed_data_value_group.pb.h"

namespace google::confidential_match {
namespace {

using ::google::confidential_match::CompactAssociatedData;
using ::google::confidential_match::DataValue;
using ::google::confidential_match::KeyValue;
using ::google::confidential_match::PackedDataValueGroup;
using ::google::confidential_match::PiiType;
using ::google::scp::core::ExecutionResult;
using ::google::scp::core::FailureExecutionResult;
using ::google::scp::core::SuccessExecutionResult;

constexpr absl::string_view kPiiTypeKey = "pii_type";
constexpr absl::string_view kEncryptedGaiaIdKey = "encrypted_gaia_id";
constexpr absl::string_view kPiiTypePhoneNumber = "P";
constexpr absl::string_view kPiiTypeEmail = "E";
constexpr absl::string_view kPiiTypeAddress = "A";

// Translates a generic DataValue into a compact schema-specific proto.
CompactAssociatedData ToCompactAssociatedData(const DataValue& data_value) {
  CompactAssociatedData compact;
  for (const KeyValue& kv : data_value.associated_data()) {
    if (kv.key() == kPiiTypeKey) {
      if (kv.string_value() == kPiiTypePhoneNumber) {
        compact.set_pii_type(PII_TYPE_PHONE_NUMBER);
      } else if (kv.string_value() == kPiiTypeEmail) {
        compact.set_pii_type(PII_TYPE_EMAIL);
      } else if (kv.string_value() == kPiiTypeAddress) {
        compact.set_pii_type(PII_TYPE_ADDRESS);
      } else {
        compact.set_pii_type(PII_TYPE_UNSPECIFIED);
      }
    } else if (kv.key() == kEncryptedGaiaIdKey) {
      compact.add_encrypted_gaia_ids(kv.bytes_value());
    }
  }
  return compact;
}

// Reconstructs a generic DataValue from a CompactAssociatedData proto.
DataValue FromCompactAssociatedData(const CompactAssociatedData& compact) {
  DataValue data_value;
  switch (compact.pii_type()) {
    case PII_TYPE_PHONE_NUMBER: {
      KeyValue* kv = data_value.add_associated_data();
      kv->set_key(std::string(kPiiTypeKey));
      kv->set_string_value(std::string(kPiiTypePhoneNumber));
      break;
    }
    case PII_TYPE_EMAIL: {
      KeyValue* kv = data_value.add_associated_data();
      kv->set_key(std::string(kPiiTypeKey));
      kv->set_string_value(std::string(kPiiTypeEmail));
      break;
    }
    case PII_TYPE_ADDRESS: {
      KeyValue* kv = data_value.add_associated_data();
      kv->set_key(std::string(kPiiTypeKey));
      kv->set_string_value(std::string(kPiiTypeAddress));
      break;
    }
    default:
      break;
  }
  for (const std::string& gaia_id : compact.encrypted_gaia_ids()) {
    KeyValue* kv = data_value.add_associated_data();
    kv->set_key(std::string(kEncryptedGaiaIdKey));
    kv->set_bytes_value(gaia_id);
  }
  return data_value;
}

// Serializes a PackedDataValueGroup into a contiguous PackedValueBuffer.
PackedValueBuffer SerializeGroupToBuffer(const PackedDataValueGroup& group,
                                         uint32_t version_id) {
  PackedValueBuffer buffer;
  const size_t byte_size = group.ByteSizeLong();
  buffer.size = static_cast<uint32_t>(byte_size);
  buffer.version_id = version_id;
  if (byte_size > 0) {
    buffer.data = std::make_unique<char[]>(byte_size);
    group.SerializeWithCachedSizesToArray(
        reinterpret_cast<uint8_t*>(buffer.data.get()));
  }
  return buffer;
}

// Parses a PackedDataValueGroup from a PackedValueBuffer.
void ParseGroupFromBuffer(const PackedValueBuffer& buffer,
                          PackedDataValueGroup& group) {
  if (buffer.size == 0 || buffer.data == nullptr) {
    group.Clear();
    return;
  }
  if (!group.ParseFromArray(buffer.data.get(), static_cast<int>(buffer.size))) {
    group.Clear();
  }
}

// Parses a PackedDataValueGroup from an arena slice.
void ParseGroupFromSlice(absl::string_view slice, PackedDataValueGroup& group) {
  if (slice.empty()) {
    group.Clear();
    return;
  }
  if (!group.ParseFromArray(slice.data(), static_cast<int>(slice.size()))) {
    group.Clear();
  }
}

extern "C" int mallctl(const char* name, void* oldp, size_t* oldlenp,
                       void* newp, size_t newlen) __attribute__((weak));

void DisableJemallocMuzzyRetention() noexcept {
  static absl::once_flag disable_once;
  absl::call_once(disable_once, []() noexcept {
    if (mallctl == nullptr) {
      return;
    }
    // Disable muzzy page retention (MADV_FREE) so freed extents decay directly
    // via MADV_DONTNEED and immediately reduce OS-reported RSS / bytes_used.
    ssize_t muzzy_decay_ms = 0;
    mallctl("arenas.muzzy_decay_ms", nullptr, nullptr, &muzzy_decay_ms,
            sizeof(muzzy_decay_ms));
    unsigned narenas = 0;
    size_t sz = sizeof(narenas);
    if (mallctl("arenas.narenas", &narenas, &sz, nullptr, 0) == 0) {
      for (unsigned i = 0; i < narenas; ++i) {
        const std::string cmd = absl::StrFormat("arena.%u.muzzy_decay_ms", i);
        mallctl(cmd.c_str(), nullptr, nullptr, &muzzy_decay_ms,
                sizeof(muzzy_decay_ms));
      }
    }
  });
}

void PurgeUnusedJemallocPages() noexcept {
  if (mallctl == nullptr) {
    return;
  }
  // Flush the calling thread's tcache first so recently freed objects are
  // returned to their arena before purging dirty/muzzy pages back to the OS.
  mallctl("thread.tcache.flush", nullptr, nullptr, nullptr, 0);
  // 4096 is MALLCTL_ARENAS_ALL in jemalloc 5.x, which purges unused
  // dirty/muzzy pages across all initialized jemalloc arenas. Fall back to
  // arena.<narenas>.purge if unsupported.
  if (mallctl("arena.4096.purge", nullptr, nullptr, nullptr, 0) == 0) {
    return;
  }
  unsigned narenas = 0;
  size_t sz = sizeof(narenas);
  if (mallctl("arenas.narenas", &narenas, &sz, nullptr, 0) == 0 &&
      narenas > 0) {
    const std::string cmd = absl::StrFormat("arena.%u.purge", narenas);
    mallctl(cmd.c_str(), nullptr, nullptr, nullptr, 0);
  }
}

}  // namespace

MarkedDataTableStorage::MarkedDataTableStorage()
    : MarkedDataTableStorage(/*expected_entry_count=*/0,
                             DataTableStorageMode::kPackedTbb) {}

MarkedDataTableStorage::MarkedDataTableStorage(
    uint64_t expected_entry_count, DataTableStorageMode storage_mode)
    : storage_mode_(storage_mode),
      shards_(storage_mode == DataTableStorageMode::kShardedArena
                  ? std::make_unique<Shard[]>(kNumMarkedDataTableShards)
                  : nullptr),
      concurrent_map_(storage_mode == DataTableStorageMode::kPackedTbb &&
                              expected_entry_count > 0
                          ? MarkedDataTableImpl(expected_entry_count)
                          : MarkedDataTableImpl()) {
  if (storage_mode == DataTableStorageMode::kShardedArena) {
    DisableJemallocMuzzyRetention();
    if (expected_entry_count > 0) {
      const size_t per_shard_capacity =
          (expected_entry_count + kNumMarkedDataTableShards - 1) /
          kNumMarkedDataTableShards;
      for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
        absl::MutexLock lock(&shards_[i].mutex);
        shards_[i].index.reserve(per_shard_capacity);
      }
    }
  }
}

ExecutionResult MarkedDataTableStorage::UpsertShardEntry(
    Shard& shard, ShardIndexIterator it, absl::string_view key,
    absl::string_view serialized, uint8_t version_id) noexcept {
  if (serialized.size() > std::numeric_limits<uint16_t>::max()) {
    return FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED);
  }
  const uint16_t packed_size = static_cast<uint16_t>(serialized.size());
  if (it != shard.index.end()) {
    if (packed_size <= it->payload_size) {
      shard.arena.OverwriteEntryPayload(
          it->encoded_offset, serialized,
          static_cast<uint16_t>(it->payload_size));
    } else {
      shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
      it->encoded_offset = shard.arena.AllocateEntry(key, serialized);
    }
    it->payload_size = packed_size;
    it->version_id = version_id;
  } else {
    const uint64_t offset = shard.arena.AllocateEntry(key, serialized);
    shard.index.emplace(offset, packed_size, version_id);
  }
  return SuccessExecutionResult();
}

size_t MarkedDataTableStorage::GetShardIndex(absl::string_view key) noexcept {
  // Use a distinct seed orthogonal to ArenaKeyHash so the 12 bits used to
  // select the shard do not correlate with the H1/H2 hash bits used inside
  // each shard's absl::flat_hash_set.
  constexpr uint64_t kShardHashSeed = 0x9E3779B97F4A7C15ULL;
  return absl::HashOf(kShardHashSeed, key) & (kNumMarkedDataTableShards - 1);
}

ExecutionResult MarkedDataTableStorage::ReplacePackedGroup(
    absl::string_view key, const PackedDataValueGroup& group,
    uint32_t version_id) noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    PackedValueBuffer new_buffer = SerializeGroupToBuffer(group, version_id);

    MarkedDataTableImpl::accessor write_accessor;
    concurrent_map_.insert(write_accessor, key_array);
    write_accessor->second = std::move(new_buffer);
    write_accessor.release();
    return SuccessExecutionResult();
  }

  const size_t byte_size = group.ByteSizeLong();
  if (byte_size > std::numeric_limits<uint16_t>::max()) {
    return FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED);
  }
  std::string serialized(byte_size, '\0');
  if (byte_size > 0) {
    group.SerializeWithCachedSizesToArray(
        reinterpret_cast<uint8_t*>(serialized.data()));
  }

  Shard& shard = shards_[GetShardIndex(key)];
  absl::MutexLock lock(&shard.mutex);
  return UpsertShardEntry(shard, shard.index.find(key), key, serialized,
                          static_cast<uint8_t>(version_id));
}

ExecutionResult MarkedDataTableStorage::Replace(
    absl::string_view key, absl::Span<const DataValue> data_values,
    uint32_t version_id) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE);
  }
  CHECK_LE(version_id, std::numeric_limits<uint8_t>::max())
      << "Dataset version ID must fit in 8-bit ArenaIndexEntry::version_id.";

  PackedDataValueGroup group;
  group.mutable_records()->Reserve(data_values.size());
  for (const DataValue& data_value : data_values) {
    *group.add_records() = ToCompactAssociatedData(data_value);
  }
  return ReplacePackedGroup(key, group, version_id);
}

ExecutionResult MarkedDataTableStorage::Replace(
    absl::string_view key,
    absl::Span<const CompactAssociatedData> compact_records,
    uint32_t version_id) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE);
  }
  CHECK_LE(version_id, std::numeric_limits<uint8_t>::max())
      << "Dataset version ID must fit in 8-bit ArenaIndexEntry::version_id.";

  PackedDataValueGroup group;
  group.mutable_records()->Reserve(compact_records.size());
  for (const CompactAssociatedData& compact_record : compact_records) {
    *group.add_records() = compact_record;
  }
  return ReplacePackedGroup(key, group, version_id);
}

ExecutionResult MarkedDataTableStorage::Find(
    absl::string_view key, std::vector<DataValue>& out) const noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    MarkedDataTableImpl::const_accessor read_accessor;
    if (!concurrent_map_.find(read_accessor, key_array)) {
      read_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    PackedDataValueGroup group;
    ParseGroupFromBuffer(read_accessor->second, group);
    read_accessor.release();

    out.reserve(out.size() + group.records_size());
    for (const CompactAssociatedData& record : group.records()) {
      out.push_back(FromCompactAssociatedData(record));
    }
    return SuccessExecutionResult();
  }

  const Shard& shard = shards_[GetShardIndex(key)];

  PackedDataValueGroup group;
  {
    absl::ReaderMutexLock lock(&shard.mutex);
    auto it = shard.index.find(key);
    if (it == shard.index.end()) {
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }
    absl::string_view slice = shard.arena.GetPayloadSlice(
        it->encoded_offset, static_cast<uint16_t>(it->payload_size));
    ParseGroupFromSlice(slice, group);
  }

  out.reserve(out.size() + group.records_size());
  for (const CompactAssociatedData& record : group.records()) {
    out.push_back(FromCompactAssociatedData(record));
  }

  return SuccessExecutionResult();
}

ExecutionResult MarkedDataTableStorage::EraseUnmatchedVersions(
    absl::string_view key, uint32_t version_id_to_keep) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }
  CHECK_LE(version_id_to_keep, std::numeric_limits<uint8_t>::max())
      << "Dataset version ID must fit in 8-bit ArenaIndexEntry::version_id.";

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    MarkedDataTableImpl::accessor write_accessor;
    if (!concurrent_map_.find(write_accessor, key_array)) {
      write_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    if (write_accessor->second.version_id != version_id_to_keep) {
      concurrent_map_.erase(write_accessor);
    }

    write_accessor.release();
    return SuccessExecutionResult();
  }

  Shard& shard = shards_[GetShardIndex(key)];

  absl::MutexLock lock(&shard.mutex);
  auto it = shard.index.find(key);
  if (it == shard.index.end()) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }
  if (it->version_id != static_cast<uint8_t>(version_id_to_keep)) {
    shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
    shard.index.erase(it);
  }
  return SuccessExecutionResult();
}

uint64_t MarkedDataTableStorage::RemoveUnmatchedVersionsAndCompact(
    uint32_t version_id_to_keep) noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return 0;
  }
  CHECK_LE(version_id_to_keep, std::numeric_limits<uint8_t>::max())
      << "Dataset version ID must fit in 8-bit ArenaIndexEntry::version_id.";
  constexpr size_t kPurgeJemallocEveryNShards = 64;
  uint64_t num_removed = 0;
  size_t shards_with_freed_slabs = 0;
  const uint8_t target_version = static_cast<uint8_t>(version_id_to_keep);

  for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
    Shard& shard = shards_[i];
    bool freed_or_reallocated_slabs = false;
    {
      absl::MutexLock lock(&shard.mutex);
      if (shard.index.empty()) {
        if (shard.arena.NumSlabs() > 0) {
          shard.arena.Clear();
          freed_or_reallocated_slabs = true;
        }
        if (shard.index.capacity() > 128) {
          shard.index.rehash(0);
          freed_or_reallocated_slabs = true;
        }
      } else {
        bool entries_erased = false;
        for (auto it = shard.index.begin(); it != shard.index.end();) {
          if (it->version_id != target_version) {
            shard.arena.RecordDeadEntry(
                static_cast<uint16_t>(it->payload_size));
            shard.index.erase(it++);
            entries_erased = true;
            ++num_removed;
          } else {
            ++it;
          }
        }

        const size_t live_entry_bytes = shard.arena.LiveBytes();
        const size_t min_slabs =
            (live_entry_bytes + kEntryArenaMaxSlabSize - 1) /
            kEntryArenaMaxSlabSize;
        // Trim the tail slab in-place whenever combined dead bytes and
        // slab-end waste are within 1/64 of live bytes and the slab count is
        // within 5 of the minimum 128 KiB slab count (which covers the 5 small
        // exponential ramp-up slabs on initial load). Otherwise compact
        // surviving entries into a fresh EntryArena.
        //
        // Tolerating up to 1/64 dead bytes avoids full shard-wide arena
        // reallocations on routine refreshes with tiny key churn (~0.01%),
        // preventing repeated jemalloc slab churn and steady-state RSS creep
        // while keeping total arena overhead bounded.
        if ((shard.arena.DeadBytes() + shard.arena.SlabEndWasteBytes()) * 64 <=
                live_entry_bytes &&
            shard.arena.NumSlabs() <= min_slabs + 5) {
          const size_t allocated_before = shard.arena.TotalAllocatedSlabBytes();
          shard.arena.TrimTailSlab();
          if (shard.arena.TotalAllocatedSlabBytes() < allocated_before) {
            freed_or_reallocated_slabs = true;
          }
        } else {
          const bool had_slabs = shard.arena.NumSlabs() > 0;
          EntryArena compacted_arena;
          if (live_entry_bytes > 0) {
            compacted_arena.SetCompactionTargetBytes(live_entry_bytes);
            for (const ArenaIndexEntry& entry : shard.index) {
              const uint16_t payload_size =
                  static_cast<uint16_t>(entry.payload_size);
              absl::string_view entry_slice =
                  shard.arena.GetEntrySlice(entry.encoded_offset, payload_size);
              entry.encoded_offset =
                  compacted_arena.CopyEntrySlice(entry_slice);
            }
          }
          shard.arena = std::move(compacted_arena);
          if (had_slabs || shard.arena.NumSlabs() > 0) {
            freed_or_reallocated_slabs = true;
          }
        }

        if (shard.index.capacity() > 128 &&
            shard.index.size() * 32 <= shard.index.capacity() * 7) {
          shard.index.rehash(0);
          freed_or_reallocated_slabs = true;
        } else if (entries_erased &&
                   shard.index.size() * 16 > shard.index.capacity() * 11) {
          shard.index.rehash(0);
        }
      }
    }

    if (freed_or_reallocated_slabs &&
        ++shards_with_freed_slabs % kPurgeJemallocEveryNShards == 0) {
      PurgeUnusedJemallocPages();
    }
  }

  // Always purge at the end of a refresh pass, so transient buffers allocated
  // across worker arenas during data loading are returned to the OS.
  PurgeUnusedJemallocPages();
  return num_removed;
}

void MarkedDataTableStorage::PurgeUnusedMemory() noexcept {
  PurgeUnusedJemallocPages();
}

size_t MarkedDataTableStorage::TotalEntryCount() const noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return concurrent_map_.size();
  }
  size_t total = 0;
  for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
    absl::ReaderMutexLock lock(&shards_[i].mutex);
    total += shards_[i].index.size();
  }
  return total;
}

size_t MarkedDataTableStorage::TotalLiveArenaBytes() const noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return 0;
  }
  size_t total = 0;
  for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
    absl::ReaderMutexLock lock(&shards_[i].mutex);
    total += shards_[i].arena.LiveBytes();
  }
  return total;
}

size_t MarkedDataTableStorage::TotalAllocatedArenaSlabBytes() const noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return 0;
  }
  size_t total = 0;
  for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
    absl::ReaderMutexLock lock(&shards_[i].mutex);
    total += shards_[i].arena.TotalAllocatedSlabBytes();
  }
  return total;
}

size_t MarkedDataTableStorage::TotalIndexCapacity() const noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return 0;
  }
  size_t total = 0;
  for (size_t i = 0; i < kNumMarkedDataTableShards; ++i) {
    absl::ReaderMutexLock lock(&shards_[i].mutex);
    total += shards_[i].index.capacity();
  }
  return total;
}

MarkedDataTableStorage::MarkedDataTableImpl::iterator
MarkedDataTableStorage::Begin() noexcept {
  return concurrent_map_.begin();
}

MarkedDataTableStorage::MarkedDataTableImpl::iterator
MarkedDataTableStorage::End() noexcept {
  return concurrent_map_.end();
}

}  // namespace google::confidential_match
