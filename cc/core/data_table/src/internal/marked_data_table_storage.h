/*
 * Copyright 2025 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef CC_CORE_DATA_TABLE_SRC_INTERNAL_MARKED_DATA_TABLE_STORAGE_H_
#define CC_CORE_DATA_TABLE_SRC_INTERNAL_MARKED_DATA_TABLE_STORAGE_H_

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <vector>

#include "absl/base/attributes.h"
#include "absl/base/thread_annotations.h"
#include "absl/container/flat_hash_set.h"
#include "absl/hash/hash.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "absl/types/span.h"
#include "cc/core/data_table/src/data_table_storage_mode.h"
#include "cc/core/data_table/src/internal/entry_arena.h"
#include "cc/public/core/interface/execution_result.h"
#include "oneapi/tbb/concurrent_hash_map.h"
#include "protos/core/data_value.pb.h"
#include "protos/core/data_value_internal.pb.h"

namespace google::confidential_match {

// The required string size of the key (after base-64 decoding).
inline constexpr size_t kMarkedDataTableKeyLength = 32;

// Number of independent cache-line-aligned shards (2^12 = 4096).
inline constexpr size_t kNumMarkedDataTableShards = 4096;

// Sentinel version ID in `ArenaIndexEntry::version_id` and
// `PackedValueBuffer::version_id` indicating that a key's
// `PackedDataValueGroup` stores per-record version IDs in
// `PackedDataValueGroup::record_version_ids` (only populated by deprecated
// single-row Insert() or multi-version DataValueInternal Replace()).
inline constexpr uint8_t kMixedVersionId = std::numeric_limits<uint8_t>::max();

// Compact 16-byte buffer storing serialized PackedDataValueGroup bytes and
// the snapshot version ID for a single key (used when OneTBB packed storage is
// enabled and sharded arena storage is disabled).
struct PackedValueBuffer {
  std::unique_ptr<char[]> data;  // serialized PackedDataValueGroup
  uint32_t size = 0;
  uint32_t version_id = 0;
};

static_assert(sizeof(PackedValueBuffer) == 16);

/**
 * @brief A concurrent-safe sharded hash table used to store and retrieve match
 * data.
 *
 * Partitions keys across 4096 cache-line-aligned shards, each containing an
 * `absl::flat_hash_set<ArenaIndexEntry, ArenaKeyHash, ArenaKeyEq>` and an
 * `EntryArena` with slabs growing from 4 KiB up to 128 KiB (and trimmed to
 * exact byte sizes on compaction).
 *
 * During dataset refresh (`FinalizeUpdate()`), dead entries and overwritten
 * slab space are reclaimed one shard at a time via
 * `RemoveUnmatchedVersionsAndCompact()`, bounding transient compaction memory
 * overhead to a single shard (< 25 MB).
 */
class MarkedDataTableStorage {
  // Defines hashing and comparison operations for a character array key.
  // This is used by the underlying OneTBB concurrent hash map when sharded
  // arena storage is disabled.
  struct CharArrayHashCompare {
    static size_t hash(
        const std::array<char, kMarkedDataTableKeyLength>& char_array) {
      absl::string_view hash_key(char_array.data(), char_array.size());
      absl::Hash<absl::string_view> hasher;
      return hasher(hash_key);
    }

    static bool equal(
        const std::array<char, kMarkedDataTableKeyLength>& char_array,
        const std::array<char, kMarkedDataTableKeyLength>& other_char_array) {
      return char_array == other_char_array;
    }
  };

  using MarkedDataTableImpl = oneapi::tbb::concurrent_hash_map<
      std::array<char, kMarkedDataTableKeyLength>, PackedValueBuffer,
      CharArrayHashCompare>;
  using LegacyMarkedDataTableImpl = oneapi::tbb::concurrent_hash_map<
      std::array<char, kMarkedDataTableKeyLength>, std::vector<std::string>,
      CharArrayHashCompare>;

 public:
  using KeyArray = std::array<char, kMarkedDataTableKeyLength>;

  MarkedDataTableStorage();

  /** @brief Constructs a table pre-reserving `expected_entry_count` entries. */
  explicit MarkedDataTableStorage(
      uint64_t expected_entry_count,
      DataTableStorageMode storage_mode = DataTableStorageMode::kPackedTbb);

  /** @brief Returns the active storage backend mode. */
  DataTableStorageMode storage_mode() const noexcept { return storage_mode_; }

  /**
   * @brief Inserts a data value into the data table.
   *
   * If an entry with the same data value already exists, the version of
   * that entry is updated to the version of the provided data value and
   * success is returned.
   *
   * @deprecated Use Replace(key, data_values, version_id) instead.
   * @param key the key associated with the data value (eg. SHA-256 hash)
   * @param data_value the internal data value to insert
   * @return ExecutionResult the result of the operation
   */
  ABSL_DEPRECATED("Use Replace(key, data_values, version_id) instead.")
  scp::core::ExecutionResult Insert(
      absl::string_view key, const DataValueInternal& data_value) noexcept;

  /**
   * @brief Replaces all data values for a key with the provided values and
   * version ID, or creates a new entry if the key doesn't currently exist.
   *
   * @param key the key associated with the data value (eg. SHA-256 hash)
   * @param data_values the data values to replace with
   * @param version_id the snapshot version ID for the dataset update
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult Replace(absl::string_view key,
                                     absl::Span<const DataValue> data_values,
                                     uint32_t version_id) noexcept;

  /**
   * @brief Replaces all data values for a key with the provided values, or
   * creates a new entry if the key doesn't currently exist.
   *
   * @param key the key associated with the data value (eg. SHA-256 hash)
   * @param data_values the internal data values to replace with
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult Replace(
      absl::string_view key,
      absl::Span<const DataValueInternal> data_values) noexcept;

  /**
   * @brief Finds all data values for the provided key.
   *
   * Returns a failure result if the key does not exist in the table.
   *
   * @param key the key associated with the data value(s) (eg. SHA-256 hash)
   * @param out a vector to be appended with the data values for the key
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult Find(absl::string_view key,
                                  std::vector<DataValue>& out) const noexcept;

  /**
   * @brief Finds all internal data values for the provided key.
   *
   * Returns a failure result if the key does not exist in the table.
   *
   * @param key the key associated with the data value(s) (eg. SHA-256 hash)
   * @param out a vector appended with the internal data values for the key
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult Find(
      absl::string_view key,
      std::vector<DataValueInternal>& out) const noexcept;

  /**
   * @brief Erases all data values for the key whose version does not
   * match the provided version.
   *
   * Returns a failure result if the key does not exist in the table.
   *
   * @param key the key associated with the data value(s) (eg. SHA-256 hash)
   * @param version_id_to_keep the version id for data records that will not be
   * erased
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult EraseUnmatchedVersions(
      absl::string_view key, uint32_t version_id_to_keep) noexcept;

  /**
   * @brief Sweeps all 4096 shards one by one, erasing entries whose version ID
   * does not match `version_id_to_keep` and compacting each shard's EntryArena
   * to reclaim dead slab space.
   *
   * @param version_id_to_keep the version id for data records to keep
   * @return the number of outdated keys removed across all shards
   */
  uint64_t RemoveUnmatchedVersionsAndCompact(
      uint32_t version_id_to_keep) noexcept;

  /**
   * @brief Flushes the calling thread's jemalloc tcache and purges unused
   * dirty/muzzy pages across all jemalloc arenas back to the OS.
   */
  static void PurgeUnusedMemory() noexcept;

  /**
   * @brief Erases all data values for the key.
   *
   * Returns a failure result if the key does not exist in the table.
   *
   * @param key the key associated with the data value(s) (eg. SHA-256 hash)
   * @return ExecutionResult the result of the operation
   */
  scp::core::ExecutionResult Erase(absl::string_view key) noexcept;

  /**
   * @brief Erases a specific data value under the provided key.
   *
   * Returns a failure result if the data value does not exist in the table
   * under the provided key.
   *
   * @deprecated Use Erase(key) instead.
   * @param key the key associated with the data value (eg. SHA-256 hash)
   * @param data_value_to_erase the data value to erase
   * @return ExecutionResult the result of the operation
   */
  ABSL_DEPRECATED("Use Erase(key) instead.")
  scp::core::ExecutionResult Erase(
      absl::string_view key, const DataValue& data_value_to_erase) noexcept;

  /** @brief Returns the total number of keys currently stored across shards. */
  size_t TotalEntryCount() const noexcept;

  /** @brief Returns total live entry bytes across all shard arenas. */
  size_t TotalLiveArenaBytes() const noexcept;

  /**
   * @brief Returns total allocated slab capacity in bytes across all shard
   * arenas (slabs grow from 4 KiB up to 128 KiB and trim to exact byte sizes on
   * compaction).
   */
  size_t TotalAllocatedArenaSlabBytes() const noexcept;

  /**
   * @brief Returns total hash index slot capacity across all shards (0 when not
   * in `DataTableStorageMode::kShardedArena`).
   */
  size_t TotalIndexCapacity() const noexcept;

  /**
   * @brief Computes the shard index (0..4095) for a 32-byte key using a seed
   * orthogonal to `ArenaKeyHash`.
   */
  static size_t GetShardIndex(absl::string_view key) noexcept;

  MarkedDataTableImpl::iterator Begin() noexcept;
  MarkedDataTableImpl::iterator End() noexcept;
  LegacyMarkedDataTableImpl::iterator LegacyBegin() noexcept;
  LegacyMarkedDataTableImpl::iterator LegacyEnd() noexcept;

 private:
  struct ArenaKeyHash {
    using is_transparent = void;
    const EntryArena* arena;

    size_t operator()(absl::string_view key) const noexcept {
      return absl::Hash<absl::string_view>{}(key);
    }

    size_t operator()(const ArenaIndexEntry& entry) const noexcept {
      return absl::Hash<absl::string_view>{}(
          arena->GetKeySlice(entry.encoded_offset));
    }
  };

  struct ArenaKeyEq {
    using is_transparent = void;
    const EntryArena* arena;

    bool operator()(const ArenaIndexEntry& lhs,
                    const ArenaIndexEntry& rhs) const noexcept {
      return arena->GetKeySlice(lhs.encoded_offset) ==
             arena->GetKeySlice(rhs.encoded_offset);
    }

    bool operator()(const ArenaIndexEntry& lhs,
                    absl::string_view rhs) const noexcept {
      return arena->GetKeySlice(lhs.encoded_offset) == rhs;
    }

    bool operator()(absl::string_view lhs,
                    const ArenaIndexEntry& rhs) const noexcept {
      return lhs == arena->GetKeySlice(rhs.encoded_offset);
    }
  };

  struct alignas(64) Shard {
    mutable absl::Mutex mutex;
    EntryArena arena ABSL_GUARDED_BY(mutex);
    absl::flat_hash_set<ArenaIndexEntry, ArenaKeyHash, ArenaKeyEq> index
        ABSL_GUARDED_BY(mutex){0, ArenaKeyHash{&arena}, ArenaKeyEq{&arena}};
  };

  using ShardIndexIterator =
      absl::flat_hash_set<ArenaIndexEntry, ArenaKeyHash, ArenaKeyEq>::iterator;

  static scp::core::ExecutionResult UpsertShardEntry(
      Shard& shard, ShardIndexIterator it, absl::string_view key,
      absl::string_view serialized, uint8_t version_id) noexcept
      ABSL_EXCLUSIVE_LOCKS_REQUIRED(shard.mutex);

  DataTableStorageMode storage_mode_ = DataTableStorageMode::kPackedTbb;
  std::unique_ptr<Shard[]> shards_;
  // Table used to store match data when storage_mode_ == kPackedTbb.
  MarkedDataTableImpl concurrent_map_;
  // Table used to store match data when storage_mode_ == kLegacyVector.
  LegacyMarkedDataTableImpl legacy_concurrent_map_;
};

}  // namespace google::confidential_match

#endif  // CC_CORE_DATA_TABLE_SRC_INTERNAL_MARKED_DATA_TABLE_STORAGE_H_
