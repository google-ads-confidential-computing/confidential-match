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
#include "google/protobuf/util/message_differencer.h"
#include "protos/core/data_value.pb.h"
#include "protos/core/data_value_internal.pb.h"

namespace google::confidential_match {
namespace {

using ::google::confidential_match::CompactAssociatedData;
using ::google::confidential_match::DataValue;
using ::google::confidential_match::DataValueInternal;
using ::google::confidential_match::KeyValue;
using ::google::confidential_match::PackedDataValueGroup;
using ::google::confidential_match::PiiType;
using ::google::protobuf::util::MessageDifferencer;
using ::google::scp::core::ExecutionResult;
using ::google::scp::core::FailureExecutionResult;
using ::google::scp::core::SuccessExecutionResult;

// Used to resize the vector when its capacity exceeds the number of held
// elements by the scaling factor.
constexpr int32_t kVectorDownscalingFactor = 2;

// Searches a vector of internal data values for a matching data value, and
// updates the matched entry with the provided version ID if a match is
// found.
// Returns true if a matched record was found, false otherwise.
bool UpdateVersionIdForMatchedRecord(
    std::vector<std::string>& internal_data_values,
    const DataValue& data_value_to_match, uint32_t new_version_id) {
  for (size_t i = 0; i < internal_data_values.size(); ++i) {
    DataValueInternal data_value_internal;
    data_value_internal.ParseFromString(internal_data_values[i]);

    if (!MessageDifferencer::Equals(data_value_internal.data_value(),
                                    data_value_to_match)) {
      continue;
    }

    // Found a matched record (there is at most one such record). Update
    // only if needed
    if (data_value_internal.version_id() == new_version_id) {
      return true;
    } else {
      data_value_internal.set_version_id(new_version_id);
      internal_data_values[i] = data_value_internal.SerializeAsString();
      return true;
    }
  }

  return false;
}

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
      compact.add_encrypted_gaia_id(kv.bytes_value());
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
  for (const std::string& gaia_id : compact.encrypted_gaia_id()) {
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

// Packs a group and its per-record version IDs into a PackedValueBuffer.
// When all records share the same version ID, record_version_ids is left empty
// (0 wire bytes) and the version is stored in PackedValueBuffer::version_id.
PackedValueBuffer PackWithRecordVersions(PackedDataValueGroup& group,
                                         absl::Span<const uint32_t> versions) {
  if (versions.empty()) {
    group.clear_record_version_ids();
    return SerializeGroupToBuffer(group, 0);
  }

  const uint32_t first_version = versions[0];
  bool all_same_version = true;
  for (uint32_t v : versions) {
    CHECK_LT(v, kMixedVersionId)
        << "Dataset version ID must be < " << static_cast<int>(kMixedVersionId)
        << " to fit in 8-bit ArenaIndexEntry::version_id.";
    if (v != first_version) {
      all_same_version = false;
    }
  }

  if (all_same_version) {
    group.clear_record_version_ids();
    return SerializeGroupToBuffer(group, first_version);
  }

  group.clear_record_version_ids();
  group.mutable_record_version_ids()->Reserve(versions.size());
  for (uint32_t v : versions) {
    group.add_record_version_ids(v);
  }
  return SerializeGroupToBuffer(group, kMixedVersionId);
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

// Extracts per-record version IDs for a parsed PackedDataValueGroup.
std::vector<uint32_t> ExtractRecordVersions(const PackedDataValueGroup& group,
                                            uint32_t ref_version_id) {
  std::vector<uint32_t> versions;
  versions.reserve(group.records_size());
  for (int i = 0; i < group.records_size(); ++i) {
    const uint32_t record_version = (i < group.record_version_ids_size())
                                        ? group.record_version_ids(i)
                                        : ref_version_id;
    versions.push_back(record_version);
  }
  return versions;
}

// Serializes a group and its per-record version IDs into a byte string and
// returns the 8-bit version tag to store in ArenaIndexEntry::version_id.
// When all records share the same version ID (< kMixedVersionId),
// record_version_ids is left empty (0 wire bytes).
uint8_t SerializeGroupWithRecordVersions(PackedDataValueGroup& group,
                                         absl::Span<const uint32_t> versions,
                                         std::string& out_serialized) {
  uint8_t ref_version_id = 0;
  if (versions.empty()) {
    group.clear_record_version_ids();
  } else {
    const uint32_t first_version = versions[0];
    bool all_same_version = true;
    for (uint32_t v : versions) {
      CHECK_LT(v, kMixedVersionId)
          << "Dataset version ID must be < "
          << static_cast<int>(kMixedVersionId)
          << " to fit in 8-bit ArenaIndexEntry::version_id.";
      if (v != first_version) {
        all_same_version = false;
      }
    }
    if (all_same_version) {
      group.clear_record_version_ids();
      ref_version_id = static_cast<uint8_t>(first_version);
    } else {
      group.clear_record_version_ids();
      group.mutable_record_version_ids()->Reserve(versions.size());
      for (uint32_t v : versions) {
        group.add_record_version_ids(v);
      }
      ref_version_id = kMixedVersionId;
    }
  }

  const size_t byte_size = group.ByteSizeLong();
  out_serialized.resize(byte_size);
  if (byte_size > 0) {
    group.SerializeWithCachedSizesToArray(
        reinterpret_cast<uint8_t*>(out_serialized.data()));
  }
  return ref_version_id;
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
                          : MarkedDataTableImpl()),
      legacy_concurrent_map_(
          storage_mode == DataTableStorageMode::kLegacyVector &&
                  expected_entry_count > 0
              ? LegacyMarkedDataTableImpl(expected_entry_count)
              : LegacyMarkedDataTableImpl()) {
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

ExecutionResult MarkedDataTableStorage::Insert(
    absl::string_view key,
    const DataValueInternal& data_value_internal) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      LegacyMarkedDataTableImpl::accessor write_accessor;
      bool is_new = legacy_concurrent_map_.insert(write_accessor, key_array);
      if (is_new) {
        write_accessor->second.push_back(
            data_value_internal.SerializeAsString());
        write_accessor.release();
        return SuccessExecutionResult();
      }
      bool found_existing_data_value = UpdateVersionIdForMatchedRecord(
          write_accessor->second, data_value_internal.data_value(),
          data_value_internal.version_id());
      if (found_existing_data_value) {
        write_accessor.release();
        return SuccessExecutionResult();
      }
      write_accessor->second.push_back(data_value_internal.SerializeAsString());
      write_accessor.release();
      return SuccessExecutionResult();
    }

    CompactAssociatedData compact_record =
        ToCompactAssociatedData(data_value_internal.data_value());
    MarkedDataTableImpl::accessor write_accessor;
    bool is_new = concurrent_map_.insert(write_accessor, key_array);
    if (is_new) {
      PackedDataValueGroup group;
      *group.add_records() = std::move(compact_record);
      const uint32_t version = data_value_internal.version_id();
      write_accessor->second = PackWithRecordVersions(group, {&version, 1});
      write_accessor.release();
      return SuccessExecutionResult();
    }

    PackedDataValueGroup group;
    ParseGroupFromBuffer(write_accessor->second, group);
    std::vector<uint32_t> versions =
        ExtractRecordVersions(group, write_accessor->second.version_id);

    for (int i = 0; i < group.records_size(); ++i) {
      if (MessageDifferencer::Equals(group.records(i), compact_record)) {
        if (versions[i] != data_value_internal.version_id()) {
          versions[i] = data_value_internal.version_id();
          write_accessor->second = PackWithRecordVersions(group, versions);
        }
        write_accessor.release();
        return SuccessExecutionResult();
      }
    }

    *group.add_records() = std::move(compact_record);
    versions.push_back(data_value_internal.version_id());
    write_accessor->second = PackWithRecordVersions(group, versions);
    write_accessor.release();
    return SuccessExecutionResult();
  }

  CompactAssociatedData compact_record =
      ToCompactAssociatedData(data_value_internal.data_value());

  Shard& shard = shards_[GetShardIndex(key)];

  absl::MutexLock lock(&shard.mutex);
  auto it = shard.index.find(key);
  if (it == shard.index.end()) {
    PackedDataValueGroup group;
    *group.add_records() = std::move(compact_record);
    std::string serialized;
    const uint32_t version = data_value_internal.version_id();
    const uint8_t ref_version_id =
        SerializeGroupWithRecordVersions(group, {&version, 1}, serialized);
    return UpsertShardEntry(shard, it, key, serialized, ref_version_id);
  }

  PackedDataValueGroup group;
  ParseGroupFromSlice(
      shard.arena.GetPayloadSlice(it->encoded_offset,
                                  static_cast<uint16_t>(it->payload_size)),
      group);
  std::vector<uint32_t> versions =
      ExtractRecordVersions(group, static_cast<uint8_t>(it->version_id));

  // If a matching data value is present in the table, update its version ID.
  for (int i = 0; i < group.records_size(); ++i) {
    if (MessageDifferencer::Equals(group.records(i), compact_record)) {
      if (versions[i] != data_value_internal.version_id()) {
        versions[i] = data_value_internal.version_id();
        std::string serialized;
        const uint8_t ref_version_id =
            SerializeGroupWithRecordVersions(group, versions, serialized);
        return UpsertShardEntry(shard, it, key, serialized, ref_version_id);
      }
      return SuccessExecutionResult();
    }
  }

  // Data entry wasn't found, append it.
  *group.add_records() = std::move(compact_record);
  versions.push_back(data_value_internal.version_id());
  std::string serialized;
  const uint8_t ref_version_id =
      SerializeGroupWithRecordVersions(group, versions, serialized);
  return UpsertShardEntry(shard, it, key, serialized, ref_version_id);
}

ExecutionResult MarkedDataTableStorage::Replace(
    absl::string_view key, absl::Span<const DataValue> data_values,
    uint32_t version_id) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE);
  }
  CHECK_LT(version_id, kMixedVersionId)
      << "Dataset version ID must be < " << static_cast<int>(kMixedVersionId)
      << " to fit in 8-bit ArenaIndexEntry::version_id.";

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      std::vector<std::string> new_data_values;
      new_data_values.reserve(data_values.size());
      for (const DataValue& data_value : data_values) {
        DataValueInternal data_value_internal;
        *data_value_internal.mutable_data_value() = data_value;
        data_value_internal.set_version_id(version_id);
        new_data_values.push_back(data_value_internal.SerializeAsString());
      }
      LegacyMarkedDataTableImpl::accessor write_accessor;
      legacy_concurrent_map_.insert(write_accessor, key_array);
      write_accessor->second = std::move(new_data_values);
      write_accessor.release();
      return SuccessExecutionResult();
    }

    PackedDataValueGroup group;
    group.mutable_records()->Reserve(data_values.size());
    for (const DataValue& data_value : data_values) {
      *group.add_records() = ToCompactAssociatedData(data_value);
    }
    PackedValueBuffer new_buffer = SerializeGroupToBuffer(group, version_id);

    MarkedDataTableImpl::accessor write_accessor;
    concurrent_map_.insert(write_accessor, key_array);
    write_accessor->second = std::move(new_buffer);
    write_accessor.release();
    return SuccessExecutionResult();
  }

  PackedDataValueGroup group;
  group.mutable_records()->Reserve(data_values.size());
  for (const DataValue& data_value : data_values) {
    *group.add_records() = ToCompactAssociatedData(data_value);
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
    absl::string_view key,
    absl::Span<const DataValueInternal> data_values) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      std::vector<std::string> new_data_values;
      new_data_values.reserve(data_values.size());
      for (const auto& data_value_internal : data_values) {
        new_data_values.push_back(data_value_internal.SerializeAsString());
      }
      LegacyMarkedDataTableImpl::accessor write_accessor;
      legacy_concurrent_map_.insert(write_accessor, key_array);
      write_accessor->second = std::move(new_data_values);
      write_accessor.release();
      return SuccessExecutionResult();
    }

    PackedDataValueGroup group;
    group.mutable_records()->Reserve(data_values.size());
    std::vector<uint32_t> versions;
    versions.reserve(data_values.size());
    for (const auto& data_value_internal : data_values) {
      *group.add_records() =
          ToCompactAssociatedData(data_value_internal.data_value());
      versions.push_back(data_value_internal.version_id());
    }
    PackedValueBuffer new_buffer = PackWithRecordVersions(group, versions);

    MarkedDataTableImpl::accessor write_accessor;
    concurrent_map_.insert(write_accessor, key_array);
    write_accessor->second = std::move(new_buffer);
    write_accessor.release();
    return SuccessExecutionResult();
  }

  PackedDataValueGroup group;
  group.mutable_records()->Reserve(data_values.size());
  std::vector<uint32_t> versions;
  versions.reserve(data_values.size());
  for (const auto& data_value_internal : data_values) {
    *group.add_records() =
        ToCompactAssociatedData(data_value_internal.data_value());
    versions.push_back(data_value_internal.version_id());
  }
  std::string serialized;
  const uint8_t ref_version_id =
      SerializeGroupWithRecordVersions(group, versions, serialized);
  if (serialized.size() > std::numeric_limits<uint16_t>::max()) {
    return FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED);
  }

  Shard& shard = shards_[GetShardIndex(key)];
  absl::MutexLock lock(&shard.mutex);
  return UpsertShardEntry(shard, shard.index.find(key), key, serialized,
                          ref_version_id);
}

ExecutionResult MarkedDataTableStorage::Find(
    absl::string_view key, std::vector<DataValue>& out) const noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      LegacyMarkedDataTableImpl::const_accessor read_accessor;
      if (!legacy_concurrent_map_.find(read_accessor, key_array)) {
        read_accessor.release();
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      out.reserve(read_accessor->second.size());
      for (const std::string& data_value_str : read_accessor->second) {
        DataValueInternal data_value_internal;
        data_value_internal.ParseFromString(data_value_str);
        out.push_back(data_value_internal.data_value());
      }
      read_accessor.release();
      return SuccessExecutionResult();
    }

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

ExecutionResult MarkedDataTableStorage::Find(
    absl::string_view key, std::vector<DataValueInternal>& out) const noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      LegacyMarkedDataTableImpl::const_accessor read_accessor;
      if (!legacy_concurrent_map_.find(read_accessor, key_array)) {
        read_accessor.release();
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      out.reserve(read_accessor->second.size());
      for (const std::string& data_value_str : read_accessor->second) {
        DataValueInternal data_value_internal;
        data_value_internal.ParseFromString(data_value_str);
        out.push_back(std::move(data_value_internal));
      }
      read_accessor.release();
      return SuccessExecutionResult();
    }

    MarkedDataTableImpl::const_accessor read_accessor;
    if (!concurrent_map_.find(read_accessor, key_array)) {
      read_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    PackedDataValueGroup group;
    ParseGroupFromBuffer(read_accessor->second, group);
    const uint32_t buffer_version_id = read_accessor->second.version_id;
    read_accessor.release();

    out.reserve(out.size() + group.records_size());
    for (int i = 0; i < group.records_size(); ++i) {
      DataValueInternal data_value_internal;
      *data_value_internal.mutable_data_value() =
          FromCompactAssociatedData(group.records(i));
      const uint32_t record_version = (i < group.record_version_ids_size())
                                          ? group.record_version_ids(i)
                                          : buffer_version_id;
      data_value_internal.set_version_id(record_version);
      out.push_back(std::move(data_value_internal));
    }
    return SuccessExecutionResult();
  }

  const Shard& shard = shards_[GetShardIndex(key)];

  PackedDataValueGroup group;
  uint8_t ref_version_id = 0;
  {
    absl::ReaderMutexLock lock(&shard.mutex);
    auto it = shard.index.find(key);
    if (it == shard.index.end()) {
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }
    ref_version_id = static_cast<uint8_t>(it->version_id);
    absl::string_view slice = shard.arena.GetPayloadSlice(
        it->encoded_offset, static_cast<uint16_t>(it->payload_size));
    ParseGroupFromSlice(slice, group);
  }

  out.reserve(out.size() + group.records_size());
  for (int i = 0; i < group.records_size(); ++i) {
    DataValueInternal data_value_internal;
    *data_value_internal.mutable_data_value() =
        FromCompactAssociatedData(group.records(i));
    const uint32_t record_version = (i < group.record_version_ids_size())
                                        ? group.record_version_ids(i)
                                        : static_cast<uint32_t>(ref_version_id);
    data_value_internal.set_version_id(record_version);
    out.push_back(std::move(data_value_internal));
  }

  return SuccessExecutionResult();
}

ExecutionResult MarkedDataTableStorage::EraseUnmatchedVersions(
    absl::string_view key, uint32_t version_id_to_keep) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      LegacyMarkedDataTableImpl::accessor write_accessor;
      if (!legacy_concurrent_map_.find(write_accessor, key_array)) {
        write_accessor.release();
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      std::vector<std::string> filtered_data_values;
      filtered_data_values.reserve(write_accessor->second.size());
      for (const std::string& serialized : write_accessor->second) {
        DataValueInternal data_value_internal;
        data_value_internal.ParseFromString(serialized);
        if (data_value_internal.version_id() == version_id_to_keep) {
          filtered_data_values.push_back(serialized);
        }
      }
      if (!filtered_data_values.empty()) {
        filtered_data_values.shrink_to_fit();
        write_accessor->second = std::move(filtered_data_values);
      } else {
        legacy_concurrent_map_.erase(write_accessor);
      }
      write_accessor.release();
      return SuccessExecutionResult();
    }

    MarkedDataTableImpl::accessor write_accessor;
    if (!concurrent_map_.find(write_accessor, key_array)) {
      write_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    if (write_accessor->second.version_id != kMixedVersionId) {
      if (write_accessor->second.version_id != version_id_to_keep) {
        concurrent_map_.erase(write_accessor);
      }
      write_accessor.release();
      return SuccessExecutionResult();
    }

    PackedDataValueGroup group;
    ParseGroupFromBuffer(write_accessor->second, group);
    PackedDataValueGroup filtered_group;
    std::vector<uint32_t> filtered_versions;
    for (int i = 0; i < group.records_size(); ++i) {
      const uint32_t record_version = (i < group.record_version_ids_size())
                                          ? group.record_version_ids(i)
                                          : write_accessor->second.version_id;
      if (record_version == version_id_to_keep) {
        *filtered_group.add_records() = std::move(*group.mutable_records(i));
        filtered_versions.push_back(record_version);
      }
    }

    if (filtered_group.records_size() != 0) {
      write_accessor->second =
          PackWithRecordVersions(filtered_group, filtered_versions);
    } else {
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

  const uint8_t current_version = static_cast<uint8_t>(it->version_id);
  if (current_version != kMixedVersionId) {
    if (current_version != version_id_to_keep) {
      shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
      shard.index.erase(it);
    }
    return SuccessExecutionResult();
  }

  PackedDataValueGroup group;
  ParseGroupFromSlice(
      shard.arena.GetPayloadSlice(it->encoded_offset,
                                  static_cast<uint16_t>(it->payload_size)),
      group);
  PackedDataValueGroup filtered_group;
  std::vector<uint32_t> filtered_versions;
  for (int i = 0; i < group.records_size(); ++i) {
    const uint32_t record_version =
        (i < group.record_version_ids_size())
            ? group.record_version_ids(i)
            : static_cast<uint32_t>(current_version);
    if (record_version == version_id_to_keep) {
      *filtered_group.add_records() = std::move(*group.mutable_records(i));
      filtered_versions.push_back(record_version);
    }
  }

  if (filtered_group.records_size() == 0) {
    shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
    shard.index.erase(it);
    return SuccessExecutionResult();
  }

  std::string serialized;
  const uint8_t ref_version_id = SerializeGroupWithRecordVersions(
      filtered_group, filtered_versions, serialized);
  return UpsertShardEntry(shard, it, key, serialized, ref_version_id);
}

uint64_t MarkedDataTableStorage::RemoveUnmatchedVersionsAndCompact(
    uint32_t version_id_to_keep) noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return 0;
  }
  CHECK_LT(version_id_to_keep, kMixedVersionId)
      << "Dataset version ID must be < " << static_cast<int>(kMixedVersionId)
      << " to fit in 8-bit ArenaIndexEntry::version_id.";
  constexpr size_t kPurgeJemallocEveryNShards = 64;
  uint64_t num_removed = 0;
  size_t shards_with_freed_slabs = 0;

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
          const uint8_t current_version = static_cast<uint8_t>(it->version_id);
          if (current_version != kMixedVersionId) {
            if (current_version != version_id_to_keep) {
              shard.arena.RecordDeadEntry(
                  static_cast<uint16_t>(it->payload_size));
              shard.index.erase(it++);
              entries_erased = true;
              ++num_removed;
            } else {
              ++it;
            }
            continue;
          }

          // Mixed-version entry (created by deprecated single-row Insert()).
          PackedDataValueGroup group;
          ParseGroupFromSlice(
              shard.arena.GetPayloadSlice(
                  it->encoded_offset, static_cast<uint16_t>(it->payload_size)),
              group);
          PackedDataValueGroup filtered_group;
          std::vector<uint32_t> filtered_versions;
          for (int r = 0; r < group.records_size(); ++r) {
            const uint32_t record_version =
                (r < group.record_version_ids_size())
                    ? group.record_version_ids(r)
                    : static_cast<uint32_t>(current_version);
            if (record_version == version_id_to_keep) {
              *filtered_group.add_records() =
                  std::move(*group.mutable_records(r));
              filtered_versions.push_back(record_version);
            }
          }

          if (filtered_group.records_size() == 0) {
            shard.arena.RecordDeadEntry(
                static_cast<uint16_t>(it->payload_size));
            shard.index.erase(it++);
            entries_erased = true;
            ++num_removed;
          } else {
            const bool records_removed =
                filtered_group.records_size() < group.records_size();
            std::string serialized;
            const uint8_t ref_version_id = SerializeGroupWithRecordVersions(
                filtered_group, filtered_versions, serialized);
            if (!UpsertShardEntry(shard, it,
                                  shard.arena.GetKeySlice(it->encoded_offset),
                                  serialized, ref_version_id)
                     .Successful()) {
              shard.arena.RecordDeadEntry(
                  static_cast<uint16_t>(it->payload_size));
              shard.index.erase(it++);
              entries_erased = true;
              ++num_removed;
              continue;
            }
            if (records_removed) {
              ++num_removed;
            }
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

ExecutionResult MarkedDataTableStorage::Erase(absl::string_view key) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());
    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      if (!legacy_concurrent_map_.erase(key_array)) {
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      return SuccessExecutionResult();
    }
    if (!concurrent_map_.erase(key_array)) {
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }
    return SuccessExecutionResult();
  }

  Shard& shard = shards_[GetShardIndex(key)];

  absl::MutexLock lock(&shard.mutex);
  auto it = shard.index.find(key);
  if (it == shard.index.end()) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }
  shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
  shard.index.erase(it);
  return SuccessExecutionResult();
}

ExecutionResult MarkedDataTableStorage::Erase(
    absl::string_view key, const DataValue& data_value_to_erase) noexcept {
  if (key.size() != kMarkedDataTableKeyLength) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    std::array<char, kMarkedDataTableKeyLength> key_array;
    std::copy(key.begin(), key.end(), key_array.data());

    if (storage_mode_ == DataTableStorageMode::kLegacyVector) {
      LegacyMarkedDataTableImpl::accessor write_accessor;
      if (!legacy_concurrent_map_.find(write_accessor, key_array)) {
        write_accessor.release();
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      bool found = false;
      auto iter = write_accessor->second.begin();
      while (iter != write_accessor->second.end()) {
        DataValueInternal data_value;
        data_value.ParseFromString(*iter);
        if (MessageDifferencer::Equals(data_value.data_value(),
                                       data_value_to_erase)) {
          found = true;
          write_accessor->second.erase(iter);
          break;
        }
        ++iter;
      }
      if (!found) {
        write_accessor.release();
        return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
      }
      if (write_accessor->second.empty()) {
        legacy_concurrent_map_.erase(write_accessor);
      } else if (write_accessor->second.size() * kVectorDownscalingFactor <
                 write_accessor->second.capacity()) {
        write_accessor->second.shrink_to_fit();
      }
      write_accessor.release();
      return SuccessExecutionResult();
    }

    MarkedDataTableImpl::accessor write_accessor;
    if (!concurrent_map_.find(write_accessor, key_array)) {
      write_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    CompactAssociatedData target_record =
        ToCompactAssociatedData(data_value_to_erase);
    PackedDataValueGroup group;
    ParseGroupFromBuffer(write_accessor->second, group);
    std::vector<uint32_t> versions =
        ExtractRecordVersions(group, write_accessor->second.version_id);

    bool found = false;
    PackedDataValueGroup updated_group;
    std::vector<uint32_t> updated_versions;
    for (int i = 0; i < group.records_size(); ++i) {
      if (!found &&
          MessageDifferencer::Equals(group.records(i), target_record)) {
        found = true;
        continue;
      }
      *updated_group.add_records() = std::move(*group.mutable_records(i));
      updated_versions.push_back(versions[i]);
    }

    if (!found) {
      write_accessor.release();
      return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
    }

    if (updated_group.records_size() == 0) {
      concurrent_map_.erase(write_accessor);
    } else {
      write_accessor->second =
          PackWithRecordVersions(updated_group, updated_versions);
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

  CompactAssociatedData target_record =
      ToCompactAssociatedData(data_value_to_erase);

  PackedDataValueGroup group;
  ParseGroupFromSlice(
      shard.arena.GetPayloadSlice(it->encoded_offset,
                                  static_cast<uint16_t>(it->payload_size)),
      group);
  std::vector<uint32_t> versions =
      ExtractRecordVersions(group, static_cast<uint8_t>(it->version_id));

  bool found = false;
  PackedDataValueGroup updated_group;
  std::vector<uint32_t> updated_versions;
  for (int i = 0; i < group.records_size(); ++i) {
    if (!found && MessageDifferencer::Equals(group.records(i), target_record)) {
      found = true;
      continue;
    }
    *updated_group.add_records() = std::move(*group.mutable_records(i));
    updated_versions.push_back(versions[i]);
  }

  if (!found) {
    return FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST);
  }

  if (updated_group.records_size() == 0) {
    shard.arena.RecordDeadEntry(static_cast<uint16_t>(it->payload_size));
    shard.index.erase(it);
    return SuccessExecutionResult();
  }

  std::string serialized;
  const uint8_t ref_version_id = SerializeGroupWithRecordVersions(
      updated_group, updated_versions, serialized);
  return UpsertShardEntry(shard, it, key, serialized, ref_version_id);
}

size_t MarkedDataTableStorage::TotalEntryCount() const noexcept {
  if (storage_mode_ != DataTableStorageMode::kShardedArena) {
    return storage_mode_ == DataTableStorageMode::kPackedTbb
               ? concurrent_map_.size()
               : legacy_concurrent_map_.size();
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

MarkedDataTableStorage::LegacyMarkedDataTableImpl::iterator
MarkedDataTableStorage::LegacyBegin() noexcept {
  return legacy_concurrent_map_.begin();
}

MarkedDataTableStorage::LegacyMarkedDataTableImpl::iterator
MarkedDataTableStorage::LegacyEnd() noexcept {
  return legacy_concurrent_map_.end();
}

}  // namespace google::confidential_match
