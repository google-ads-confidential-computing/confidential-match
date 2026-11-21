/*
 * Copyright 2026 Google LLC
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

#ifndef CC_CORE_DATA_TABLE_SRC_DATA_TABLE_STORAGE_MODE_H_
#define CC_CORE_DATA_TABLE_SRC_DATA_TABLE_STORAGE_MODE_H_

namespace google::confidential_match {

// Storage backend mode for MarkedDataTable and MarkedDataTableStorage.
enum class DataTableStorageMode {
  // Legacy OneTBB concurrent_hash_map<KeyArray, std::vector<std::string>>.
  kLegacyVector,
  // OneTBB concurrent_hash_map<KeyArray, PackedValueBuffer>.
  kPackedTbb,
  // 4096-shard absl::flat_hash_set<ArenaIndexEntry> + EntryArena.
  kShardedArena,
};

}  // namespace google::confidential_match

#endif  // CC_CORE_DATA_TABLE_SRC_DATA_TABLE_STORAGE_MODE_H_
