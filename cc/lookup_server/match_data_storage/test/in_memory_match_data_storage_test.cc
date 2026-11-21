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

#include "cc/lookup_server/match_data_storage/src/in_memory_match_data_storage.h"

#include <memory>
#include <string>
#include <vector>

#include "cc/core/data_table/src/data_table_storage_mode.h"
#include "cc/core/interface/type_def.h"
#include "cc/core/test/utils/proto_test_utils.h"
#include "cc/lookup_server/match_data_storage/mock/fake_match_data_storage.h"
#include "cc/lookup_server/match_data_storage/mock/mock_match_data_storage.h"
#include "cc/lookup_server/match_data_storage/src/error_codes.h"
#include "cc/lookup_server/scheme_validator/src/error_codes.h"
#include "cc/public/core/interface/execution_result.h"
#include "cc/public/core/test/interface/execution_result_matchers.h"
#include "gmock/gmock.h"
#include "google/protobuf/util/message_differencer.h"
#include "gtest/gtest.h"
#include "protos/lookup_server/backend/data_export_info.pb.h"
#include "protos/lookup_server/backend/match_data_row.pb.h"

namespace google::confidential_match::lookup_server {

using ::google::confidential_match::lookup_server::proto_backend::
    DataExportInfo;
using ::google::confidential_match::lookup_server::proto_backend::MatchDataRow;
using ::google::protobuf::util::MessageDifferencer;
using ::google::scp::core::BytesBuffer;
using ::google::scp::core::ExecutionResult;
using ::google::scp::core::ExecutionResultOr;
using ::google::scp::core::FailureExecutionResult;
using ::google::scp::core::SuccessExecutionResult;
using ::google::scp::core::test::EqualsProto;
using ::google::scp::core::test::ResultIs;
using ::testing::ElementsAre;
using ::testing::IsEmpty;
using ::testing::UnorderedElementsAre;

// Sample base-64 hash key with length 32 after decoding
constexpr absl::string_view kHashKey =
    "ZXhhbXBsZS1oYXNoLXN0cmluZy1vZi1sZW5ndGgtMzI=";
constexpr absl::string_view kHashKey2 =
    "YW5vdGhlci1oYXNoLXN0cmluZy1vZi1sZW5ndGgtMzI=";
constexpr absl::string_view kHashKeyInvalidLength = "dGVzdA==";
constexpr absl::string_view kValidShardingSchemeType = "jch";

class InMemoryMatchDataStorageTest
    : public testing::Test,
      public testing::WithParamInterface<DataTableStorageMode> {
 protected:
  InMemoryMatchDataStorageTest() {
    match_data_storage_ = std::make_unique<InMemoryMatchDataStorage>(
        /*expected_entry_count=*/0,
        /*storage_mode=*/GetParam());
  }

  void SetUp() override { EXPECT_SUCCESS(match_data_storage_->Init()); }

  std::unique_ptr<MatchDataStorageInterface> match_data_storage_;
};

INSTANTIATE_TEST_SUITE_P(InMemoryMatchDataStorageTests,
                         InMemoryMatchDataStorageTest,
                         testing::Values(DataTableStorageMode::kLegacyVector,
                                         DataTableStorageMode::kPackedTbb,
                                         DataTableStorageMode::kShardedArena));

TEST_P(InMemoryMatchDataStorageTest, StartStop) {
  InMemoryMatchDataStorage match_data_storage(
      /*expected_entry_count=*/0,
      /*storage_mode=*/GetParam());
  EXPECT_SUCCESS(match_data_storage.Init());
  EXPECT_SUCCESS(match_data_storage.Run());
  EXPECT_SUCCESS(match_data_storage.Stop());
}

TEST_P(InMemoryMatchDataStorageTest, InsertSingleReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Insert(row);

  EXPECT_SUCCESS(result);
}

TEST_P(InMemoryMatchDataStorageTest, InsertMultipleReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  MatchDataRow row2;
  row2.CopyFrom(row);
  row2.mutable_associated_data(1)->set_bytes_value("2");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Insert(row);
  ExecutionResult result2 = match_data_storage_->Insert(row2);

  EXPECT_SUCCESS(result);
  EXPECT_SUCCESS(result2);
}

TEST_P(InMemoryMatchDataStorageTest, InsertDuplicateReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Insert(row);
  ExecutionResult result2 = match_data_storage_->Insert(row);

  EXPECT_SUCCESS(result);
  EXPECT_SUCCESS(result2);
}

TEST_P(InMemoryMatchDataStorageTest, InsertHashKeyInvalidLengthReturnsError) {
  MatchDataRow row;
  *row.mutable_key() = kHashKeyInvalidLength;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Insert(row);

  EXPECT_THAT(
      result,
      ResultIs(FailureExecutionResult(MATCH_DATA_STORAGE_INVALID_KEY_ERROR)));
}

TEST_P(InMemoryMatchDataStorageTest, ReplaceNonexistentRowReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  MatchDataRow row2;
  row2.CopyFrom(row);
  row2.mutable_associated_data(1)->set_bytes_value("2");
  std::vector<MatchDataRow> rows = {row, row2};
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Replace(kHashKey, rows);

  EXPECT_SUCCESS(result);
  ExecutionResultOr<std::vector<MatchDataRow>> get_result_or =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(get_result_or);
  EXPECT_THAT(*get_result_or,
              UnorderedElementsAre(EqualsProto(row), EqualsProto(row2)));
}

TEST_P(InMemoryMatchDataStorageTest, ReplaceExistingRowReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  EXPECT_SUCCESS(match_data_storage_->Insert(row));
  MatchDataRow row2;
  row2.CopyFrom(row);
  row2.mutable_associated_data(1)->set_bytes_value("2");
  std::vector<MatchDataRow> rows = {row2};

  ExecutionResult result = match_data_storage_->Replace(kHashKey, rows);

  EXPECT_SUCCESS(result);
  ExecutionResultOr<std::vector<MatchDataRow>> get_result_or =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(get_result_or);
  EXPECT_THAT(*get_result_or, ElementsAre(EqualsProto(row2)));
}

TEST_P(InMemoryMatchDataStorageTest, ReplaceWithoutStartUpdateReturnsError) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  std::vector<MatchDataRow> rows = {row};

  ExecutionResult result = match_data_storage_->Replace(kHashKey, rows);

  EXPECT_THAT(
      result,
      ResultIs(FailureExecutionResult(MATCH_DATA_STORAGE_REPLACE_ERROR)));
}

TEST_P(InMemoryMatchDataStorageTest, ReplaceWithInvalidKeyReturnsError) {
  MatchDataRow row;
  *row.mutable_key() = kHashKeyInvalidLength;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  std::vector<MatchDataRow> rows = {row};

  ExecutionResult result =
      match_data_storage_->Replace(kHashKeyInvalidLength, rows);

  EXPECT_THAT(
      result,
      ResultIs(FailureExecutionResult(MATCH_DATA_STORAGE_INVALID_KEY_ERROR)));
}

TEST_P(InMemoryMatchDataStorageTest, ReplaceWithMismatchedKeyReturnsError) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  std::vector<MatchDataRow> rows = {row};

  ExecutionResult result = match_data_storage_->Replace(kHashKey2, rows);

  EXPECT_THAT(result, ResultIs(FailureExecutionResult(
                          MATCH_DATA_STORAGE_REPLACE_KEY_MISMATCH)));
}

TEST_P(InMemoryMatchDataStorageTest, GetNonexistentEntryReturnsNoMatches) {
  ExecutionResultOr<std::vector<MatchDataRow>> result_or =
      match_data_storage_->Get("nonexistent");
  EXPECT_SUCCESS(result_or);
  EXPECT_THAT(*result_or, IsEmpty());
}

TEST_P(InMemoryMatchDataStorageTest, GetNonBase64EncodedEntryReturnsNoMatches) {
  ExecutionResultOr<std::vector<MatchDataRow>> result_or =
      match_data_storage_->Get("Not base-64 encoded.");
  EXPECT_SUCCESS(result_or);
  EXPECT_THAT(*result_or, IsEmpty());
}

TEST_P(InMemoryMatchDataStorageTest, GetSingleEntryReturnsMatch) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  EXPECT_SUCCESS(match_data_storage_->Insert(row));
  EXPECT_SUCCESS(match_data_storage_->FinalizeUpdate());

  ExecutionResultOr<std::vector<MatchDataRow>> result_or =
      match_data_storage_->Get(kHashKey);

  EXPECT_SUCCESS(result_or);
  EXPECT_THAT(*result_or, ElementsAre(EqualsProto(row)));
}

TEST_P(InMemoryMatchDataStorageTest, GetMultipleEntriesReturnsMatches) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  EXPECT_SUCCESS(match_data_storage_->Insert(row));
  EXPECT_SUCCESS(match_data_storage_->FinalizeUpdate());
  MatchDataRow row2;
  row2.CopyFrom(row);
  row2.mutable_associated_data(1)->set_bytes_value("2");
  DataExportInfo data_export_info2;
  data_export_info2.set_data_export_id("dataset_id2");
  *data_export_info2.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info2.mutable_sharding_scheme()->set_num_shards(2);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info2));
  EXPECT_SUCCESS(match_data_storage_->Insert(row2));

  ExecutionResultOr<std::vector<MatchDataRow>> result_or =
      match_data_storage_->Get(kHashKey);

  EXPECT_SUCCESS(result_or);
  EXPECT_THAT(*result_or,
              UnorderedElementsAre(EqualsProto(row), EqualsProto(row2)));
}

TEST_P(InMemoryMatchDataStorageTest, GetCanceledUpdateReturnsMatch) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  EXPECT_SUCCESS(match_data_storage_->Insert(row));
  EXPECT_SUCCESS(match_data_storage_->FinalizeUpdate());
  MatchDataRow row2;
  *row2.mutable_key() = kHashKey;
  *row2.add_associated_data()->mutable_key() = "pii_type";
  *row2.mutable_associated_data(0)->mutable_string_value() = "E";
  *row2.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row2.mutable_associated_data(1)->set_bytes_value("2");
  DataExportInfo data_export_info2;
  data_export_info2.set_data_export_id("dataset_id2");
  *data_export_info2.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info2.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info2));
  EXPECT_SUCCESS(match_data_storage_->Insert(row2));
  EXPECT_SUCCESS(match_data_storage_->CancelUpdate());

  ExecutionResultOr<std::vector<MatchDataRow>> result_or =
      match_data_storage_->Get(kHashKey);

  EXPECT_SUCCESS(result_or);
  EXPECT_THAT(*result_or,
              UnorderedElementsAre(EqualsProto(row), EqualsProto(row2)));
}

TEST_P(InMemoryMatchDataStorageTest, RemoveNonexistentReturnsSuccess) {
  MatchDataRow row;
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  ExecutionResult result = match_data_storage_->Remove(row);

  EXPECT_SUCCESS(result);
}

TEST_P(InMemoryMatchDataStorageTest, RemoveExistingEntryReturnsSuccess) {
  MatchDataRow row;
  *row.mutable_key() = kHashKey;
  *row.add_associated_data()->mutable_key() = "pii_type";
  *row.mutable_associated_data(0)->mutable_string_value() = "E";
  *row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  row.mutable_associated_data(1)->set_bytes_value("1");
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));
  EXPECT_SUCCESS(match_data_storage_->Insert(row));
  MatchDataRow row_to_remove;
  row_to_remove.CopyFrom(row);
  row_to_remove.mutable_associated_data(1)->set_bytes_value("2");
  EXPECT_SUCCESS(match_data_storage_->Insert(row_to_remove));

  ExecutionResult result = match_data_storage_->Remove(row_to_remove);

  EXPECT_SUCCESS(result);
  ExecutionResultOr<std::vector<MatchDataRow>> remaining =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(remaining.result());
  EXPECT_THAT(*remaining, ElementsAre(EqualsProto(row)));
}

TEST_P(InMemoryMatchDataStorageTest, StartUpdateReturnsSuccess) {
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);

  ExecutionResult result = match_data_storage_->StartUpdate(data_export_info);

  EXPECT_SUCCESS(result);
}

TEST_P(InMemoryMatchDataStorageTest, StartUpdateWithInvalidSchemeReturnsError) {
  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  data_export_info.mutable_sharding_scheme()->set_type("invalid_scheme");
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  ExecutionResult result = match_data_storage_->StartUpdate(data_export_info);

  EXPECT_THAT(result, ResultIs(FailureExecutionResult(
                          SCHEME_VALIDATOR_UNSUPPORTED_SCHEME_TYPE)));
}

TEST_P(InMemoryMatchDataStorageTest,
       FinalizeUpdateWithoutStartingUpdateReturnsError) {
  ExecutionResult result = match_data_storage_->FinalizeUpdate();
  EXPECT_THAT(result, ResultIs(FailureExecutionResult(
                          SCHEME_VALIDATOR_PENDING_SCHEME_NOT_SET)));
}

TEST_P(InMemoryMatchDataStorageTest,
       ReplaceWithOversizedValueSkipsEntryAndReturnsSuccess) {
  MatchDataRow valid_row;
  *valid_row.mutable_key() = kHashKey;
  *valid_row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  valid_row.mutable_associated_data(0)->set_bytes_value("valid_gaia");

  MatchDataRow oversized_row;
  *oversized_row.mutable_key() = kHashKey;
  *oversized_row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  oversized_row.mutable_associated_data(0)->set_bytes_value(
      std::string(66000, 'X'));

  DataExportInfo dataset_1;
  dataset_1.set_data_export_id("dataset_id_1");
  *dataset_1.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  dataset_1.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(dataset_1));
  EXPECT_SUCCESS(match_data_storage_->Replace(kHashKey, {valid_row}));
  EXPECT_SUCCESS(match_data_storage_->FinalizeUpdate());

  // On a canceled refresh, skipping an oversized replacement must keep the
  // previous dataset's live entry intact both mid-stream and after cancel.
  DataExportInfo dataset_2;
  dataset_2.set_data_export_id("dataset_id_2");
  *dataset_2.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  dataset_2.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(dataset_2));
  EXPECT_SUCCESS(match_data_storage_->Replace(kHashKey, {oversized_row}));

  ExecutionResultOr<std::vector<MatchDataRow>> during_refresh =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(during_refresh);
  if (GetParam() == DataTableStorageMode::kShardedArena) {
    EXPECT_THAT(*during_refresh, ElementsAre(EqualsProto(valid_row)));
  } else {
    EXPECT_THAT(*during_refresh, ElementsAre(EqualsProto(oversized_row)));
  }

  EXPECT_SUCCESS(match_data_storage_->CancelUpdate());
  ExecutionResultOr<std::vector<MatchDataRow>> after_cancel =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(after_cancel);
  if (GetParam() == DataTableStorageMode::kShardedArena) {
    EXPECT_THAT(*after_cancel, ElementsAre(EqualsProto(valid_row)));
  } else {
    EXPECT_THAT(*after_cancel, ElementsAre(EqualsProto(oversized_row)));
  }

  // On a finalized refresh, the previous dataset's entry is evicted because its
  // version ID does not match the newly finalized dataset.
  DataExportInfo dataset_3;
  dataset_3.set_data_export_id("dataset_id_3");
  *dataset_3.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  dataset_3.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(dataset_3));
  EXPECT_SUCCESS(match_data_storage_->Replace(kHashKey, {oversized_row}));
  EXPECT_SUCCESS(match_data_storage_->FinalizeUpdate());

  ExecutionResultOr<std::vector<MatchDataRow>> after_finalize =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(after_finalize);
  if (GetParam() == DataTableStorageMode::kShardedArena) {
    EXPECT_THAT(*after_finalize, IsEmpty());
  } else {
    EXPECT_THAT(*after_finalize, ElementsAre(EqualsProto(oversized_row)));
  }
}

TEST_P(InMemoryMatchDataStorageTest,
       InsertWithOversizedValueSkipsEntryAndReturnsSuccess) {
  MatchDataRow oversized_row;
  *oversized_row.mutable_key() = kHashKey;
  *oversized_row.add_associated_data()->mutable_key() = "encrypted_gaia_id";
  oversized_row.mutable_associated_data(0)->set_bytes_value(
      std::string(66000, 'X'));

  DataExportInfo data_export_info;
  data_export_info.set_data_export_id("dataset_id");
  *data_export_info.mutable_sharding_scheme()->mutable_type() =
      kValidShardingSchemeType;
  data_export_info.mutable_sharding_scheme()->set_num_shards(1);
  EXPECT_SUCCESS(match_data_storage_->StartUpdate(data_export_info));

  EXPECT_SUCCESS(match_data_storage_->Insert(oversized_row));
  ExecutionResultOr<std::vector<MatchDataRow>> get_result_or =
      match_data_storage_->Get(kHashKey);
  EXPECT_SUCCESS(get_result_or);
  if (GetParam() == DataTableStorageMode::kShardedArena) {
    EXPECT_THAT(*get_result_or, IsEmpty());
  } else {
    EXPECT_THAT(*get_result_or, ElementsAre(EqualsProto(oversized_row)));
  }
}

}  // namespace google::confidential_match::lookup_server
