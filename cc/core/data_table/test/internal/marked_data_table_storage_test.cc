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

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/strings/str_format.h"
#include "absl/types/span.h"
#include "cc/core/data_table/src/data_table_storage_mode.h"
#include "cc/core/data_table/src/error_codes.h"
#include "cc/core/data_table/src/internal/entry_arena.h"
#include "cc/core/test/utils/proto_test_utils.h"
#include "cc/public/core/test/interface/execution_result_matchers.h"
#include "gmock/gmock.h"
#include "include/gtest/gtest.h"
#include "protos/core/data_value.pb.h"
#include "protos/core/data_value_internal.pb.h"
#include "public/core/interface/execution_result.h"

namespace google::confidential_match {

using ::google::confidential_match::CompactAssociatedData;
using ::google::confidential_match::DataValue;
using ::google::confidential_match::DataValueInternal;
using ::google::confidential_match::PackedDataValueGroup;
using ::google::confidential_match::PiiType;
using ::google::scp::core::ExecutionResult;
using ::google::scp::core::ExecutionResultOr;
using ::google::scp::core::FailureExecutionResult;
using ::google::scp::core::SuccessExecutionResult;
using ::google::scp::core::test::EqualsProto;
using ::google::scp::core::test::ResultIs;
using ::testing::AllOf;
using ::testing::AnyOf;
using ::testing::Contains;
using ::testing::ElementsAre;
using ::testing::Gt;
using ::testing::IsEmpty;
using ::testing::UnorderedElementsAre;

// Sample hash key with length of 32 characters when base-64 decoded.
constexpr absl::string_view kHash = "example-hash-string-of-length-32";
// Another sample hash key with length of 32 characters when base-64 decoded.
constexpr absl::string_view kHash2 = "another-hash-string-of-length-32";
// Sample hash key with invalid length.
constexpr absl::string_view kHashKeyInvalidLength = "short-hash-string";
constexpr absl::string_view kEncryptedGaiaIdKey = "encrypted_gaia_id";
constexpr absl::string_view kPiiTypeKey = "pii_type";

class MarkedDataTableStorageTest
    : public testing::Test,
      public testing::WithParamInterface<DataTableStorageMode> {
 protected:
  MarkedDataTableStorageTest()
      : data_table_(/*expected_entry_count=*/0,
                    /*storage_mode=*/GetParam()) {}

  MarkedDataTableStorage data_table_;
};

INSTANTIATE_TEST_SUITE_P(MarkedDataTableStorageTests,
                         MarkedDataTableStorageTest,
                         testing::Values(DataTableStorageMode::kLegacyVector,
                                         DataTableStorageMode::kPackedTbb,
                                         DataTableStorageMode::kShardedArena));

TEST_P(MarkedDataTableStorageTest, InsertSingleReturnsSuccess) {
  EXPECT_EQ(data_table_.storage_mode(), GetParam());
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);

  ExecutionResult result = data_table_.Insert(kHash, data_value_internal);

  EXPECT_SUCCESS(result);
}

TEST_P(MarkedDataTableStorageTest, InsertMultipleReturnsSuccess) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);

  DataValue data_value2;
  data_value2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value;
  data_value_internal2.set_version_id(2);

  ExecutionResult data_value_result =
      data_table_.Insert(kHash, data_value_internal);
  ExecutionResult data_value2_result =
      data_table_.Insert(kHash, data_value_internal2);

  EXPECT_SUCCESS(data_value_result);
  EXPECT_SUCCESS(data_value2_result);
}

TEST_P(MarkedDataTableStorageTest, InsertDuplicateReturnsSuccess) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  DataValueInternal duplicate;
  duplicate.CopyFrom(data_value_internal);

  ExecutionResult data_value_result =
      data_table_.Insert(kHash, data_value_internal);
  ExecutionResult duplicate_result = data_table_.Insert(kHash, duplicate);

  EXPECT_SUCCESS(data_value_result);
  EXPECT_SUCCESS(duplicate_result);
}

TEST_P(MarkedDataTableStorageTest,
       InsertDuplicateWithDifferentVersionReturnsSuccess) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  DataValueInternal duplicate;
  duplicate.set_version_id(2);
  duplicate.CopyFrom(data_value_internal);

  ExecutionResult data_value_result =
      data_table_.Insert(kHash, data_value_internal);
  ExecutionResult duplicate_result = data_table_.Insert(kHash, duplicate);

  EXPECT_SUCCESS(data_value_result);
  EXPECT_SUCCESS(duplicate_result);
}

TEST_P(MarkedDataTableStorageTest, InsertHashKeyInvalidLengthReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);

  ExecutionResult result =
      data_table_.Insert(kHashKeyInvalidLength, data_value_internal);

  EXPECT_THAT(result,
              ResultIs(FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE)));
}

TEST_P(MarkedDataTableStorageTest, ReplaceNonexistentReturnsSuccess) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);

  DataValue data_value2;
  data_value2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value;
  data_value_internal2.set_version_id(2);

  std::vector<DataValueInternal> data_values = {data_value_internal,
                                                data_value_internal2};

  ExecutionResult result = data_table_.Replace(kHash, data_values);

  EXPECT_SUCCESS(result);
  std::vector<DataValueInternal> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value_internal),
                                        EqualsProto(data_value_internal2)));
}

TEST_P(MarkedDataTableStorageTest, ReplaceExistingReturnsSuccess) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  DataValue data_value2;
  data_value2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value;
  data_value_internal2.set_version_id(2);
  std::vector<DataValueInternal> data_values = {data_value_internal2};

  ExecutionResult result = data_table_.Replace(kHash, data_values);

  EXPECT_SUCCESS(result);
  std::vector<DataValueInternal> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value_internal2)));
}

TEST_P(MarkedDataTableStorageTest, ReplaceHashKeyInvalidLengthReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  std::vector<DataValueInternal> data_values = {data_value_internal};

  ExecutionResult result =
      data_table_.Replace(kHashKeyInvalidLength, data_values);

  EXPECT_THAT(result,
              ResultIs(FailureExecutionResult(DATA_TABLE_INVALID_KEY_SIZE)));
}

TEST_P(MarkedDataTableStorageTest, FindExistingRecordReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);

  EXPECT_SUCCESS(read_result);
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value)));
}

TEST_P(MarkedDataTableStorageTest, FindNonexistentRecordReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash2, out);

  EXPECT_THAT(
      read_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest,
       FindNonexistentHashKeyInvalidLengthReturnsError) {
  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHashKeyInvalidLength, out);
  EXPECT_THAT(
      read_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest,
       FindSingleRecordMultipleVersionsReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);

  EXPECT_SUCCESS(read_result);
  EXPECT_EQ(out.size(), 1);
  EXPECT_EQ(out[0].associated_data(0).key(), kEncryptedGaiaIdKey);
  EXPECT_EQ(out[0].associated_data(0).bytes_value(), "1");
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value)));
}

TEST_P(MarkedDataTableStorageTest, FindMultipleRecordsSameHashReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);

  EXPECT_SUCCESS(read_result);
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value),
                                        EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest,
       FindMultipleRecordsDifferentVersionsReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);

  EXPECT_SUCCESS(read_result);
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value),
                                        EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest,
       FindMultipleRecordsDifferentHashReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal2));

  std::vector<DataValue> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);
  std::vector<DataValue> out2;
  ExecutionResult read_result2 = data_table_.Find(kHash2, out2);

  EXPECT_SUCCESS(read_result);
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value)));
  EXPECT_SUCCESS(read_result2);
  EXPECT_THAT(out2, ElementsAre(EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest, FindInternalMultipleRecordsReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));
  DataValue data_value3;
  *data_value3.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value3.mutable_associated_data(0)->set_bytes_value("3");
  DataValueInternal data_value_internal3;
  *data_value_internal3.mutable_data_value() = data_value3;
  data_value_internal3.set_version_id(3);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal3));

  std::vector<DataValueInternal> out;
  ExecutionResult read_result = data_table_.Find(kHash, out);

  EXPECT_SUCCESS(read_result);
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value_internal),
                                        EqualsProto(data_value_internal2)));
}

TEST_P(MarkedDataTableStorageTest, EraseUnmatchedVersionsReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));
  DataValue data_value3;
  *data_value3.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value3.mutable_associated_data(0)->set_bytes_value("3");
  DataValueInternal data_value_internal3;
  *data_value_internal3.mutable_data_value() = data_value3;
  data_value_internal3.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal3));

  ExecutionResult erase_result = data_table_.EraseUnmatchedVersions(kHash, 1);

  EXPECT_SUCCESS(erase_result);
  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value),
                                        EqualsProto(data_value3)));
}

TEST_P(MarkedDataTableStorageTest,
       EraseUnmatchedVersionsMultipleKeysReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));
  DataValue data_value3;
  *data_value3.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value3.mutable_associated_data(0)->set_bytes_value("3");
  DataValueInternal data_value_internal3;
  *data_value_internal3.mutable_data_value() = data_value3;
  data_value_internal3.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal3));

  ExecutionResult erase_result = data_table_.EraseUnmatchedVersions(kHash, 2);

  EXPECT_SUCCESS(erase_result);
  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value2)));
  std::vector<DataValue> out2;
  EXPECT_SUCCESS(data_table_.Find(kHash2, out2));
  EXPECT_THAT(out2, ElementsAre(EqualsProto(data_value3)));
}

TEST_P(MarkedDataTableStorageTest,
       EraseUnmatchedVersionsAllEntriesRemovedReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));

  ExecutionResult erase_result = data_table_.EraseUnmatchedVersions(kHash, 0);

  EXPECT_SUCCESS(erase_result);
  std::vector<DataValue> out;
  EXPECT_THAT(
      data_table_.Find(kHash, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_THAT(out, IsEmpty());
}

TEST_P(MarkedDataTableStorageTest,
       EraseUnmatchedVersionsNonexistentKeyReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  ExecutionResult erase_result = data_table_.EraseUnmatchedVersions(kHash2, 1);

  EXPECT_THAT(
      erase_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest, EraseAllReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal2));
  DataValue data_value3;
  *data_value3.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value3.mutable_associated_data(0)->set_bytes_value("3");
  DataValueInternal data_value_internal3;
  *data_value_internal3.mutable_data_value() = data_value3;
  data_value_internal3.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal3));

  ExecutionResult erase_result = data_table_.Erase(kHash);

  EXPECT_SUCCESS(erase_result);
  std::vector<DataValue> out;
  EXPECT_EQ(data_table_.Find(kHash, out),
            FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST));
  EXPECT_THAT(out, IsEmpty());
  EXPECT_SUCCESS(data_table_.Find(kHash2, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest, EraseNonexistentReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  ExecutionResult erase_result = data_table_.Erase(kHash2);

  EXPECT_THAT(
      erase_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest,
       EraseNonexistentHashKeyInvalidLengthReturnsError) {
  ExecutionResult erase_result = data_table_.Erase(kHashKeyInvalidLength);
  EXPECT_THAT(
      erase_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest, EraseRecordReturnsSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal2));

  ExecutionResult erase_result = data_table_.Erase(kHash, data_value2);

  EXPECT_SUCCESS(erase_result);
  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value)));
}

TEST_P(MarkedDataTableStorageTest, EraseRecordUnmatchedContentsReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");

  ExecutionResult erase_result = data_table_.Erase(kHash, data_value2);

  EXPECT_THAT(
      erase_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest, EraseRecordUnmatchedKeyReturnsError) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));

  ExecutionResult erase_result = data_table_.Erase(kHash2, data_value);

  EXPECT_THAT(
      erase_result,
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST_P(MarkedDataTableStorageTest, BeginEndIterationSuccess) {
  DataValue data_value;
  *data_value.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValueInternal data_value_internal;
  *data_value_internal.mutable_data_value() = data_value;
  data_value_internal.set_version_id(1);
  EXPECT_SUCCESS(data_table_.Insert(kHash, data_value_internal));
  DataValue data_value2;
  *data_value2.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  DataValueInternal data_value_internal2;
  *data_value_internal2.mutable_data_value() = data_value2;
  data_value_internal2.set_version_id(2);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal2));
  DataValue data_value3;
  *data_value3.add_associated_data()->mutable_key() =
      std::string(kEncryptedGaiaIdKey);
  data_value3.mutable_associated_data(0)->set_bytes_value("3");
  DataValueInternal data_value_internal3;
  *data_value_internal3.mutable_data_value() = data_value3;
  data_value_internal3.set_version_id(3);
  EXPECT_SUCCESS(data_table_.Insert(kHash2, data_value_internal3));

  if (data_table_.storage_mode() == DataTableStorageMode::kShardedArena) {
    EXPECT_EQ(data_table_.TotalEntryCount(), 2u);
    return;
  }

  std::vector<std::string> keys;
  if (data_table_.storage_mode() == DataTableStorageMode::kPackedTbb) {
    for (auto it = data_table_.Begin(); it != data_table_.End(); ++it) {
      keys.push_back(std::string(std::begin(it->first), std::end(it->first)));
    }
  } else {
    for (auto it = data_table_.LegacyBegin(); it != data_table_.LegacyEnd();
         ++it) {
      keys.push_back(std::string(std::begin(it->first), std::end(it->first)));
    }
  }

  EXPECT_EQ(keys.size(), 2);
  EXPECT_THAT(keys, AllOf(Contains(kHash), Contains(kHash2)));
}

TEST_P(MarkedDataTableStorageTest, PackedValueBufferSizeIs16Bytes) {
  EXPECT_EQ(sizeof(PackedValueBuffer), 16);
}

TEST_P(MarkedDataTableStorageTest,
       ReplaceWithVersionIdStoresSingleVersionInPackedValueBuffer) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValue data_value2;
  data_value2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value2.mutable_associated_data(0)->set_bytes_value("2");
  std::vector<DataValue> data_values = {data_value, data_value2};

  EXPECT_SUCCESS(data_table_.Replace(kHash, data_values, /*version_id=*/7));

  if (data_table_.storage_mode() == DataTableStorageMode::kPackedTbb) {
    auto it = data_table_.Begin();
    ASSERT_NE(it, data_table_.End());
    EXPECT_EQ(it->second.version_id, 7u);
    EXPECT_GT(it->second.size, 0u);

    PackedDataValueGroup group;
    ASSERT_TRUE(group.ParseFromArray(it->second.data.get(),
                                     static_cast<int>(it->second.size)));
    EXPECT_EQ(group.record_version_ids_size(), 0);
    EXPECT_EQ(group.records_size(), 2);
  }

  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(data_value),
                                        EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest,
       EraseUnmatchedVersionsOnReplacedEntriesUsesDirectVersionIdCheck) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(0)->set_bytes_value("1");
  DataValue data_value2;
  data_value2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value2.mutable_associated_data(0)->set_bytes_value("2");

  EXPECT_SUCCESS(data_table_.Replace(kHash, {data_value}, /*version_id=*/1));
  EXPECT_SUCCESS(data_table_.Replace(kHash2, {data_value2}, /*version_id=*/2));

  EXPECT_SUCCESS(
      data_table_.EraseUnmatchedVersions(kHash, /*version_id_to_keep=*/2));
  EXPECT_SUCCESS(
      data_table_.EraseUnmatchedVersions(kHash2, /*version_id_to_keep=*/2));

  std::vector<DataValue> out;
  EXPECT_THAT(
      data_table_.Find(kHash, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_SUCCESS(data_table_.Find(kHash2, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(data_value2)));
}

TEST_P(MarkedDataTableStorageTest, ShardsDistributeKeysAcross4096Shards) {
  absl::flat_hash_set<size_t> seen_shards;
  for (int i = 0; i < 1000; ++i) {
    std::string key = absl::StrFormat("key-%028d", i);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    size_t shard_idx = MarkedDataTableStorage::GetShardIndex(key);
    EXPECT_LT(shard_idx, kNumMarkedDataTableShards);
    seen_shards.insert(shard_idx);
  }
  // 1000 random keys across 4096 shards should hit > 700 distinct shards.
  EXPECT_THAT(seen_shards.size(), Gt(700u));
}

TEST_P(MarkedDataTableStorageTest,
       RemoveUnmatchedVersionsAndCompactRemovesOldKeysAndCompactsArena) {
  if (data_table_.storage_mode() != DataTableStorageMode::kShardedArena) {
    EXPECT_EQ(
        data_table_.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1),
        0u);
    return;
  }

  // Find two distinct 32-byte keys in the same shard as kHash so that one key
  // is erased and the surviving key is copied into a compacted EntryArena.
  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::string same_shard_key;
  for (int candidate = 0;; ++candidate) {
    std::string candidate_key =
        absl::StrFormat("compact-same-shard-%013d", candidate);
    ASSERT_EQ(candidate_key.size(), kMarkedDataTableKeyLength);
    if (candidate_key != kHash &&
        MarkedDataTableStorage::GetShardIndex(candidate_key) == target_shard) {
      same_shard_key = std::move(candidate_key);
      break;
    }
  }

  DataValue large_v1;
  large_v1.add_associated_data()->set_key(std::string(kPiiTypeKey));
  large_v1.mutable_associated_data(0)->set_string_value("E");
  large_v1.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  large_v1.mutable_associated_data(1)->set_bytes_value(std::string(100, '1'));

  DataValue small_v2;
  small_v2.add_associated_data()->set_key(std::string(kPiiTypeKey));
  small_v2.mutable_associated_data(0)->set_string_value("P");
  small_v2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  small_v2.mutable_associated_data(1)->set_bytes_value(std::string(44, '2'));

  // Insert kHash and same_shard_key in the same shard (version 1) plus kHash2
  // in another shard (version 1), then overwrite same_shard_key in version 2
  // with a smaller payload so both erased-entry and in-place-overwrite dead
  // bytes are present before compaction.
  EXPECT_SUCCESS(data_table_.Replace(kHash, {large_v1}, /*version_id=*/1));
  EXPECT_SUCCESS(
      data_table_.Replace(same_shard_key, {large_v1}, /*version_id=*/1));
  EXPECT_SUCCESS(data_table_.Replace(kHash2, {large_v1}, /*version_id=*/1));
  EXPECT_SUCCESS(
      data_table_.Replace(same_shard_key, {small_v2}, /*version_id=*/2));

  EXPECT_EQ(data_table_.TotalEntryCount(), 3u);
  const size_t live_before = data_table_.TotalLiveArenaBytes();
  const size_t slab_before = data_table_.TotalAllocatedArenaSlabBytes();
  EXPECT_GT(live_before, 0u);
  EXPECT_GT(slab_before, live_before);

  const uint64_t removed_count =
      data_table_.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2);

  EXPECT_EQ(removed_count, 2u);
  EXPECT_EQ(data_table_.TotalEntryCount(), 1u);
  const size_t live_after = data_table_.TotalLiveArenaBytes();
  EXPECT_GT(live_after, 0u);
  EXPECT_LT(live_after, live_before);
  // Compaction reclaims all dead bytes and sizes the surviving shard's slab to
  // exact live bytes while freeing the emptied shard's slabs completely.
  EXPECT_EQ(data_table_.TotalAllocatedArenaSlabBytes(), live_after);

  std::vector<DataValue> out;
  EXPECT_THAT(
      data_table_.Find(kHash, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_THAT(
      data_table_.Find(kHash2, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_SUCCESS(data_table_.Find(same_shard_key, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(small_v2)));
}

TEST(MarkedDataTableStorageShardedArenaTest,
     RemoveUnmatchedVersionsAndCompactHandlesMixedVersionsAndEmptyShards) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  DataValue val1;
  val1.add_associated_data()->set_key(std::string(kPiiTypeKey));
  val1.mutable_associated_data(0)->set_string_value("E");
  val1.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val1.mutable_associated_data(1)->set_bytes_value("gaia_v1");

  DataValue val2;
  val2.add_associated_data()->set_key(std::string(kPiiTypeKey));
  val2.mutable_associated_data(0)->set_string_value("P");
  val2.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val2.mutable_associated_data(1)->set_bytes_value("gaia_v2");

  // 1. Populate > 128 keys in kHash2's shard and then explicitly erase them all
  // via Erase() so shard.index.empty() is true while shard.arena.NumSlabs() > 0
  // and shard.index.capacity() > 128. Compaction must both release the arena
  // slabs and shrink the empty shard index back to its baseline SOO capacity.
  const size_t empty_index_capacity = storage.TotalIndexCapacity();
  const size_t empty_target_shard =
      MarkedDataTableStorage::GetShardIndex(kHash2);
  std::vector<std::string> empty_shard_keys;
  empty_shard_keys.reserve(150);
  for (int candidate = 0; empty_shard_keys.size() < 150; ++candidate) {
    std::string key = absl::StrFormat("empty-shard-key-%016d", candidate);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    if (MarkedDataTableStorage::GetShardIndex(key) == empty_target_shard) {
      empty_shard_keys.push_back(std::move(key));
    }
  }
  for (const std::string& key : empty_shard_keys) {
    EXPECT_SUCCESS(storage.Replace(key, {val1}, /*version_id=*/1));
  }
  for (const std::string& key : empty_shard_keys) {
    EXPECT_SUCCESS(storage.Erase(key));
  }
  EXPECT_EQ(storage.TotalEntryCount(), 0u);
  EXPECT_EQ(storage.TotalLiveArenaBytes(), 0u);
  EXPECT_GT(storage.TotalAllocatedArenaSlabBytes(), 0u);
  EXPECT_GT(storage.TotalIndexCapacity(), empty_index_capacity + 128u);

  const uint64_t removed_from_empty =
      storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1);
  EXPECT_EQ(removed_from_empty, 0u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), 0u);
  EXPECT_EQ(storage.TotalIndexCapacity(), empty_index_capacity);

  // 2. Mixed-version key on kHash (versions 1 and 2) + mixed-version key on
  // kHash2 (versions 1 and 3) when compacting to keep version 2.
  DataValueInternal internal_v1;
  *internal_v1.mutable_data_value() = val1;
  internal_v1.set_version_id(1);
  DataValueInternal internal_v2;
  *internal_v2.mutable_data_value() = val2;
  internal_v2.set_version_id(2);
  DataValueInternal internal_v3;
  *internal_v3.mutable_data_value() = val2;
  internal_v3.set_version_id(3);

  EXPECT_SUCCESS(storage.Insert(kHash, internal_v1));
  EXPECT_SUCCESS(storage.Insert(kHash, internal_v2));
  EXPECT_SUCCESS(storage.Insert(kHash2, internal_v1));
  EXPECT_SUCCESS(storage.Insert(kHash2, internal_v3));

  const uint64_t removed_mixed =
      storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2);
  // Both kHash (1 of 2 records removed) and kHash2 (all records removed) had
  // outdated records cleaned.
  EXPECT_EQ(removed_mixed, 2u);
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());

  std::vector<DataValue> out;
  EXPECT_SUCCESS(storage.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(val2)));
  EXPECT_THAT(
      storage.Find(kHash2, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
}

TEST(MarkedDataTableStorageShardedArenaTest,
     RemoveUnmatchedVersionsAndCompactShrinksOverallocatedShardIndex) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  // Find 240 keys that map to the same shard as kHash so we can test > 11/16
  // tombstone clearing without shrinking, > 7/32 hysteresis, and <= 7/32 index
  // shrinking on a shard with capacity > 128.
  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::vector<std::string> shard_keys;
  shard_keys.reserve(240);
  for (int candidate = 0; shard_keys.size() < 240; ++candidate) {
    std::string key = absl::StrFormat("rehash-shard-key-%015d", candidate);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    if (MarkedDataTableStorage::GetShardIndex(key) == target_shard) {
      shard_keys.push_back(std::move(key));
    }
  }

  DataValue val;
  val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val.mutable_associated_data(0)->set_bytes_value("gaia");

  // 1. Insert 220 keys (capacity = 255 > 128 above empty SOO baseline).
  const size_t empty_index_capacity = storage.TotalIndexCapacity();
  for (size_t i = 0; i < 220; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/1));
  }
  const size_t capacity_before = storage.TotalIndexCapacity();
  ASSERT_GT(capacity_before, empty_index_capacity + 128u);

  // 2. Refresh keeping 195 of 220 keys (> 11/16 of 255, with 25 erased keys).
  // Compaction must clear tombstones via rehash(0) at the same capacity so
  // inserting 20 brand-new keys (bringing occupancy to 215/255 > 25/32) does
  // not force Abseil to double capacity to 511.
  for (size_t i = 0; i < 195; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/2));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2),
            25u);
  EXPECT_EQ(storage.TotalIndexCapacity(), capacity_before);
  for (size_t i = 220; i < 240; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/3));
  }
  EXPECT_EQ(storage.TotalIndexCapacity(), capacity_before);

  // 3. Refresh keeping 90 keys (~35% of 255: below 7/16 but above 7/32).
  // Hysteresis must keep capacity at 255 without premature shrinking.
  for (size_t i = 0; i < 90; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/4));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/4),
            125u);
  EXPECT_EQ(storage.TotalIndexCapacity(), capacity_before);

  // 4. Refresh keeping 1 key (<= 7/32 of 255). Shard index must shrink back
  // near the empty SOO baseline.
  EXPECT_SUCCESS(storage.Replace(shard_keys[0], {val}, /*version_id=*/5));
  const uint64_t removed =
      storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/5);
  EXPECT_EQ(removed, 89u);
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  const size_t capacity_after = storage.TotalIndexCapacity();
  EXPECT_GE(capacity_after, empty_index_capacity);
  EXPECT_LT(capacity_after, capacity_before);
  EXPECT_LE(capacity_after - empty_index_capacity, 16u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());

  std::vector<DataValue> out;
  EXPECT_SUCCESS(storage.Find(shard_keys[0], out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(val)));
}

TEST(MarkedDataTableStorageShardedArenaTest,
     RemoveUnmatchedVersionsAndCompactCoalescesMultiSlabArenasAcrossRefreshes) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  // Collect 380 distinct 32-byte keys mapping to the same shard so 350 initial
  // ~538-byte entries (~188 KiB > 128 KiB) span all 5 exponential ramp-up slabs
  // (4..64 KiB) plus a 128 KiB slab in a single shard.
  constexpr size_t kInitialKeys = 350;
  constexpr size_t kAdditiveBatchKeys = 10;
  constexpr size_t kTotalKeys = kInitialKeys + 3 * kAdditiveBatchKeys;
  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::vector<std::string> shard_keys;
  shard_keys.reserve(kTotalKeys);
  std::string candidate_key = "multi-slab-shard-000000000000000";
  ASSERT_EQ(candidate_key.size(), kMarkedDataTableKeyLength);
  for (uint64_t candidate = 0; shard_keys.size() < kTotalKeys; ++candidate) {
    uint64_t n = candidate;
    for (size_t pos = kMarkedDataTableKeyLength - 1; pos >= 17; --pos) {
      candidate_key[pos] = static_cast<char>('0' + (n % 10));
      n /= 10;
    }
    if (MarkedDataTableStorage::GetShardIndex(candidate_key) == target_shard) {
      shard_keys.push_back(candidate_key);
    }
  }

  DataValue val;
  val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  val.mutable_associated_data(0)->set_string_value("P");
  val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val.mutable_associated_data(1)->set_bytes_value(std::string(500, 'A'));

  // 1. Initial multi-slab load > 128 KiB (allocates 4, 8, 16, 32, 64, and
  // 128 KiB slabs = 6 slabs <= min_slabs (2) + 5, with DeadBytes() == 0 and
  // slab-end waste < 1/64 of live bytes). Startup finalize must trim the
  // 128 KiB tail slab in-place without copying the entire shard.
  for (size_t i = 0; i < kInitialKeys; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/1));
  }
  const size_t live_v1 = storage.TotalLiveArenaBytes();
  const size_t single_entry_bytes = live_v1 / kInitialKeys;
  const size_t allocated_before_v1 = storage.TotalAllocatedArenaSlabBytes();
  EXPECT_GT(live_v1, kEntryArenaMaxSlabSize);
  EXPECT_GT(allocated_before_v1, live_v1);

  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1),
            0u);
  EXPECT_EQ(storage.TotalEntryCount(), kInitialKeys);
  const size_t allocated_after_v1 = storage.TotalAllocatedArenaSlabBytes();
  EXPECT_LT(allocated_after_v1, allocated_before_v1);
  EXPECT_GT(allocated_after_v1, live_v1);
  EXPECT_LE((allocated_after_v1 - live_v1) * 64, live_v1);

  // 2. Unchanged > 128 KiB multi-slab refresh (all 350 entries overwritten
  // in-place with identical size, DeadBytes() == 0, tail slab already
  // exact-sized).
  for (size_t i = 0; i < kInitialKeys; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/2));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2),
            0u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), allocated_after_v1);

  // 3. Three consecutive additive refreshes (versions 3, 4, 5), each keeping
  // all existing entries and appending 10 new entries. Once slab count exceeds
  // min_slabs + 5 (on version 4: 8 slabs > 2 + 5), compaction coalesces the
  // shard into minimum-count 128 KiB + exact-tail slabs (with at most one
  // non-tail slab's end padding < single_entry_bytes).
  size_t active_keys = kInitialKeys;
  for (uint32_t version = 3; version <= 5; ++version) {
    active_keys += kAdditiveBatchKeys;
    for (size_t i = 0; i < active_keys; ++i) {
      EXPECT_SUCCESS(
          storage.Replace(shard_keys[i], {val}, /*version_id=*/version));
    }
    EXPECT_GT(storage.TotalAllocatedArenaSlabBytes(),
              storage.TotalLiveArenaBytes() + single_entry_bytes);
    EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(version), 0u);
    EXPECT_EQ(storage.TotalEntryCount(), active_keys);
    const size_t live_now = storage.TotalLiveArenaBytes();
    const size_t allocated_now = storage.TotalAllocatedArenaSlabBytes();
    EXPECT_LE((allocated_now - live_now) * 64, live_now);
    if (version == 4) {
      // Version 4 exceeds min_slabs + 5 and triggers full compaction down to
      // 128 KiB + exact tail, leaving only one non-tail slab's end padding.
      // Version 5 stays on the TrimTailSlab() fast path (4 slabs <= 2 + 5),
      // bounded by the <= live_now / 64 check above.
      EXPECT_LT(allocated_now - live_now, single_entry_bytes);
    }
  }

  for (size_t i = 0; i < shard_keys.size(); ++i) {
    std::vector<DataValue> out;
    EXPECT_SUCCESS(storage.Find(shard_keys[i], out));
    EXPECT_THAT(out, ElementsAre(EqualsProto(val)));
  }
}

TEST(MarkedDataTableStorageShardedArenaTest,
     ConcurrentReadersAndCompactionOnSameShardSucceedWithoutDataRaces) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/64,
                                 DataTableStorageMode::kShardedArena);

  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::vector<std::string> shard_keys;
  shard_keys.reserve(16);
  for (int candidate = 0; shard_keys.size() < 16; ++candidate) {
    std::string key = absl::StrFormat("compact-race-key-%015d", candidate);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    if (MarkedDataTableStorage::GetShardIndex(key) == target_shard) {
      shard_keys.push_back(std::move(key));
    }
  }

  // Give every key distinct payload bytes (and distinct lengths across two
  // alternating sizes) so concurrent readers detect any offset mix-ups.
  std::vector<DataValue> small_vals(shard_keys.size());
  std::vector<DataValue> large_vals(shard_keys.size());
  for (size_t i = 0; i < shard_keys.size(); ++i) {
    small_vals[i].add_associated_data()->set_key(
        std::string(kEncryptedGaiaIdKey));
    small_vals[i].mutable_associated_data(0)->set_bytes_value(absl::StrFormat(
        "small-k%02zu-%s", i, std::string(24 + i, static_cast<char>('a' + i))));

    large_vals[i].add_associated_data()->set_key(
        std::string(kEncryptedGaiaIdKey));
    large_vals[i].mutable_associated_data(0)->set_bytes_value(absl::StrFormat(
        "large-k%02zu-%s", i, std::string(52 + i, static_cast<char>('A' + i))));

    EXPECT_SUCCESS(
        storage.Replace(shard_keys[i], {small_vals[i]}, /*version_id=*/1));
  }

  std::atomic<bool> stop{false};
  std::vector<std::thread> reader_threads;
  for (int t = 0; t < 4; ++t) {
    reader_threads.emplace_back([&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        for (size_t i = 0; i < 8; ++i) {
          std::vector<DataValue> out;
          ExecutionResult res = storage.Find(shard_keys[i], out);
          EXPECT_SUCCESS(res);
          EXPECT_EQ(out.size(), 1u);
          if (out.size() == 1u) {
            EXPECT_THAT(out[0], AnyOf(EqualsProto(small_vals[i]),
                                      EqualsProto(large_vals[i])));
          }
        }
      }
    });
  }

  // Run 40 update + compaction cycles on the same shard while readers are
  // concurrently looking up the first 8 surviving keys.
  for (uint32_t version = 2; version <= 41; ++version) {
    // Keep the first 8 keys across every version, and churn the remaining 8
    // keys + alternate payload sizes on even versions so compaction exercises
    // both entry removal and arena reallocation under concurrent readers.
    const bool even_version = (version % 2 == 0);
    const size_t limit = even_version ? 16 : 8;
    const std::vector<DataValue>& vals = even_version ? large_vals : small_vals;
    for (size_t i = 0; i < limit; ++i) {
      EXPECT_SUCCESS(storage.Replace(shard_keys[i], {vals[i]}, version));
    }
    storage.RemoveUnmatchedVersionsAndCompact(version);
  }

  stop.store(true, std::memory_order_relaxed);
  for (std::thread& reader : reader_threads) {
    reader.join();
  }

  for (size_t i = 0; i < 8; ++i) {
    std::vector<DataValue> out;
    EXPECT_SUCCESS(storage.Find(shard_keys[i], out));
    EXPECT_THAT(out, ElementsAre(EqualsProto(small_vals[i])));
  }
}

TEST_P(MarkedDataTableStorageTest,
       CompactAssociatedDataTranslatesAllThreePiiTypesAndGaiaIdsRoundTrip) {
  DataValue phone_val;
  phone_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  phone_val.mutable_associated_data(0)->set_string_value("P");
  phone_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  phone_val.mutable_associated_data(1)->set_bytes_value("gaia_phone_1");
  phone_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  phone_val.mutable_associated_data(2)->set_bytes_value("gaia_phone_2");

  DataValue email_val;
  email_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  email_val.mutable_associated_data(0)->set_string_value("E");
  email_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  email_val.mutable_associated_data(1)->set_bytes_value("gaia_email_1");

  DataValue address_val;
  address_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  address_val.mutable_associated_data(0)->set_string_value("A");
  address_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  address_val.mutable_associated_data(1)->set_bytes_value("gaia_address_1");

  EXPECT_SUCCESS(data_table_.Replace(kHash, {phone_val, email_val, address_val},
                                     /*version_id=*/3));

  if (data_table_.storage_mode() == DataTableStorageMode::kPackedTbb) {
    auto it = data_table_.Begin();
    ASSERT_NE(it, data_table_.End());
    PackedDataValueGroup group;
    ASSERT_TRUE(group.ParseFromArray(it->second.data.get(),
                                     static_cast<int>(it->second.size)));
    ASSERT_EQ(group.records_size(), 3);
    EXPECT_EQ(group.records(0).pii_type(), PiiType::PII_TYPE_PHONE_NUMBER);
    EXPECT_THAT(group.records(0).encrypted_gaia_id(),
                ElementsAre("gaia_phone_1", "gaia_phone_2"));
    EXPECT_EQ(group.records(1).pii_type(), PiiType::PII_TYPE_EMAIL);
    EXPECT_THAT(group.records(1).encrypted_gaia_id(),
                ElementsAre("gaia_email_1"));
    EXPECT_EQ(group.records(2).pii_type(), PiiType::PII_TYPE_ADDRESS);
    EXPECT_THAT(group.records(2).encrypted_gaia_id(),
                ElementsAre("gaia_address_1"));
  }

  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(
      out, UnorderedElementsAre(EqualsProto(phone_val), EqualsProto(email_val),
                                EqualsProto(address_val)));
}

TEST_P(MarkedDataTableStorageTest,
       CompactAssociatedDataDistinguishesRecordsWithDifferentPiiTypes) {
  DataValue phone_val;
  phone_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  phone_val.mutable_associated_data(0)->set_string_value("P");
  phone_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  phone_val.mutable_associated_data(1)->set_bytes_value("shared_gaia_id");
  DataValueInternal phone_internal;
  *phone_internal.mutable_data_value() = phone_val;
  phone_internal.set_version_id(1);

  DataValue email_val;
  email_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  email_val.mutable_associated_data(0)->set_string_value("E");
  email_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  email_val.mutable_associated_data(1)->set_bytes_value("shared_gaia_id");
  DataValueInternal email_internal;
  *email_internal.mutable_data_value() = email_val;
  email_internal.set_version_id(1);

  EXPECT_SUCCESS(data_table_.Insert(kHash, phone_internal));
  EXPECT_SUCCESS(data_table_.Insert(kHash, email_internal));

  std::vector<DataValue> out;
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, UnorderedElementsAre(EqualsProto(phone_val),
                                        EqualsProto(email_val)));

  EXPECT_SUCCESS(data_table_.Erase(kHash, phone_val));
  out.clear();
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(email_val)));
}

TEST_P(MarkedDataTableStorageTest,
       CompactAssociatedDataReducesSerializedWireSize) {
  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kPiiTypeKey));
  data_value.mutable_associated_data(0)->set_string_value("P");
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(1)->set_bytes_value(
      std::string(44, 'A'));  // 44-byte encrypted GAIA ID

  // Unpacked DataValue wire size is 82 bytes.
  EXPECT_EQ(data_value.ByteSizeLong(), 82u);

  EXPECT_SUCCESS(data_table_.Replace(kHash, {data_value}, /*version_id=*/1));

  if (data_table_.storage_mode() == DataTableStorageMode::kShardedArena) {
    // 32-byte key + ~50-byte CompactAssociatedData inside PackedDataValueGroup
    // is ~82 bytes (<= 93 B), smaller than the unpacked DataValue proto alone.
    const size_t live_arena_bytes = data_table_.TotalLiveArenaBytes();
    EXPECT_GT(live_arena_bytes, kEntryArenaKeySize);
    EXPECT_LE(live_arena_bytes, kEntryArenaKeySize + 61u);
    EXPECT_LT(live_arena_bytes, kEntryArenaKeySize + data_value.ByteSizeLong());
  } else if (data_table_.storage_mode() == DataTableStorageMode::kPackedTbb) {
    auto it = data_table_.Begin();
    ASSERT_NE(it, data_table_.End());
    // CompactAssociatedData inside PackedDataValueGroup is ~50 bytes (<= 61 B).
    EXPECT_LE(it->second.size, 61u);
    EXPECT_LT(it->second.size, data_value.ByteSizeLong());
  }
}

TEST(MarkedDataTableStorageShardedArenaTest,
     ReplaceOverwritesInPlaceForSmallerPayloadAndReallocatesForLargerPayload) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/8192,
                                 DataTableStorageMode::kShardedArena);
  EXPECT_EQ(storage.storage_mode(), DataTableStorageMode::kShardedArena);
  EXPECT_EQ(storage.TotalEntryCount(), 0u);
  EXPECT_EQ(storage.TotalLiveArenaBytes(), 0u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), 0u);

  DataValue medium_val;
  medium_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  medium_val.mutable_associated_data(0)->set_string_value("P");
  medium_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  medium_val.mutable_associated_data(1)->set_bytes_value(std::string(100, 'm'));

  EXPECT_SUCCESS(storage.Replace(kHash, {medium_val}, /*version_id=*/1));
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  const size_t live_medium = storage.TotalLiveArenaBytes();
  const size_t slab_medium = storage.TotalAllocatedArenaSlabBytes();
  EXPECT_GT(live_medium, kEntryArenaKeySize + 100u);
  EXPECT_EQ(slab_medium, kEntryArenaInitialSlabSize);

  std::vector<DataValueInternal> out_internal;
  EXPECT_SUCCESS(storage.Find(kHash, out_internal));
  ASSERT_EQ(out_internal.size(), 1u);
  EXPECT_EQ(out_internal[0].version_id(), 1u);
  EXPECT_THAT(out_internal[0].data_value(), EqualsProto(medium_val));

  // Overwrite in-place with a smaller payload: LiveBytes decreases, no new
  // arena entry is allocated, and slab capacity stays unchanged.
  DataValue small_val;
  small_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  small_val.mutable_associated_data(0)->set_string_value("E");
  small_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  small_val.mutable_associated_data(1)->set_bytes_value(std::string(20, 's'));

  EXPECT_SUCCESS(storage.Replace(kHash, {small_val}, /*version_id=*/2));
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  const size_t live_small = storage.TotalLiveArenaBytes();
  EXPECT_LT(live_small, live_medium);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), slab_medium);

  // Repeat smaller/equal-size overwrites enough times that cumulative written
  // bytes exceed the 4 KiB initial slab, proving in-place reuse does not
  // allocate additional slabs.
  const size_t iterations_to_exceed_slab =
      (kEntryArenaInitialSlabSize / live_small) + 10;
  for (size_t i = 0; i < iterations_to_exceed_slab; ++i) {
    EXPECT_SUCCESS(storage.Replace(kHash, {small_val}, /*version_id=*/2));
  }
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  EXPECT_EQ(storage.TotalLiveArenaBytes(), live_small);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), slab_medium);

  std::vector<DataValue> out;
  EXPECT_SUCCESS(storage.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(small_val)));

  out_internal.clear();
  EXPECT_SUCCESS(storage.Find(kHash, out_internal));
  ASSERT_EQ(out_internal.size(), 1u);
  EXPECT_EQ(out_internal[0].version_id(), 2u);
  EXPECT_THAT(out_internal[0].data_value(), EqualsProto(small_val));

  // Overwrite with a larger payload: old entry is marked dead and a new entry
  // is allocated in the arena.
  DataValue large_val;
  large_val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  large_val.mutable_associated_data(0)->set_string_value("A");
  large_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  large_val.mutable_associated_data(1)->set_bytes_value(std::string(250, 'l'));

  EXPECT_SUCCESS(storage.Replace(kHash, {large_val}, /*version_id=*/3));
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  const size_t live_large = storage.TotalLiveArenaBytes();
  EXPECT_GT(live_large, live_medium);

  out.clear();
  EXPECT_SUCCESS(storage.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(large_val)));

  out_internal.clear();
  EXPECT_SUCCESS(storage.Find(kHash, out_internal));
  ASSERT_EQ(out_internal.size(), 1u);
  EXPECT_EQ(out_internal[0].version_id(), 3u);
  EXPECT_THAT(out_internal[0].data_value(), EqualsProto(large_val));
}

TEST(MarkedDataTableStorageShardedArenaTest,
     PayloadSizeExceedingMaxUint16ReturnsValueSizeExceededError) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  DataValue valid_val;
  valid_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  valid_val.mutable_associated_data(0)->set_bytes_value("valid_gaia");
  EXPECT_SUCCESS(storage.Replace(kHash, {valid_val}, /*version_id=*/1));
  const size_t initial_live_bytes = storage.TotalLiveArenaBytes();

  // Construct a DataValue whose CompactAssociatedData exceeds 65,535 bytes.
  DataValue oversized_val;
  oversized_val.add_associated_data()->set_key(
      std::string(kEncryptedGaiaIdKey));
  oversized_val.mutable_associated_data(0)->set_bytes_value(
      std::string(66000, 'X'));

  EXPECT_THAT(storage.Replace(kHash2, {oversized_val}, /*version_id=*/1),
              ResultIs(FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED)));
  EXPECT_THAT(storage.Replace(kHash, {oversized_val}, /*version_id=*/2),
              ResultIs(FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED)));

  DataValueInternal oversized_internal;
  *oversized_internal.mutable_data_value() = oversized_val;
  oversized_internal.set_version_id(2);
  EXPECT_THAT(
      storage.Replace(kHash2,
                      absl::Span<const DataValueInternal>{oversized_internal}),
      ResultIs(FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED)));
  EXPECT_THAT(storage.Insert(kHash2, oversized_internal),
              ResultIs(FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED)));
  EXPECT_THAT(storage.Insert(kHash, oversized_internal),
              ResultIs(FailureExecutionResult(DATA_TABLE_VALUE_SIZE_EXCEEDED)));

  // Existing entry on kHash must remain intact and unmodified.
  EXPECT_EQ(storage.TotalEntryCount(), 1u);
  EXPECT_EQ(storage.TotalLiveArenaBytes(), initial_live_bytes);
  std::vector<DataValue> out;
  EXPECT_SUCCESS(storage.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(valid_val)));
}

TEST_P(MarkedDataTableStorageTest,
       MaxSingleVersionIdAndMixedVersionEntriesRoundTripAndFilterCorrectly) {
  constexpr uint32_t kMaxSingleVersionId = kMixedVersionId - 1;  // 254

  DataValue val_1;
  val_1.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val_1.mutable_associated_data(0)->set_bytes_value("v1");

  DataValue val_254;
  val_254.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val_254.mutable_associated_data(0)->set_bytes_value("v254");

  // 3-arg Replace with version_id == 1 and 254 (kMixedVersionId - 1).
  EXPECT_SUCCESS(data_table_.Replace(kHash, {val_1}, /*version_id=*/1));
  EXPECT_SUCCESS(data_table_.Replace(kHash2, {val_254},
                                     /*version_id=*/kMaxSingleVersionId));

  std::vector<DataValueInternal> internal_out;
  EXPECT_SUCCESS(data_table_.Find(kHash, internal_out));
  ASSERT_EQ(internal_out.size(), 1u);
  EXPECT_EQ(internal_out[0].version_id(), 1u);

  internal_out.clear();
  EXPECT_SUCCESS(data_table_.Find(kHash2, internal_out));
  ASSERT_EQ(internal_out.size(), 1u);
  EXPECT_EQ(internal_out[0].version_id(), kMaxSingleVersionId);

  // Keeping version 254 must erase kHash (version 1) and keep kHash2 (254).
  EXPECT_SUCCESS(data_table_.EraseUnmatchedVersions(
      kHash, /*version_id_to_keep=*/kMaxSingleVersionId));
  EXPECT_SUCCESS(data_table_.EraseUnmatchedVersions(
      kHash2, /*version_id_to_keep=*/kMaxSingleVersionId));

  std::vector<DataValue> out;
  EXPECT_THAT(
      data_table_.Find(kHash, out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_SUCCESS(data_table_.Find(kHash2, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(val_254)));

  // Mixed versions {1, 254} on the same key when keeping version 254:
  // only val_254 must survive.
  DataValueInternal internal_1;
  *internal_1.mutable_data_value() = val_1;
  internal_1.set_version_id(1);
  DataValueInternal internal_254;
  *internal_254.mutable_data_value() = val_254;
  internal_254.set_version_id(kMaxSingleVersionId);

  EXPECT_SUCCESS(data_table_.Replace(kHash, {internal_1, internal_254}));
  EXPECT_SUCCESS(data_table_.EraseUnmatchedVersions(
      kHash, /*version_id_to_keep=*/kMaxSingleVersionId));

  out.clear();
  EXPECT_SUCCESS(data_table_.Find(kHash, out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(val_254)));
}

TEST(MarkedDataTableStorageShardedArenaTest,
     ConcurrentReadersAndWritersOnSameShardSucceedWithoutDataRaces) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/64,
                                 DataTableStorageMode::kShardedArena);

  // Find 8 distinct 32-byte keys that all hash to the same shard as kHash.
  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::vector<std::string> same_shard_keys;
  same_shard_keys.reserve(8);
  constexpr int kMaxKeySearchCandidates = 1000000;
  for (int candidate = 0;
       same_shard_keys.size() < 8 && candidate < kMaxKeySearchCandidates;
       ++candidate) {
    std::string key = absl::StrFormat("same-shard-key-%017d", candidate);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    if (MarkedDataTableStorage::GetShardIndex(key) == target_shard) {
      same_shard_keys.push_back(std::move(key));
    }
  }
  ASSERT_EQ(same_shard_keys.size(), 8u);

  DataValue initial_val;
  initial_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  initial_val.mutable_associated_data(0)->set_bytes_value("initial");
  for (const std::string& key : same_shard_keys) {
    EXPECT_SUCCESS(storage.Replace(key, {initial_val}, /*version_id=*/1));
  }

  DataValue small_val;
  small_val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  small_val.mutable_associated_data(0)->set_bytes_value("small");

  std::vector<DataValue> large_vals(4);
  for (int t = 0; t < 4; ++t) {
    large_vals[t].add_associated_data()->set_key(
        std::string(kEncryptedGaiaIdKey));
    large_vals[t].mutable_associated_data(0)->set_bytes_value(
        std::string(120, static_cast<char>('A' + t)));
  }

  std::atomic<bool> stop{false};
  std::vector<std::thread> threads;

  // 4 writer threads performing Replace (smaller & larger payloads) and Erase.
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&, t]() {
      for (int iter = 0; iter < 200; ++iter) {
        const std::string& key =
            same_shard_keys[(iter + t) % same_shard_keys.size()];
        if (iter % 5 == 0) {
          storage.Erase(key);
          EXPECT_SUCCESS(storage.Replace(key, {small_val}, /*version_id=*/2));
        } else if (iter % 2 == 0) {
          EXPECT_SUCCESS(
              storage.Replace(key, {large_vals[t]}, /*version_id=*/3));
        } else {
          EXPECT_SUCCESS(storage.Replace(key, {small_val}, /*version_id=*/4));
        }
      }
    });
  }

  // 4 reader threads concurrently calling Find on the same shard's keys.
  for (int t = 0; t < 4; ++t) {
    threads.emplace_back([&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        for (const std::string& key : same_shard_keys) {
          std::vector<DataValue> out;
          ExecutionResult res = storage.Find(key, out);
          if (res.Successful()) {
            ASSERT_EQ(out.size(), 1u);
            EXPECT_THAT(
                out[0],
                AnyOf(EqualsProto(initial_val), EqualsProto(small_val),
                      EqualsProto(large_vals[0]), EqualsProto(large_vals[1]),
                      EqualsProto(large_vals[2]), EqualsProto(large_vals[3])));
          }
        }
      }
    });
  }

  for (int t = 0; t < 4; ++t) {
    threads[t].join();
  }
  stop.store(true, std::memory_order_relaxed);
  for (int t = 4; t < 8; ++t) {
    threads[t].join();
  }

  // Re-populate all 8 keys and verify final state.
  for (const std::string& key : same_shard_keys) {
    EXPECT_SUCCESS(storage.Replace(key, {initial_val}, /*version_id=*/5));
  }
  EXPECT_EQ(storage.TotalEntryCount(), same_shard_keys.size());
  for (const std::string& key : same_shard_keys) {
    std::vector<DataValue> out;
    EXPECT_SUCCESS(storage.Find(key, out));
    EXPECT_THAT(out, ElementsAre(EqualsProto(initial_val)));
  }
}

TEST(MarkedDataTableStorageShardedArenaTest,
     LoadAndRefreshCompactionMemoryFootprintTest) {
  EXPECT_EQ(MarkedDataTableStorage().storage_mode(),
            DataTableStorageMode::kPackedTbb);
  EXPECT_EQ(MarkedDataTableStorage(/*expected_entry_count=*/64).storage_mode(),
            DataTableStorageMode::kPackedTbb);

  constexpr size_t kNumEntries = 50000;
  constexpr size_t kChurnEntries = 5000;
  constexpr size_t kExpectedEntryBytes = kEntryArenaKeySize + 50;
  MarkedDataTableStorage storage(kNumEntries,
                                 DataTableStorageMode::kShardedArena);

  DataValue data_value;
  data_value.add_associated_data()->set_key(std::string(kPiiTypeKey));
  data_value.mutable_associated_data(0)->set_string_value("P");
  data_value.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  data_value.mutable_associated_data(1)->set_bytes_value(
      std::string(44, 'A'));  // 82-byte DataValue -> 50-byte compact payload

  const size_t raw_key_and_proto_total_bytes =
      kNumEntries * (kEntryArenaKeySize + data_value.ByteSizeLong());

  for (size_t i = 0; i < kNumEntries; ++i) {
    std::string key = absl::StrFormat("key-v1-%025zu", i);
    ASSERT_EQ(key.size(), kMarkedDataTableKeyLength);
    EXPECT_SUCCESS(storage.Replace(key, {data_value}, /*version_id=*/1));
  }
  storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1);

  EXPECT_EQ(storage.TotalEntryCount(), kNumEntries);
  // 82 bytes (32B key + 50B payload) in EntryArena vs 114 bytes raw.
  EXPECT_EQ(storage.TotalLiveArenaBytes(), kNumEntries * kExpectedEntryBytes);
  EXPECT_LT(storage.TotalLiveArenaBytes(), raw_key_and_proto_total_bytes);
  // TrimTailSlab / compaction sizes each shard's slab to exact live bytes.
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());

  // Refresh 90% existing keys (in-place overwrite) + 10% new keys (version 2).
  for (size_t i = kChurnEntries; i < kNumEntries + kChurnEntries; ++i) {
    std::string key = (i < kNumEntries) ? absl::StrFormat("key-v1-%025zu", i)
                                        : absl::StrFormat("key-v2-%025zu", i);
    EXPECT_SUCCESS(storage.Replace(key, {data_value}, /*version_id=*/2));
  }

  // Only the 10% new keys allocate additional arena bytes before compaction.
  EXPECT_EQ(storage.TotalLiveArenaBytes(),
            (kNumEntries + kChurnEntries) * kExpectedEntryBytes);

  const uint64_t removed =
      storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2);
  EXPECT_EQ(removed, kChurnEntries);
  EXPECT_EQ(storage.TotalEntryCount(), kNumEntries);
  EXPECT_EQ(storage.TotalLiveArenaBytes(), kNumEntries * kExpectedEntryBytes);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());
}

extern "C" int mallctl(const char* name, void* oldp, size_t* oldlenp,
                       void* newp, size_t newlen) __attribute__((weak));

namespace {

bool ReadJemallocDirtyPages(size_t& pdirty_out) {
  uint64_t epoch = 1;
  size_t epoch_sz = sizeof(epoch);
  if (mallctl("epoch", &epoch, &epoch_sz, &epoch, sizeof(epoch)) != 0) {
    return false;
  }
  size_t pdirty = 0;
  size_t pdirty_sz = sizeof(pdirty);
  if (mallctl("stats.arenas.4096.pdirty", &pdirty, &pdirty_sz, nullptr, 0) !=
      0) {
    return false;
  }
  pdirty_out = pdirty;
  return true;
}

void AllocateAndFreeWorkerBuffers() {
  // Allocate and free 4 MiB buffers (below jemalloc 5.x's 8 MiB
  // oversize_threshold) on a worker thread so a regular worker arena retains
  // dirty pages, simulating transient load worker buffers. Touch every page
  // through a volatile pointer so -O3 cannot elide the heap allocations.
  std::thread worker([]() {
    constexpr size_t kBufferBytes = 4u * 1024u * 1024u;
    constexpr size_t kPageBytes = 4096u;
    std::vector<char> buf1(kBufferBytes);
    std::vector<char> buf2(kBufferBytes);
    volatile char* p1 = buf1.data();
    volatile char* p2 = buf2.data();
    for (size_t i = 0; i < kBufferBytes; i += kPageBytes) {
      p1[i] = static_cast<char>(i);
      p2[i] = static_cast<char>(i + 1);
    }
  });
  worker.join();
}

}  // namespace

TEST(MarkedDataTableStorageShardedArenaTest,
     RemoveUnmatchedVersionsAndCompactPurgesJemallocOnNoOpRefresh) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  DataValue val;
  val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val.mutable_associated_data(0)->set_bytes_value("gaia_noop_refresh");

  // Initial load + finalize trims the tail slab to exact live bytes.
  EXPECT_SUCCESS(storage.Replace(kHash, {val}, /*version_id=*/1));
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1),
            0u);
  const size_t allocated_after_v1 = storage.TotalAllocatedArenaSlabBytes();

  // Identical re-export: overwrites in-place with 0 dead bytes and 0 slab
  // shrinkage (shards_with_freed_slabs == 0).
  EXPECT_SUCCESS(storage.Replace(kHash, {val}, /*version_id=*/2));

  if (mallctl == nullptr) {
    EXPECT_EQ(
        storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2),
        0u);
    EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), allocated_after_v1);
    GTEST_SKIP() << "jemalloc mallctl not linked in this build.";
  }

  AllocateAndFreeWorkerBuffers();

  size_t dirty_before = 0;
  ASSERT_TRUE(ReadJemallocDirtyPages(dirty_before))
      << "Expected jemalloc stats.arenas.4096.pdirty to be readable.";
  EXPECT_GT(dirty_before, 0u);

  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2),
            0u);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), allocated_after_v1);

  size_t dirty_after = 0;
  ASSERT_TRUE(ReadJemallocDirtyPages(dirty_after));
  EXPECT_LT(dirty_after, dirty_before);
}

TEST(MarkedDataTableStorageShardedArenaTest,
     PurgeUnusedMemoryFlushesTcacheAndPurgesWorkerDirtyPages) {
  if (mallctl == nullptr) {
    MarkedDataTableStorage::PurgeUnusedMemory();
    GTEST_SKIP() << "jemalloc mallctl not linked in this build.";
  }

  AllocateAndFreeWorkerBuffers();
  // Also allocate and free smaller buffers on the calling thread to exercise
  // thread.tcache.flush before arena purge.
  {
    std::vector<std::vector<char>> local_buffers;
    local_buffers.reserve(256);
    for (int i = 0; i < 256; ++i) {
      local_buffers.emplace_back(4096);
      volatile char* p = local_buffers.back().data();
      p[0] = static_cast<char>(i);
      p[4095] = static_cast<char>(i);
    }
  }

  size_t dirty_before = 0;
  ASSERT_TRUE(ReadJemallocDirtyPages(dirty_before))
      << "Expected jemalloc stats.arenas.4096.pdirty to be readable.";
  EXPECT_GT(dirty_before, 0u);

  MarkedDataTableStorage::PurgeUnusedMemory();

  size_t dirty_after = 0;
  ASSERT_TRUE(ReadJemallocDirtyPages(dirty_after));
  EXPECT_LT(dirty_after, dirty_before);
}

TEST(MarkedDataTableStorageShardedArenaTest,
     RemoveUnmatchedVersionsAndCompactSkipsCompactionBelowDeadByteThreshold) {
  MarkedDataTableStorage storage(/*expected_entry_count=*/0,
                                 DataTableStorageMode::kShardedArena);

  // Collect 200 distinct 32-byte keys mapping to the same shard.
  constexpr size_t kInitialKeys = 200;
  const size_t target_shard = MarkedDataTableStorage::GetShardIndex(kHash);
  std::vector<std::string> shard_keys;
  shard_keys.reserve(kInitialKeys);
  std::string candidate_key = "dead-thresh-key-0000000000000000";
  ASSERT_EQ(candidate_key.size(), kMarkedDataTableKeyLength);
  for (uint64_t candidate = 0; shard_keys.size() < kInitialKeys; ++candidate) {
    uint64_t n = candidate;
    for (size_t pos = kMarkedDataTableKeyLength - 1; pos >= 16; --pos) {
      candidate_key[pos] = static_cast<char>('0' + (n % 10));
      n /= 10;
    }
    if (MarkedDataTableStorage::GetShardIndex(candidate_key) == target_shard) {
      shard_keys.push_back(candidate_key);
    }
  }

  DataValue val;
  val.add_associated_data()->set_key(std::string(kPiiTypeKey));
  val.mutable_associated_data(0)->set_string_value("P");
  val.add_associated_data()->set_key(std::string(kEncryptedGaiaIdKey));
  val.mutable_associated_data(1)->set_bytes_value(std::string(44, 'A'));

  // 1. Initial load + finalize trims the tail slab within the 1/64 waste bound.
  for (size_t i = 0; i < kInitialKeys; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/1));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/1),
            0u);
  const size_t allocated_v1 = storage.TotalAllocatedArenaSlabBytes();
  EXPECT_GE(allocated_v1, storage.TotalLiveArenaBytes());
  EXPECT_LE((allocated_v1 - storage.TotalLiveArenaBytes()) * 64,
            storage.TotalLiveArenaBytes());

  // 2. Refresh dropping 1 of 200 keys (~0.5% dead bytes <= 1/64 threshold).
  // The shard must stay on the in-place TrimTailSlab() fast path rather than
  // reallocating the entire arena.
  for (size_t i = 1; i < kInitialKeys; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/2));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/2),
            1u);
  EXPECT_EQ(storage.TotalEntryCount(), kInitialKeys - 1);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(), allocated_v1);
  EXPECT_GT(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());

  std::vector<DataValue> out;
  EXPECT_THAT(
      storage.Find(shard_keys[0], out),
      ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  EXPECT_SUCCESS(storage.Find(shard_keys[1], out));
  EXPECT_THAT(out, ElementsAre(EqualsProto(val)));

  // 3. Refresh dropping 4 more keys (cumulative 5 dead vs 195 live = ~2.56% >
  // 1/64 threshold). Full compaction must now trigger and reclaim all dead
  // bytes.
  for (size_t i = 5; i < kInitialKeys; ++i) {
    EXPECT_SUCCESS(storage.Replace(shard_keys[i], {val}, /*version_id=*/3));
  }
  EXPECT_EQ(storage.RemoveUnmatchedVersionsAndCompact(/*version_id_to_keep=*/3),
            4u);
  EXPECT_EQ(storage.TotalEntryCount(), kInitialKeys - 5);
  EXPECT_EQ(storage.TotalAllocatedArenaSlabBytes(),
            storage.TotalLiveArenaBytes());

  for (size_t i = 0; i < 5; ++i) {
    out.clear();
    EXPECT_THAT(
        storage.Find(shard_keys[i], out),
        ResultIs(FailureExecutionResult(DATA_TABLE_ENTRY_DOES_NOT_EXIST)));
  }
  for (size_t i = 5; i < kInitialKeys; ++i) {
    out.clear();
    EXPECT_SUCCESS(storage.Find(shard_keys[i], out));
    EXPECT_THAT(out, ElementsAre(EqualsProto(val)));
  }
}
}  // namespace google::confidential_match
