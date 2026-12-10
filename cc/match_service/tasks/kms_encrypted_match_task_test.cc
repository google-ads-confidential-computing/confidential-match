// Copyright 2026 Google LLC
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

#include "cc/match_service/tasks/kms_encrypted_match_task.h"

#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/functional/bind_front.h"
#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "absl/strings/ascii.h"
#include "absl/strings/escaping.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "absl/synchronization/notification.h"
#include "absl/time/time.h"
#include "cc/core/async/async_context.h"
#include "cc/core/hash/mock_hasher.h"
#include "cc/core/logger/logger_interface.h"
#include "cc/core/test/utils/proto_test_utils.h"
#include "cc/match_service/crypto_client/crypto_key_interface.h"
#include "cc/match_service/crypto_client/mock_crypto_client.h"
#include "cc/match_service/crypto_client/mock_crypto_key.h"
#include "cc/match_service/error/error.h"
#include "cc/match_service/lookup_service_client/mock_lookup_service_client.h"
#include "gmock/gmock.h"
#include "google/protobuf/text_format.h"
#include "gtest/gtest.h"
#include "protos/match_service/backend/error.pb.h"
#include "protos/match_service/backend/match_service.pb.h"
#include "protos/match_service/backend/private_key_endpoints.pb.h"
#include "public/cpio/mock/metric_client/mock_metric_client.h"

namespace google::confidential_match::match_service {
namespace {

using ::absl_testing::IsOk;
using ::absl_testing::StatusIs;
using ::google::confidential_match::EncryptionKeyInfo;
using ::google::confidential_match::MockHasher;
using ::google::confidential_match::match_service::MockLookupServiceClient;
using ::google::confidential_match::match_service::backend::CompositeField;
using ::google::confidential_match::match_service::backend::Error;
using ::google::confidential_match::match_service::backend::ErrorReason;
using ::google::confidential_match::match_service::backend::Field;
using ::google::confidential_match::match_service::backend::FieldType;
using ::google::confidential_match::match_service::backend::
    LookupServiceRequest;
using ::google::confidential_match::match_service::backend::
    LookupServiceResponse;
using ::google::confidential_match::match_service::backend::MatchRequest;
using ::google::confidential_match::match_service::backend::MatchResponse;
using ::google::confidential_match::match_service::backend::PrivateKeyEndpoints;
using ::google::confidential_match::match_service::
    encrypted_match_task_internal::CheckDecryptionError;
using ::google::confidential_match::match_service::
    encrypted_match_task_internal::CountSubkeysForMatchKey;
using ::google::confidential_match::match_service::
    encrypted_match_task_internal::EncryptedMatchKey;
using ::google::confidential_match::match_service::
    encrypted_match_task_internal::KeyIndex;
using ::google::confidential_match::match_service::
    encrypted_match_task_internal::ReconstructAddressParts;
using ::google::protobuf::TextFormat;
using ::google::scp::core::test::EqualsProto;
using ::testing::_;
using ::testing::AnyNumber;
using ::testing::DoAll;
using ::testing::ElementsAre;
using ::testing::Invoke;
using ::testing::Pair;
using ::testing::Return;
using ::testing::UnorderedPointwise;

class KmsEncryptedMatchTaskTest : public ::testing::Test {
 protected:
  KmsEncryptedMatchTaskTest()
      : logger_(std::make_shared<Logger>(GlobalLogger())),
        mock_lookup_service_client_(
            std::make_unique<MockLookupServiceClient>()),
        mock_aead_crypto_client_(std::make_unique<MockCryptoClient>()),
        mock_hybrid_crypto_client_(std::make_unique<MockCryptoClient>()),
        mock_hasher_(std::make_unique<MockHasher>()),
        kms_encrypted_match_task_(
            mock_lookup_service_client_.get(), mock_aead_crypto_client_.get(),
            mock_hasher_.get(), mock_hybrid_crypto_client_.get(),
            PrivateKeyEndpoints(), /*metric_client=*/nullptr,
            /*metric_namespace=*/"",
            /*enable_encrypted_country_zip_code=*/true) {}

  std::shared_ptr<LoggerInterface> logger_;
  std::unique_ptr<MockLookupServiceClient> mock_lookup_service_client_;
  std::unique_ptr<MockCryptoClient> mock_aead_crypto_client_,
      mock_hybrid_crypto_client_;
  std::unique_ptr<MockHasher> mock_hasher_;
  KmsEncryptedMatchTask kms_encrypted_match_task_;
};

// Helper to mock the CryptoClient returning a specific mock key.
void MockGetCryptoKeySuccess(
    std::shared_ptr<MockCryptoKey> mock_key,
    AsyncContext<EncryptionKeyInfo, CryptoKeyInterface> context) noexcept {
  context.response = mock_key;
  context.Finish();
}

// Helper to mock a successful lookup call.
void MockLookupSuccess(const LookupServiceResponse& response,
                       AsyncContext<LookupServiceRequest,
                                    LookupServiceResponse>& context) noexcept {
  context.response = std::make_shared<LookupServiceResponse>(response);
  context.status = absl::OkStatus();
  context.Finish();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchSingleMatchedRecordSuccess) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));
  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2VtYWls"
            decrypted_key: "decrypted_email"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));
  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" } }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_EQ(ctx.response->matched_data_records(0)
                      .matched_keys(0)
                      .field()
                      .matched_field_info()
                      .field_value(),
                  "decrypted_email");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchSingleMatchedRecordHexSuccess) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_HEX
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "656e637279707465645f656d61696c"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));
  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2VtYWls"
            decrypted_key: "decrypted_email"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));
  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" } }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_EQ(ctx.response->matched_data_records(0)
                      .matched_keys(0)
                      .field()
                      .matched_field_info()
                      .field_value(),
                  "decrypted_email");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchSingleMatchedRecordInvalidEncodingReturnsError) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_HEX
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_fail_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.field().error_reason(),
                  backend::ERROR_REASON_DECODING_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchSingleMatchedRecordAssociatedDataSuccess) {
  AsyncContext<MatchRequest, MatchResponse> context(logger_);
  context.request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
        associated_data_types: ASSOCIATED_DATA_TYPE_FIRST_PARTY_IDENTIFIER
      )pb",
      context.request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));
  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            associated_data {
              key: "encrypted_gaia_id"
              bytes_value: "encrypted_bytes"
            }

          }
        }
      )pb",
      &mock_lookup_response));
  LookupServiceRequest expected_lookup_request;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2VtYWls"
            decrypted_key: "decrypted_email"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        associated_data_keys: "encrypted_gaia_id"
      )pb",
      &expected_lookup_request));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_request));
    MockLookupSuccess(mock_lookup_response, ctx);
  });
  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_EMAIL
                field_value: "decrypted_email"
              }
              matched_associated_data_indices: 0
            }
          }
        }
        matched_associated_data {
          first_party_identifier { id: "ZW5jcnlwdGVkX2J5dGVz" }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  context.callback = [&](auto& ctx) {
    ASSERT_THAT(ctx.status, IsOk());
    EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
    finished.Notify();
  };

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchMultipleRecordsGroupedByEncryptionKey) {
  auto request = std::make_shared<MatchRequest>();
  // request contains 3 records, 2 from one KEK and 1 using another
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_A_dek"
              kek_kms_resource_id: "key_A_kek"
              gcp_wrapped_key_info { wip_provider: "key_A_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_A_dek"
              kek_kms_resource_id: "key_A_kek"
              gcp_wrapped_key_info { wip_provider: "key_A_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzFfa2V5MA=="  # enc_rec1_key0
            }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_B_dek"
              kek_kms_resource_id: "key_B_kek"
              gcp_wrapped_key_info { wip_provider: "key_B_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzJfa2V5MA=="  # enc_rec2_key0
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key_a = std::make_shared<MockCryptoKey>();
  auto mock_key_b = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->wrapped_key_info().encrypted_dek() == "key_A_dek") {
          MockGetCryptoKeySuccess(mock_key_a, ctx);
        } else {
          MockGetCryptoKeySuccess(mock_key_b, ctx);
        }
      }));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_rec1_key0"))
      .WillOnce(Return("dec_rec1"));
  EXPECT_CALL(*mock_key_b, Decrypt("enc_rec2_key0"))
      .WillOnce(Return("dec_rec2"));
  LookupServiceResponse resp_group_a;  // Records 0 and 1
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzFfa2V5MA==" }
            metadata { key: "d" int_value: 1 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzFfa2V5MA==" } }
        }
      )pb",
      &resp_group_a));
  LookupServiceResponse resp_group_b;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzJfa2V5MA==" }
            metadata { key: "d" int_value: 2 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzJfa2V5MA==" } }
        }
      )pb",
      &resp_group_b));
  // Lookup Service: Expect 2 batched calls
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto& ctx) {
        // Distinguish based on the encryption key in the LookupRequest
        if (ctx.request->encryption_key().wrapped_key().encrypted_dek() ==
            "key_A_dek") {
          // Verify Group A has 2 records
          EXPECT_EQ(ctx.request->data_records_size(), 2);
          MockLookupSuccess(resp_group_a, ctx);
        } else if (ctx.request->encryption_key()
                       .wrapped_key()
                       .encrypted_dek() == "key_B_dek") {
          // Verify Group B has 1 record
          EXPECT_EQ(ctx.request->data_records_size(), 1);
          MockLookupSuccess(resp_group_b, ctx);
        } else {
          FAIL() << "Should be one of the two";
        }
      }));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        ASSERT_EQ(ctx.response->matched_data_records_size(), 3);
        // Verify Record 0 (Group A)
        EXPECT_EQ(ctx.response->matched_data_records(0)
                      .matched_keys(0)
                      .field()
                      .matched_field_info()
                      .field_value(),
                  "dec_rec0");
        // Verify Record 1 (Group A)
        EXPECT_EQ(ctx.response->matched_data_records(1)
                      .matched_keys(0)
                      .field()
                      .matched_field_info()
                      .field_value(),
                  "dec_rec1");
        // Verify Record 2 (Group B)
        EXPECT_EQ(ctx.response->matched_data_records(2)
                      .matched_keys(0)
                      .field()
                      .matched_field_info()
                      .field_value(),
                  "dec_rec2");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCompositeAddressSuccess) {
  // Tests the case when AreCountryAndZipEncrypted returns false (default): only
  // first and last name are encrypted.
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # "enc_first"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # "enc_last"
              }
              values {
                type: FIELD_TYPE_COUNTRY_CODE
                value: "US"  # Plaintext
              }
              values {
                type: FIELD_TYPE_ZIP_CODE
                value: "90210"  # Plaintext
              }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  // Expect decryption of First and Last Name.
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("RG9l"));
  // Hashed concatenated Address.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Sm9obg==RG9lus90210"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));
  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz"
            decrypted_key: "hashed_address"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));
  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
          }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_FIRST_NAME
                field_value: "Sm9obg=="
              }
              matched_field_info {
                field_type: FIELD_TYPE_LAST_NAME
                field_value: "RG9l"
              }
              matched_field_info {
                field_type: FIELD_TYPE_COUNTRY_CODE
                field_value: "US"
              }
              matched_field_info {
                field_type: FIELD_TYPE_ZIP_CODE
                field_value: "90210"
              }
            }
          }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCompositeAddressAllEncryptedSuccess) {
  // Tests the case when AreCountryAndZipEncrypted returns true: all address
  // fields (first name, last name, country code, zip code) are encrypted.
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # "enc_first"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # "enc_last"
              }
              values {
                type: FIELD_TYPE_COUNTRY_CODE
                value: "ZW5jX2NvdW50cnlfZW5jcnlwdGVkX2FkZHJlc3NfcGFydF8w"  # "enc_country_encrypted_address_part_0"
              }
              values {
                type: FIELD_TYPE_ZIP_CODE
                value: "ZW5jX3ppcF9jb2RlX2VuY3J5cHRlZF9hZGRyZXNzX3BhcnRfMA=="  # "enc_zip_code_encrypted_address_part_0"
              }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  // Expect decryption of all 4 parts.
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("RG9l"));
  EXPECT_CALL(*mock_key, Decrypt("enc_country_encrypted_address_part_0"))
      .WillOnce(Return("US"));
  EXPECT_CALL(*mock_key, Decrypt("enc_zip_code_encrypted_address_part_0"))
      .WillOnce(Return("90210"));
  // Hashed concatenated Address.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Sm9obg==RG9lus90210"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));
  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz"
            decrypted_key: "hashed_address"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));
  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
          }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_FIRST_NAME
                field_value: "Sm9obg=="
              }
              matched_field_info {
                field_type: FIELD_TYPE_LAST_NAME
                field_value: "RG9l"
              }
              matched_field_info {
                field_type: FIELD_TYPE_COUNTRY_CODE
                field_value: "US"
              }
              matched_field_info {
                field_type: FIELD_TYPE_ZIP_CODE
                field_value: "90210"
              }
            }
          }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchCompositeAddressAllEncryptedFlagDisabled) {
  // When enable_encrypted_country_zip_code is false, country and zip code are
  // not decrypted via KMS, only first name and last name are decrypted.
  KmsEncryptedMatchTask task_with_flag_disabled(
      mock_lookup_service_client_.get(), mock_aead_crypto_client_.get(),
      mock_hasher_.get(), mock_hybrid_crypto_client_.get(),
      PrivateKeyEndpoints(), /*metric_client=*/nullptr,
      /*metric_namespace=*/"",
      /*enable_encrypted_country_zip_code=*/false);

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # "enc_first"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # "enc_last"
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  // Only first name and last name are decrypted.
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("RG9l"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Sm9obg==RG9lus90210"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));

  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz"  # "encrypted_hashed_address"
            decrypted_key: "hashed_address"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
          }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_FIRST_NAME
                field_value: "Sm9obg=="
              }
              matched_field_info {
                field_type: FIELD_TYPE_LAST_NAME
                field_value: "RG9l"
              }
              matched_field_info {
                field_type: FIELD_TYPE_COUNTRY_CODE
                field_value: "US"
              }
              matched_field_info {
                field_type: FIELD_TYPE_ZIP_CODE
                field_value: "90210"
              }
            }
          }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        finished.Notify();
      },
      logger_);

  task_with_flag_disabled.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchCompositeAddressAllEncryptedDecryptionFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # "enc_first"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # "enc_last"
              }
              values {
                type: FIELD_TYPE_COUNTRY_CODE
                value: "ZW5jX2NvdW50cnlfZW5jcnlwdGVkX2FkZHJlc3NfcGFydF8w"  # "enc_country_encrypted_address_part_0"
              }
              values {
                type: FIELD_TYPE_ZIP_CODE
                value: "ZW5jX3ppcF9jb2RlX2VuY3J5cHRlZF9hZGRyZXNzX3BhcnRfMA=="  # "enc_zip_code_encrypted_address_part_0"
              }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("RG9l"));
  EXPECT_CALL(*mock_key, Decrypt("enc_country_encrypted_address_part_0"))
      .WillOnce(Return("US"));
  EXPECT_CALL(*mock_key, Decrypt("enc_zip_code_encrypted_address_part_0"))
      .WillOnce(Return(Status(Error::DECRYPTION_ERROR, "Decryption failed")));

  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_FAILED
              error_reason: ERROR_REASON_DECRYPTION_ERROR
              matched_field_info { field_type: FIELD_TYPE_FIRST_NAME }
              matched_field_info { field_type: FIELD_TYPE_LAST_NAME }
              matched_field_info { field_type: FIELD_TYPE_COUNTRY_CODE }
              matched_field_info { field_type: FIELD_TYPE_ZIP_CODE }
            }
          }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchCompositeAddressPartialEncryptionFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values { type: FIELD_TYPE_FIRST_NAME value: "ZW5jX2ZpcnN0XzA=" }
              values { type: FIELD_TYPE_LAST_NAME value: "ZW5jX2xhc3RfMA==" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values { type: FIELD_TYPE_FIRST_NAME value: "ZW5jX2ZpcnN0XzE=" }
              values { type: FIELD_TYPE_LAST_NAME value: "ZW5jX2xhc3RfMQ==" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90211" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));

  EXPECT_CALL(*mock_key, Decrypt("enc_first_0"))
      .WillOnce(Return("dec_first_0"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last_0")).WillOnce(Return("dec_last_0"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first_1"))
      .WillOnce(Return("dec_first_1"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last_1")).WillOnce(Return("dec_last_1"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("dec_first_0dec_last_0us90210"))
      .WillOnce(Return("hashed_address_0"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("dec_first_1dec_last_1us90211"))
      .WillOnce(Return("hashed_address_1"));

  EXPECT_CALL(*mock_key, Encrypt("hashed_address_0"))
      .WillOnce(Return(Status(Error::ENCRYPTION_ERROR, "Encryption failed")));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address_1"))
      .WillOnce(Return("enc_hash_1"));

  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jX2hhc2hfMQ=="
            decrypted_key: "hashed_address_1"
          }
          metadata { key: "d" int_value: 1 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX2hhc2hfMQ==" }
            metadata { key: "d" int_value: 1 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX2hhc2hfMQ==" } }
        }
      )pb",
      &mock_lookup_resp));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_FAILED
              error_reason: ERROR_REASON_ENCRYPTION_ERROR
              matched_field_info { field_type: FIELD_TYPE_FIRST_NAME }
              matched_field_info { field_type: FIELD_TYPE_LAST_NAME }
              matched_field_info { field_type: FIELD_TYPE_COUNTRY_CODE }
              matched_field_info { field_type: FIELD_TYPE_ZIP_CODE }
            }
          }
        }
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_FIRST_NAME
                field_value: "dec_first_1"
              }
              matched_field_info {
                field_type: FIELD_TYPE_LAST_NAME
                field_value: "dec_last_1"
              }
              matched_field_info {
                field_type: FIELD_TYPE_COUNTRY_CODE
                field_value: "US"
              }
              matched_field_info {
                field_type: FIELD_TYPE_ZIP_CODE
                field_value: "90211"
              }
            }
          }
        }
      )pb",
      &expected_match_response));

  bool done = false;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        done = true;
      },
      logger_);

  kms_encrypted_match_task_.Match(context);

  EXPECT_TRUE(done);
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCompositeAddressHexSuccess) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_HEX
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "456e637279707465644669727374"  # "EncryptedFirst"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "456e637279707465644c617374"  # "EncryptedLast"
              }
              values {
                type: FIELD_TYPE_COUNTRY_CODE
                value: "US"  # Plaintext
              }
              values {
                type: FIELD_TYPE_ZIP_CODE
                value: "90210"  # Plaintext
              }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  // Expect decryption of First and Last Name.
  EXPECT_CALL(*mock_key, Decrypt("EncryptedFirst"))
      .WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("EncryptedLast")).WillOnce(Return("RG9l"));
  // Hashed concatenated Address.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Sm9obg==RG9lus90210"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));
  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz"
            decrypted_key: "hashed_address"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));
  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
          }
        }
      )pb",
      &mock_lookup_resp));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });
  MatchResponse expected_match_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        matched_data_records {
          matched_keys {
            composite_field {
              status: STATUS_SUCCESS_MATCHED
              matched_field_info {
                field_type: FIELD_TYPE_FIRST_NAME
                field_value: "Sm9obg=="
              }
              matched_field_info {
                field_type: FIELD_TYPE_LAST_NAME
                field_value: "RG9l"
              }
              matched_field_info {
                field_type: FIELD_TYPE_COUNTRY_CODE
                field_value: "US"
              }
              matched_field_info {
                field_type: FIELD_TYPE_ZIP_CODE
                field_value: "90210"
              }
            }
          }
        }
      )pb",
      &expected_match_response));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        EXPECT_THAT(*ctx.response, EqualsProto(expected_match_response));
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithCryptoKeyRetrievalFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "fail_dek"
            kek_kms_resource_id: "fail_kek"
            gcp_wrapped_key_info { wip_provider: "fail_wip" }
          }
        }
        data_records {
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
      )pb",
      request.get()));
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([](auto ctx) {
        ctx.status = Status(Error::WRAPPED_KEY_FETCHING_ERROR,
                            "Received error from KMS client when trying to "
                            "decrypt the wrapped DEK.");
        ctx.Finish();
      });
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_fail_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.field().error_reason(),
                  backend::ERROR_REASON_WRAPPED_KEY_FETCHING_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithCryptoKeyRetrievalPartialFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "fail_dek"
              kek_kms_resource_id: "fail_kek"
              gcp_wrapped_key_info { wip_provider: "fail_wip" }
            }
          }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
      )pb",
      request.get()));

  auto mock_valid_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->wrapped_key_info().encrypted_dek() == "fail_dek") {
          ctx.status = Status(Error::DEK_DECRYPTION_ERROR,
                              "Failed to decrypt the wrapped DEK.");
          ctx.Finish();
        } else {
          MockGetCryptoKeySuccess(mock_valid_key, ctx);
        }
      }));
  EXPECT_CALL(*mock_valid_key, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));
  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 1 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
      )pb",
      &mock_lookup_response));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke([&](auto& ctx) {
        EXPECT_EQ(ctx.request->data_records_size(), 1);
        MockLookupSuccess(mock_lookup_response, ctx);
      }));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_fail_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.field().error_reason(),
                  backend::ERROR_REASON_DEK_DECRYPTION_ERROR);
        const auto& matched_pass_key =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(matched_pass_key.field().status(),
                  backend::STATUS_SUCCESS_MATCHED);
        EXPECT_EQ(matched_pass_key.field().matched_field_info().field_value(),
                  "dec_rec0");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchInputDecodingPartialFailureFieldLevel) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "Pl8-"  # Invalid Base64 for MATCH_KEY_ENCODING_BASE64
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  // Decryption should only be called for the valid one
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2VtYWls"
            decrypted_key: "decrypted_email"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" } }
        }
      )pb",
      &mock_lookup_resp));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  bool done = false;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        // Verify Record 0 is valid
        const auto& valid_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(valid_key.field().matched_field_info().field_value(),
                  "decrypted_email");
        EXPECT_NE(valid_key.field().status(), backend::STATUS_FAILED);

        // Verify Record 1 is failed with decoding error
        const auto& failed_key =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(failed_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(failed_key.field().error_reason(),
                  backend::ERROR_REASON_DECODING_ERROR);
        done = true;
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  EXPECT_TRUE(done);
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchInputDecodingCompositePartialFailureFieldLevel) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "Pl8-"  # Invalid Base64
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jcnlwdGVkX2VtYWls"  # Valid Base64
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  LookupServiceRequest expected_lookup_req;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        key_format: KEY_FORMAT_HASHED_ENCRYPTED
        hash_info { hash_type: HASH_TYPE_SHA_256 }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          lookup_key {
            key: "ZW5jcnlwdGVkX2VtYWls"
            decrypted_key: "decrypted_email"
          }
          metadata { key: "d" int_value: 0 }
          metadata { key: "m" int_value: 0 }
        }
      )pb",
      &expected_lookup_req));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" } }
        }
      )pb",
      &mock_lookup_resp));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    EXPECT_THAT(*ctx.request, EqualsProto(expected_lookup_req));
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  bool done = false;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        // Verify Record 0 is valid
        const auto& valid_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(valid_key.field().matched_field_info().field_value(),
                  "decrypted_email");
        EXPECT_NE(valid_key.field().status(), backend::STATUS_FAILED);

        // Verify Record 1 (Composite) is failed with decoding error
        const auto& failed_key =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(failed_key.composite_field().status(),
                  backend::STATUS_FAILED);
        EXPECT_EQ(failed_key.composite_field().error_reason(),
                  backend::ERROR_REASON_DECODING_ERROR);
        done = true;
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  EXPECT_TRUE(done);
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchWithCryptoKeyRetrievalNewErrorsPartialFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "fail_dek_permission"
              kek_kms_resource_id: "fail_kek"
              gcp_wrapped_key_info { wip_provider: "fail_wip" }
            }
          }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "fail_dek_quota"
              kek_kms_resource_id: "fail_kek"
              gcp_wrapped_key_info { wip_provider: "fail_wip" }
            }
          }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "fail_dek_wrapped"
              kek_kms_resource_id: "fail_kek"
              gcp_wrapped_key_info { wip_provider: "fail_wip" }
            }
          }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
      )pb",
      request.get()));

  auto mock_valid_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(4)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->wrapped_key_info().encrypted_dek() ==
            "fail_dek_permission") {
          ctx.status = Status(Error::CUSTOMER_KEY_PERMISSION_DENIED,
                              "Permission Denied");
          ctx.Finish();
        } else if (ctx.request->wrapped_key_info().encrypted_dek() ==
                   "fail_dek_quota") {
          ctx.status = Status(Error::CUSTOMER_QUOTA_EXCEEDED, "Quota Exceeded");
          ctx.Finish();
        } else if (ctx.request->wrapped_key_info().encrypted_dek() ==
                   "fail_dek_wrapped") {
          ctx.status =
              Status(Error::WRAPPED_KEY_FETCHING_ERROR, "Fetching Error");
          ctx.Finish();
        } else {
          MockGetCryptoKeySuccess(mock_valid_key, ctx);
        }
      }));

  EXPECT_CALL(*mock_valid_key, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));

  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 3 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
      )pb",
      &mock_lookup_response));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke([&](auto& ctx) {
        EXPECT_EQ(ctx.request->data_records_size(), 1);
        MockLookupSuccess(mock_lookup_response, ctx);
      }));

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());

        // Record 0: Permission Denied
        const auto& matched_fail_key_0 =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key_0.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key_0.field().error_reason(),
                  backend::ERROR_REASON_CUSTOMER_KEY_PERMISSION_DENIED);

        // Record 1: Quota Exceeded
        const auto& matched_fail_key_1 =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(matched_fail_key_1.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key_1.field().error_reason(),
                  backend::ERROR_REASON_CUSTOMER_QUOTA_EXCEEDED);

        // Record 2: Wrapped Key Fetching Error
        const auto& matched_fail_key_2 =
            ctx.response->matched_data_records(2).matched_keys(0);
        EXPECT_EQ(matched_fail_key_2.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key_2.field().error_reason(),
                  backend::ERROR_REASON_WRAPPED_KEY_FETCHING_ERROR);

        // Record 3: Success
        const auto& matched_pass_key =
            ctx.response->matched_data_records(3).matched_keys(0);
        EXPECT_EQ(matched_pass_key.field().status(),
                  backend::STATUS_SUCCESS_MATCHED);
        EXPECT_EQ(matched_pass_key.field().matched_field_info().field_value(),
                  "dec_rec0");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest,
       MatchWithCoordinatorKeyRetrievalFailurePartialFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        data_records {
          encryption_key { coordinator_key { key_id: "fail_fetch" } }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key { coordinator_key { key_id: "fail_invalid" } }
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
        data_records {
          encryption_key { coordinator_key { key_id: "valid_key" } }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
      )pb",
      request.get()));

  auto mock_valid_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .Times(3)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->coordinator_key_info().key_id() == "fail_fetch") {
          ctx.status = Status(Error::COORDINATOR_KEY_FETCHING_ERROR,
                              "Coordinator Key Fetching Error");
          ctx.Finish();
        } else if (ctx.request->coordinator_key_info().key_id() ==
                   "fail_invalid") {
          ctx.status =
              Status(Error::INVALID_COORDINATOR_KEY, "Invalid Coordinator Key");
          ctx.Finish();
        } else {
          MockGetCryptoKeySuccess(mock_valid_key, ctx);
        }
      }));

  EXPECT_CALL(*mock_valid_key, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));

  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 2 }  # Index of valid_key record
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
      )pb",
      &mock_lookup_response));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke([&](auto& ctx) {
        EXPECT_EQ(ctx.request->data_records_size(), 1);
        MockLookupSuccess(mock_lookup_response, ctx);
      }));

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());

        // Record 0: Coordinator Key Fetching Error
        const auto& matched_fail_key_0 =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key_0.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key_0.field().error_reason(),
                  backend::ERROR_REASON_COORDINATOR_KEY_FETCHING_ERROR);

        // Record 1: Invalid Coordinator Key
        const auto& matched_fail_key_1 =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(matched_fail_key_1.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key_1.field().error_reason(),
                  backend::ERROR_REASON_INVALID_COORDINATOR_KEY);

        // Record 2: Success
        const auto& matched_pass_key =
            ctx.response->matched_data_records(2).matched_keys(0);
        EXPECT_EQ(matched_pass_key.field().status(),
                  backend::STATUS_SUCCESS_MATCHED);
        EXPECT_EQ(matched_pass_key.field().matched_field_info().field_value(),
                  "dec_rec0");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithDecryptionFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "fail_dek"
            kek_kms_resource_id: "fail_kek"
            gcp_wrapped_key_info { wip_provider: "fail_wip" }
          }
        }
        data_records {
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt(_))
      .WillOnce(Return(Status(Error::DECRYPTION_ERROR,
                              "Tink AEAD failed to decrypt ciphertext.")));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_fail_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_fail_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.field().error_reason(),
                  backend::ERROR_REASON_DECRYPTION_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithDecryptionPartialFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "fail_dek"
            kek_kms_resource_id: "fail_kek"
            gcp_wrapped_key_info { wip_provider: "fail_wip" }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
        data_records {
          match_keys { field { type: FIELD_TYPE_EMAIL value: "ZW5j" } }
        }
      )pb",
      request.get()));
  auto mock_valid_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_valid_key, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));
  auto mock_fail_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_fail_key, Decrypt(_))
      .WillOnce(Return(Status(Error::DECRYPTION_ERROR,
                              "Tink AEAD failed to decrypt ciphertext.")));
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->wrapped_key_info().encrypted_dek() == "fail_dek") {
          MockGetCryptoKeySuccess(mock_fail_key, ctx);
        } else {
          MockGetCryptoKeySuccess(mock_valid_key, ctx);
        }
      }));
  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
      )pb",
      &mock_lookup_response));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke([&](auto& ctx) {
        EXPECT_EQ(ctx.request->data_records_size(), 1);
        MockLookupSuccess(mock_lookup_response, ctx);
      }));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_pass_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_pass_key.field().status(),
                  backend::STATUS_SUCCESS_MATCHED);
        EXPECT_EQ(matched_pass_key.field().matched_field_info().field_value(),
                  "dec_rec0");
        const auto& matched_fail_key =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(matched_fail_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.field().error_reason(),
                  backend::ERROR_REASON_DECRYPTION_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithDecryptionPartialCompositeFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # "enc_first"
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # "enc_last"
              }
              values {
                type: FIELD_TYPE_COUNTRY_CODE
                value: "US"  # Plaintext
              }
              values {
                type: FIELD_TYPE_ZIP_CODE
                value: "90210"  # Plaintext
              }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_key, Decrypt("enc_rec0_key0")).WillOnce(Return("dec_rec0"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last"))
      .WillOnce(Return(Status(Error::DECRYPTION_ERROR,
                              "Tink AEAD failed to decrypt ciphertext.")));
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
      )pb",
      &mock_lookup_response));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke([&](auto& ctx) {
        EXPECT_EQ(ctx.request->data_records_size(), 1);
        MockLookupSuccess(mock_lookup_response, ctx);
      }));
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_pass_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_pass_key.field().status(),
                  backend::STATUS_SUCCESS_MATCHED);
        EXPECT_EQ(matched_pass_key.field().matched_field_info().field_value(),
                  "dec_rec0");
        const auto& matched_fail_key =
            ctx.response->matched_data_records(1).matched_keys(0);
        EXPECT_EQ(matched_fail_key.composite_field().status(),
                  backend::STATUS_FAILED);
        EXPECT_EQ(matched_fail_key.composite_field().error_reason(),
                  backend::ERROR_REASON_DECRYPTION_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCoordinatorKeyUsesHybridClient) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key { coordinator_key { key_id: "test_key_id" } }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  // Should call mock_hybrid_crypto_client, NOT mock_aead_crypto_client_
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync).Times(0);

  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  LookupServiceResponse mock_lookup_resp;
  auto* lookup_result = mock_lookup_resp.add_lookup_results();
  lookup_result->set_status(backend::LookupResult::STATUS_SUCCESS);
  auto* client_record = lookup_result->mutable_client_data_record();
  auto* meta_d = client_record->add_metadata();
  meta_d->set_key("d");
  meta_d->set_int_value(0);
  auto* meta_m = client_record->add_metadata();
  meta_m->set_key("m");
  meta_m->set_int_value(0);

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCoordinatorKeyPopulatesCoordinatorInfo) {
  PrivateKeyEndpoints endpoints;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        endpoints {
          endpoint: "endpoint_1"
          account_identity: "identity_1"
          gcp_wip_provider: "wip_1"
          gcp_cloud_function_url: "url_1"
        }
        endpoints {
          endpoint: "endpoint_2"
          account_identity: "identity_2"
          gcp_wip_provider: "wip_2"
          gcp_cloud_function_url: "url_2"
        }
      )pb",
      &endpoints));

  KmsEncryptedMatchTask task(mock_lookup_service_client_.get(),
                             mock_aead_crypto_client_.get(), mock_hasher_.get(),
                             mock_hybrid_crypto_client_.get(), endpoints);

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key { coordinator_key { key_id: "test_key_id" } }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](AsyncContext<EncryptionKeyInfo, CryptoKeyInterface> ctx) {
        EXPECT_EQ(ctx.request->coordinator_key_info().key_id(), "test_key_id");
        MockGetCryptoKeySuccess(mock_key, ctx);
      });

  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    // Verify LookupRequest has coordinator info too
    EXPECT_EQ(ctx.request->encryption_key().coordinator_key().key_id(),
              "test_key_id");
    ASSERT_EQ(
        ctx.request->encryption_key().coordinator_key().coordinator_info_size(),
        2);
    EXPECT_EQ(ctx.request->encryption_key()
                  .coordinator_key()
                  .coordinator_info(0)
                  .key_service_endpoint(),
              "endpoint_1");
    EXPECT_EQ(ctx.request->encryption_key()
                  .coordinator_key()
                  .coordinator_info(0)
                  .kms_wip_provider(),
              "wip_1");
    EXPECT_EQ(ctx.request->encryption_key()
                  .coordinator_key()
                  .coordinator_info(0)
                  .key_service_audience_url(),
              "url_1");

    LookupServiceResponse mock_lookup_resp;
    auto* lookup_result = mock_lookup_resp.add_lookup_results();
    lookup_result->set_status(backend::LookupResult::STATUS_SUCCESS);
    auto* client_record = lookup_result->mutable_client_data_record();
    auto* meta_d = client_record->add_metadata();
    meta_d->set_key("d");
    meta_d->set_int_value(0);
    auto* meta_m = client_record->add_metadata();
    meta_m->set_key("m");
    meta_m->set_int_value(0);
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        finished.Notify();
      },
      logger_);

  task.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCompositeAddressPreservesCasingSuccess) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values { type: FIELD_TYPE_FIRST_NAME value: "ZW5jX2ZpcnN0" }
              values { type: FIELD_TYPE_LAST_NAME value: "ZW5jX2xhc3Q=" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "uS" }
              values { type: FIELD_TYPE_ZIP_CODE value: "9021" }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Sm9obg=="));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("RG9l"));

  // Both country code and zip code should be lowercased in the hash input,
  // and US zip code should be zero-padded to 5 digits (09021).
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Sm9obg==RG9lus09021"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));

  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
          }
        }
      )pb",
      &mock_lookup_response));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    MockLookupSuccess(mock_lookup_response, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& info = ctx.response->matched_data_records(0)
                               .matched_keys(0)
                               .composite_field()
                               .matched_field_info();
        // Values in the response should match the original request casing.
        EXPECT_EQ(info[2].field_value(), "uS");
        EXPECT_EQ(info[3].field_value(), "9021");
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, RecordsKeyFetchingMetrics) {
  google::scp::cpio::MockMetricClient mock_metric_client;
  KmsEncryptedMatchTask task_with_metrics(
      mock_lookup_service_client_.get(), mock_aead_crypto_client_.get(),
      mock_hasher_.get(), mock_hybrid_crypto_client_.get(),
      PrivateKeyEndpoints(), &mock_metric_client, "test_namespace");

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        data_records {
          encryption_key { coordinator_key { key_id: "key_A_id" } }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzBfa2V5MA=="  # enc_rec0_key0
            }
          }
        }
        data_records {
          encryption_key { coordinator_key { key_id: "key_B_id" } }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX3JlYzFfa2V5MA=="  # enc_rec1_key0
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key_a = std::make_shared<MockCryptoKey>();
  auto mock_key_b = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto ctx) {
        if (ctx.request->coordinator_key_info().key_id() == "key_A_id") {
          absl::SleepFor(absl::Milliseconds(10));  // Simulate latency
          MockGetCryptoKeySuccess(mock_key_a, ctx);
        } else {
          absl::SleepFor(absl::Milliseconds(50));  // Simulate latency
          MockGetCryptoKeySuccess(mock_key_b, ctx);
        }
      }));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_rec0_key0"))
      .WillOnce(Return("dec_rec0"));
  EXPECT_CALL(*mock_key_b, Decrypt("enc_rec1_key0"))
      .WillOnce(Return("dec_rec1"));

  LookupServiceResponse resp_group_a_and_b;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzBfa2V5MA==" } }
        }
        lookup_results {
          status: STATUS_SUCCESS
          client_data_record {
            lookup_key { key: "ZW5jX3JlYzFfa2V5MA==" }
            metadata { key: "d" int_value: 1 }
            metadata { key: "m" int_value: 0 }
          }
          matched_data_records { lookup_key { key: "ZW5jX3JlYzFfa2V5MA==" } }
        }
      )pb",
      &resp_group_a_and_b));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly(Invoke([&](auto& ctx) {
        LookupServiceResponse response;
        if (ctx.request->encryption_key().coordinator_key().key_id() ==
            "key_A_id") {
          *response.add_lookup_results() = resp_group_a_and_b.lookup_results(0);
        } else {
          *response.add_lookup_results() = resp_group_a_and_b.lookup_results(1);
        }
        MockLookupSuccess(response, ctx);
      }));

  int count_metrics_received = 0;
  std::vector<int64_t> latencies_recorded;
  EXPECT_CALL(mock_metric_client, PutMetrics)
      .Times(4)
      .WillRepeatedly([&](auto& ctx) {
        ctx.result = scp::core::SuccessExecutionResult();
        const auto& metrics = ctx.request->metrics();
        ASSERT_EQ(metrics.size(), 1);
        const auto& metric = metrics.at(0);
        EXPECT_EQ(metric.labels().at("EncryptionType"), "COORDINATOR_KEY");
        EXPECT_EQ(metric.labels().at("Application"), "APPLICATION_ECL");
        EXPECT_EQ(metric.labels().at("MatchKeyFormat"),
                  "MATCH_KEY_FORMAT_HASHED_ENCRYPTED");
        if (metric.name() == "KeyFetchingRequestCount") {
          EXPECT_EQ(metric.value(), "1");
          count_metrics_received++;
        } else if (metric.name() == "KeyFetchingRequestLatency") {
          EXPECT_FALSE(metric.value().empty());
          int64_t latency_ms = 0;
          EXPECT_TRUE(absl::SimpleAtoi(metric.value(), &latency_ms));
          latencies_recorded.push_back(latency_ms);
        } else {
          FAIL() << "Unexpected metric: " << metric.name();
        }
      });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      std::move(request),
      [&](AsyncContext<MatchRequest, MatchResponse>& context) {
        EXPECT_TRUE(context.status.ok());
        finished.Notify();
      },
      logger_);

  task_with_metrics.Match(context);
  finished.WaitForNotification();

  EXPECT_EQ(count_metrics_received, 2);
  ASSERT_EQ(latencies_recorded.size(), 2);
  // Key Group A sleeps for 10ms -> latency >= 10ms.
  // Key Group B sleeps for 50ms -> latency >= 50ms.
  EXPECT_GE(latencies_recorded[0], 10);
  EXPECT_GE(latencies_recorded[1], 50);
  EXPECT_GT(latencies_recorded[1], latencies_recorded[0]);
}

TEST_F(KmsEncryptedMatchTaskTest, RecordsKeyFetchingErrorMetrics) {
  google::scp::cpio::MockMetricClient mock_metric_client;
  KmsEncryptedMatchTask task_with_metrics(
      mock_lookup_service_client_.get(), mock_aead_crypto_client_.get(),
      mock_hasher_.get(), mock_hybrid_crypto_client_.get(),
      PrivateKeyEndpoints(), &mock_metric_client, "test_namespace");

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));

  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(
          [](AsyncContext<EncryptionKeyInfo, CryptoKeyInterface> context) {
            context.status = absl::InternalError("fetching fail");
            context.Finish();
          });

  bool has_count = false;
  bool has_latency = false;
  bool has_error = false;
  EXPECT_CALL(mock_metric_client, PutMetrics)
      .Times(3)
      .WillRepeatedly([&has_count, &has_latency, &has_error](auto& ctx) {
        ctx.result = scp::core::SuccessExecutionResult();
        const auto& metrics = ctx.request->metrics();
        ASSERT_EQ(metrics.size(), 1);
        const auto& metric = metrics.at(0);
        if (metric.name() == "KeyFetchingRequestCount") {
          EXPECT_EQ(metric.value(), "1");
          has_count = true;
        } else if (metric.name() == "KeyFetchingRequestLatency") {
          EXPECT_FALSE(metric.value().empty());
          has_latency = true;
        } else if (metric.name() == "KeyFetchingRequestErrorCount") {
          EXPECT_EQ(metric.value(), "1");
          EXPECT_EQ(metric.labels().at("BackendError"), "UNKNOWN_ERROR");
          has_error = true;
        } else {
          FAIL() << "Unexpected metric: " << metric.name();
        }
      });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      std::move(request),
      [&](AsyncContext<MatchRequest, MatchResponse>& context) {
        finished.Notify();
      },
      logger_);

  task_with_metrics.Match(context);
  finished.WaitForNotification();

  EXPECT_TRUE(has_count);
  EXPECT_TRUE(has_latency);
  EXPECT_TRUE(has_error);
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithLookupServiceCryptoError) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_FAILED
          error_response: "Crypto error occurred Code: 2415853572"
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
        }
      )pb",
      &mock_lookup_resp));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_key.field().error_reason(),
                  backend::ERROR_REASON_LOOKUP_SERVICE_CRYPTO_ERROR);
        EXPECT_TRUE(
            matched_key.field().matched_field_info().field_value().empty());
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchCompositeWithLookupServiceCryptoError) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values { type: FIELD_TYPE_FIRST_NAME value: "ZW5jX2ZpcnN0" }
              values { type: FIELD_TYPE_LAST_NAME value: "ZW5jX2xhc3Q=" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("Doe"));

  // Country code should be lower-cased in the hash input.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("JohnDoeus90210"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hashed_address"));

  LookupServiceResponse mock_lookup_response;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_FAILED
          error_response: "Crypto error occurred Code: 2415853572"
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2hhc2hlZF9hZGRyZXNz" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
        }
      )pb",
      &mock_lookup_response));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    MockLookupSuccess(mock_lookup_response, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_key.composite_field().status(),
                  backend::STATUS_FAILED);
        EXPECT_EQ(matched_key.composite_field().error_reason(),
                  backend::ERROR_REASON_LOOKUP_SERVICE_CRYPTO_ERROR);
        for (const auto& info :
             matched_key.composite_field().matched_field_info()) {
          EXPECT_TRUE(info.field_value().empty());
        }
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST_F(KmsEncryptedMatchTaskTest, MatchWithLookupServiceGenericError) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jcnlwdGVkX2VtYWls"  # "encrypted_email"
            }
          }
        }
      )pb",
      request.get()));
  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key));
  EXPECT_CALL(*mock_key, Decrypt("encrypted_email"))
      .WillOnce(Return("decrypted_email"));

  LookupServiceResponse mock_lookup_resp;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        lookup_results {
          status: STATUS_FAILED
          error_response: "Some generic error"
          client_data_record {
            lookup_key { key: "ZW5jcnlwdGVkX2VtYWls" }
            metadata { key: "d" int_value: 0 }
            metadata { key: "m" int_value: 0 }
          }
        }
      )pb",
      &mock_lookup_resp));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup).WillOnce([&](auto& ctx) {
    MockLookupSuccess(mock_lookup_resp, ctx);
  });

  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        ASSERT_THAT(ctx.status, IsOk());
        const auto& matched_key =
            ctx.response->matched_data_records(0).matched_keys(0);
        EXPECT_EQ(matched_key.field().status(), backend::STATUS_FAILED);
        EXPECT_EQ(matched_key.field().error_reason(),
                  backend::ERROR_REASON_INTERNAL_ERROR);
        finished.Notify();
      },
      logger_);

  kms_encrypted_match_task_.Match(context);
  finished.WaitForNotification();
}

TEST(EncryptedMatchTaskInternalTest, ReconstructAddressPartsSuccess) {
  std::vector<std::pair<FieldType, absl::string_view>> decrypted_fields = {
      {FieldType::FIELD_TYPE_FIRST_NAME, "John"},
      {FieldType::FIELD_TYPE_LAST_NAME, "Doe"},
  };

  CompositeField composite_field;
  auto* f1 = composite_field.add_values();
  f1->set_type(FieldType::FIELD_TYPE_COUNTRY_CODE);
  f1->set_value("US");
  auto* f2 = composite_field.add_values();
  f2->set_type(FieldType::FIELD_TYPE_ZIP_CODE);
  f2->set_value("94043");
  auto* f3 = composite_field.add_values();
  f3->set_type(FieldType::FIELD_TYPE_FIRST_NAME);
  f3->set_value("placeholder1");
  auto* f4 = composite_field.add_values();
  f4->set_type(FieldType::FIELD_TYPE_LAST_NAME);
  f4->set_value("placeholder2");

  std::vector<std::string> decrypted_parts(4);
  EXPECT_THAT(ReconstructAddressParts(decrypted_fields, composite_field,
                                      decrypted_parts),
              IsOk());
  EXPECT_EQ(decrypted_parts[0], "John");
  EXPECT_EQ(decrypted_parts[1], "Doe");
  EXPECT_EQ(decrypted_parts[2], "US");
  EXPECT_EQ(decrypted_parts[3], "94043");
}

TEST(EncryptedMatchTaskInternalTest,
     ReconstructAddressPartsAllFieldsEncryptedSuccess) {
  std::vector<std::pair<FieldType, absl::string_view>> decrypted_fields = {
      {FieldType::FIELD_TYPE_FIRST_NAME, "John"},
      {FieldType::FIELD_TYPE_LAST_NAME, "Doe"},
      {FieldType::FIELD_TYPE_COUNTRY_CODE, "US"},
      {FieldType::FIELD_TYPE_ZIP_CODE, "94043"},
  };

  CompositeField composite_field;
  auto* f1 = composite_field.add_values();
  f1->set_type(FieldType::FIELD_TYPE_COUNTRY_CODE);
  f1->set_value("placeholder_country");
  auto* f2 = composite_field.add_values();
  f2->set_type(FieldType::FIELD_TYPE_ZIP_CODE);
  f2->set_value("placeholder_zip");
  auto* f3 = composite_field.add_values();
  f3->set_type(FieldType::FIELD_TYPE_FIRST_NAME);
  f3->set_value("placeholder_first");
  auto* f4 = composite_field.add_values();
  f4->set_type(FieldType::FIELD_TYPE_LAST_NAME);
  f4->set_value("placeholder_last");

  std::vector<std::string> decrypted_parts(4);
  EXPECT_THAT(ReconstructAddressParts(decrypted_fields, composite_field,
                                      decrypted_parts),
              IsOk());
  EXPECT_EQ(decrypted_parts[0], "John");
  EXPECT_EQ(decrypted_parts[1], "Doe");
  EXPECT_EQ(decrypted_parts[2], "US");
  EXPECT_EQ(decrypted_parts[3], "94043");
}

TEST(EncryptedMatchTaskInternalTest,
     ReconstructAddressPartsInvalidDecryptedFieldCount) {
  std::vector<std::pair<FieldType, absl::string_view>> decrypted_fields = {
      {FieldType::FIELD_TYPE_FIRST_NAME, "John"},
  };
  CompositeField composite_field;
  std::vector<std::string> decrypted_parts(4);
  EXPECT_THAT(ReconstructAddressParts(decrypted_fields, composite_field,
                                      decrypted_parts),
              StatusIs(absl::StatusCode::kInternal));
}

TEST(EncryptedMatchTaskInternalTest,
     ReconstructAddressPartsInvalidCompositeFieldSize) {
  std::vector<std::pair<FieldType, absl::string_view>> decrypted_fields = {
      {FieldType::FIELD_TYPE_FIRST_NAME, "John"},
      {FieldType::FIELD_TYPE_LAST_NAME, "Doe"},
  };
  CompositeField composite_field;
  composite_field.add_values()->set_type(FieldType::FIELD_TYPE_FIRST_NAME);
  std::vector<std::string> decrypted_parts(4);
  EXPECT_THAT(ReconstructAddressParts(decrypted_fields, composite_field,
                                      decrypted_parts),
              StatusIs(absl::StatusCode::kInternal));
}

TEST(EncryptedMatchTaskInternalTest, ReconstructAddressPartsDuplicateFields) {
  std::vector<std::pair<FieldType, absl::string_view>> decrypted_fields = {
      {FieldType::FIELD_TYPE_FIRST_NAME, "John"},
      {FieldType::FIELD_TYPE_FIRST_NAME, "Johnny"},
  };
  CompositeField composite_field;
  composite_field.add_values()->set_type(FieldType::FIELD_TYPE_FIRST_NAME);
  composite_field.add_values()->set_type(FieldType::FIELD_TYPE_LAST_NAME);
  composite_field.add_values()->set_type(FieldType::FIELD_TYPE_COUNTRY_CODE);
  composite_field.add_values()->set_type(FieldType::FIELD_TYPE_ZIP_CODE);

  std::vector<std::string> decrypted_parts(4);
  EXPECT_THAT(ReconstructAddressParts(decrypted_fields, composite_field,
                                      decrypted_parts),
              StatusIs(absl::StatusCode::kInternal));
}

TEST(EncryptedMatchTaskInternalTest, CountSubkeysForMatchKeyEmptyKeys) {
  std::vector<EncryptedMatchKey> keys;
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 0), 0);
}

TEST(EncryptedMatchTaskInternalTest, CountSubkeysForMatchKeyOutOfBounds) {
  std::vector<EncryptedMatchKey> keys = {
      EncryptedMatchKey{.key_index = KeyIndex{0, 0}},
  };
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 1), 0);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 5), 0);
}

TEST(EncryptedMatchTaskInternalTest, CountSubkeysForMatchKeySingleSubkey) {
  std::vector<EncryptedMatchKey> keys = {
      EncryptedMatchKey{.key_index = KeyIndex{0, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{0, 1}},
      EncryptedMatchKey{.key_index = KeyIndex{1, 0}},
  };
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 0), 1);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 1), 1);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 2), 1);
}

TEST(EncryptedMatchTaskInternalTest, CountSubkeysForMatchKeyMultipleSubkeys) {
  std::vector<EncryptedMatchKey> keys = {
      EncryptedMatchKey{.key_index = KeyIndex{0, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{0, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{0, 1}},
      EncryptedMatchKey{.key_index = KeyIndex{1, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{1, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{1, 0}},
      EncryptedMatchKey{.key_index = KeyIndex{1, 0}},
  };
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 0), 2);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 1), 1);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 2), 1);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 3), 4);
  EXPECT_EQ(CountSubkeysForMatchKey(keys, 4), 3);
}

TEST_F(KmsEncryptedMatchTaskTest, CheckDecryptionErrorAllSucceeded) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_FIRST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_LAST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_COUNTRY_CODE},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_ZIP_CODE},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {"John", "Doe",
                                                                "US", "94043"};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            std::nullopt);
}

TEST_F(KmsEncryptedMatchTaskTest, CheckDecryptionErrorCountryAndZipFailedOnly) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_FIRST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_LAST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_COUNTRY_CODE},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_ZIP_CODE},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {
      "John", "Doe",
      Status(Error::DECRYPTION_ERROR, "failed to decrypt country"),
      Status(Error::DECRYPTION_ERROR, "failed to decrypt zip")};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            backend::ERROR_REASON_INTERNAL_ERROR_PROCESSING_COUNTRY_ZIP_CODE);
}

TEST_F(KmsEncryptedMatchTaskTest, CheckDecryptionErrorOnlyCountryCodeFailed) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_FIRST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_LAST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_COUNTRY_CODE},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_ZIP_CODE},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {
      "John", "Doe",
      Status(Error::DECRYPTION_ERROR, "failed to decrypt country"), "94043"};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            backend::ERROR_REASON_DECRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskTest, CheckDecryptionErrorOnlyZipCodeFailed) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_FIRST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_LAST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_COUNTRY_CODE},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_ZIP_CODE},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {
      "John", "Doe", "US",
      Status(Error::DECRYPTION_ERROR, "failed to decrypt zip")};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            backend::ERROR_REASON_DECRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskTest,
       CheckDecryptionErrorFirstNameAndCountryAndZipFailed) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_FIRST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_LAST_NAME},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_COUNTRY_CODE},
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_ZIP_CODE},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {
      Status(Error::DECRYPTION_ERROR, "failed to decrypt first name"), "Doe",
      Status(Error::DECRYPTION_ERROR, "failed to decrypt country"),
      Status(Error::DECRYPTION_ERROR, "failed to decrypt zip")};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            backend::ERROR_REASON_DECRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskTest, CheckDecryptionErrorSingleFieldFailed) {
  std::vector<EncryptedMatchKey> sub_keys = {
      EncryptedMatchKey{.field_type = FieldType::FIELD_TYPE_EMAIL},
  };
  std::vector<absl::StatusOr<std::string>> decrypted_results = {
      Status(Error::DECRYPTION_ERROR, "failed to decrypt email")};
  EXPECT_EQ(CheckDecryptionError(sub_keys, decrypted_results, logger_.get()),
            backend::ERROR_REASON_DECRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskTest, HashedPiiValidationDisabledByDefault) {
  EXPECT_FALSE(kms_encrypted_match_task_.IsHashedPiiValidationEnabled());
}

TEST_F(KmsEncryptedMatchTaskTest, HashedPiiValidationCanBeEnabled) {
  KmsEncryptedMatchTask task(mock_lookup_service_client_.get(),
                             mock_aead_crypto_client_.get(), mock_hasher_.get(),
                             mock_hybrid_crypto_client_.get(),
                             PrivateKeyEndpoints(), /*metric_client=*/nullptr,
                             /*metric_namespace=*/"",
                             /*enable_encrypted_country_zip_code=*/true,
                             /*enable_hashed_pii_validation=*/true);
  EXPECT_TRUE(task.IsHashedPiiValidationEnabled());
}

// The ciphertext of the single-field match key in
// KmsEncryptedMatchTaskSingleFieldTest.
constexpr absl::string_view kCiphertext = "ciphertext";
// A valid Base64 SHA-256 hash, which is detected as hashed.
constexpr absl::string_view kHashedValue =
    "BqJA0RzCAWdtqXb3tJNBGB/RgNo3y+QKd0MsCjZsgMM=";

class KmsEncryptedMatchTaskSingleFieldTest : public KmsEncryptedMatchTaskTest {
 protected:
  // Runs a match for a request with one single-field match key of
  // `field_type`, whose ciphertext `kCiphertext` decrypts to
  // `decrypted_value` with `mock_key_`. Lookup Service matches every lookup
  // key. Sets `lookup_request_` to the request sent to Lookup Service, if
  // any, and returns the match response.
  MatchResponse RunSingleFieldMatch(FieldType field_type,
                                    absl::string_view decrypted_value,
                                    bool enable_auto_detection) {
    std::shared_ptr<MatchRequest> request =
        CreateRequest(enable_auto_detection);
    AddSingleField(*request->add_data_records(), field_type, kCiphertext,
                   decrypted_value);
    return RunMatch(request);
  }

  // Returns a request whose match keys are all encrypted with the same key,
  // with plaintext PII auto-detection set to `enable_auto_detection`.
  static std::shared_ptr<MatchRequest> CreateRequest(
      bool enable_auto_detection) {
    auto request = std::make_shared<MatchRequest>();
    EXPECT_TRUE(TextFormat::ParseFromString(
        R"pb(
          application: APPLICATION_ECL
          match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
          key_encoding: MATCH_KEY_ENCODING_BASE64
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
        )pb",
        request.get()));
    request->mutable_match_request_options()
        ->set_enable_encrypted_plaintext_pii_auto_detection(
            enable_auto_detection);
    return request;
  }

  // Adds a single-field match key of `field_type` to `data_record`, whose
  // `ciphertext` decrypts to `decrypted_value` with `mock_key_`.
  void AddSingleField(backend::DataRecord& data_record, FieldType field_type,
                      absl::string_view ciphertext,
                      absl::string_view decrypted_value) {
    Field* field = data_record.add_match_keys()->mutable_field();
    field->set_type(field_type);
    field->set_value(absl::Base64Escape(ciphertext));
    EXPECT_CALL(*mock_key_, Decrypt(ciphertext))
        .WillOnce(Return(std::string(decrypted_value)));
  }

  // Runs a match for `request`, whose match keys are decrypted with
  // `mock_key_`. Lookup Service matches every lookup key. Sets
  // `lookup_request_` to the request sent to Lookup Service, if any, and
  // returns the match response.
  MatchResponse RunMatch(std::shared_ptr<MatchRequest> request) {
    EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
        .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key_));
    EXPECT_CALL(*mock_lookup_service_client_, Lookup)
        .Times(AnyNumber())
        .WillRepeatedly([this](auto& ctx) {
          lookup_request_ = *ctx.request;
          LookupServiceResponse lookup_response;
          for (const auto& record : ctx.request->data_records()) {
            auto* result = lookup_response.add_lookup_results();
            result->set_status(backend::LookupResult::STATUS_SUCCESS);
            *result->mutable_client_data_record() = record;
            result->add_matched_data_records()->mutable_lookup_key()->set_key(
                record.lookup_key().key());
          }
          MockLookupSuccess(lookup_response, ctx);
        });

    MatchResponse response;
    absl::Notification finished;
    AsyncContext<MatchRequest, MatchResponse> context(
        request,
        [&](auto& ctx) {
          EXPECT_THAT(ctx.status, IsOk());
          if (ctx.response != nullptr) {
            response = *ctx.response;
          }
          finished.Notify();
        },
        logger_);
    kms_encrypted_match_task_.Match(context);
    finished.WaitForNotification();
    return response;
  }

  // Returns the matched value of the match key in `response`.
  static std::string GetMatchedValue(const MatchResponse& response) {
    return response.matched_data_records(0)
        .matched_keys(0)
        .field()
        .matched_field_info()
        .field_value();
  }

  std::shared_ptr<MockCryptoKey> mock_key_ = std::make_shared<MockCryptoKey>();
  LookupServiceRequest lookup_request_;
};

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       ForwardsEmailUntouchedWhenAutoDetectionIsDisabled) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash).Times(0);
  EXPECT_CALL(*mock_key_, Encrypt).Times(0);

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, "John.Doe@Example.com",
                          /*enable_auto_detection=*/false);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape(kCiphertext));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "John.Doe@Example.com");
  EXPECT_EQ(GetMatchedValue(response), "John.Doe@Example.com");
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest, ForwardsHashedEmailUntouched) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash).Times(0);
  EXPECT_CALL(*mock_key_, Encrypt).Times(0);

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, kHashedValue,
                          /*enable_auto_detection=*/true);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape(kCiphertext));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            kHashedValue);
  EXPECT_EQ(GetMatchedValue(response), kHashedValue);
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest, ForwardsHashedPhoneUntouched) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash).Times(0);
  EXPECT_CALL(*mock_key_, Encrypt).Times(0);

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_PHONE, kHashedValue,
                          /*enable_auto_detection=*/true);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape(kCiphertext));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            kHashedValue);
  EXPECT_EQ(GetMatchedValue(response), kHashedValue);
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       NormalizesHashesAndEncryptsPlaintextEmail) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return("hashed_email"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_email"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, " John.Doe@Example.com",
                          /*enable_auto_detection=*/true);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "hashed_email");
  // The match response holds the hash, never the plaintext.
  EXPECT_EQ(GetMatchedValue(response), "hashed_email");
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       NormalizesHashesAndEncryptsPlaintextPhoneWithoutCountryCodeHint) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+6502530000"))
      .WillOnce(Return("hashed_phone"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_phone"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_PHONE, "(650) 253-0000",
                          /*enable_auto_detection=*/true);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "hashed_phone");
  EXPECT_EQ(GetMatchedValue(response), "hashed_phone");
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       HashesUnknownFormatEmailWithoutNormalizing) {
  // A value without '@' is neither a hash nor a plaintext email, and SCP
  // cannot normalize it, so it is hashed as is.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Not An Email"))
      .WillOnce(Return("hashed_value"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_value"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, "Not An Email",
                          /*enable_auto_detection=*/true);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "hashed_value");
  EXPECT_EQ(GetMatchedValue(response), "hashed_value");
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       FailsMatchKeyWhenHashEncryptionFails) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return("hashed_email"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_email"))
      .WillOnce(Return(Status(Error::ENCRYPTION_ERROR, "encryption failure")));

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, "John.Doe@Example.com",
                          /*enable_auto_detection=*/true);

  EXPECT_EQ(lookup_request_.data_records_size(), 0);
  const backend::MatchedField& matched_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(matched_field.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_field.error_reason(),
            backend::ERROR_REASON_ENCRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest, FailsMatchKeyWhenHashingFails) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return(absl::InternalError("hash failure")));
  EXPECT_CALL(*mock_key_, Encrypt).Times(0);

  MatchResponse response =
      RunSingleFieldMatch(FieldType::FIELD_TYPE_EMAIL, "John.Doe@Example.com",
                          /*enable_auto_detection=*/true);

  EXPECT_EQ(lookup_request_.data_records_size(), 0);
  const backend::MatchedField& matched_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(matched_field.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_field.error_reason(), backend::ERROR_REASON_INTERNAL_ERROR);
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       NormalizesPlaintextEmailWithRequestNormalizerOptions) {
  std::shared_ptr<MatchRequest> request =
      CreateRequest(/*enable_auto_detection=*/true);
  request->mutable_match_request_options()
      ->mutable_user_data_normalizer_options()
      ->mutable_email_normalizer_options()
      ->set_strip_parts_after_plus_sign(false);
  AddSingleField(*request->add_data_records(), FieldType::FIELD_TYPE_EMAIL,
                 kCiphertext, "John.Doe+tag@gmail.com");
  // With the default options, the "+tag" part would be stripped.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("johndoe+tag@gmail.com"))
      .WillOnce(Return("hashed_email"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_email"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunMatch(request);

  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "hashed_email");
  EXPECT_EQ(GetMatchedValue(response), "hashed_email");
}

TEST_F(KmsEncryptedMatchTaskSingleFieldTest,
       FailedMatchKeyDoesNotAffectOtherKeyInSameKeyGroup) {
  std::shared_ptr<MatchRequest> request =
      CreateRequest(/*enable_auto_detection=*/true);
  backend::DataRecord* data_record = request->add_data_records();
  AddSingleField(*data_record, FieldType::FIELD_TYPE_EMAIL, "ciphertext_0",
                 "John.Doe@Example.com");
  AddSingleField(*data_record, FieldType::FIELD_TYPE_EMAIL, "ciphertext_1",
                 "Jane.Roe@Example.com");
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return("hashed_email_0"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("jane.roe@example.com"))
      .WillOnce(Return("hashed_email_1"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_email_0"))
      .WillOnce(Return("encrypted_hash_0"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_email_1"))
      .WillOnce(Return(Status(Error::ENCRYPTION_ERROR, "encryption failure")));

  MatchResponse response = RunMatch(request);

  // Only the key whose hash was encrypted is looked up, and it still matches.
  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().key(),
            absl::Base64Escape("encrypted_hash_0"));
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            "hashed_email_0");
  EXPECT_EQ(GetMatchedValue(response), "hashed_email_0");
  const backend::MatchedField& failed_field =
      response.matched_data_records(0).matched_keys(1).field();
  EXPECT_EQ(failed_field.status(), backend::STATUS_FAILED);
  EXPECT_EQ(failed_field.error_reason(),
            backend::ERROR_REASON_ENCRYPTION_ERROR);
}

// A valid hex SHA-256 hash, which is detected as hashed but has a different
// length than `kHashedValue`.
constexpr absl::string_view kHexHashedValue =
    "06a240d11cc201676da976f7b49341181fd180da37cbe40a77432c0a366c80c3";

// The decrypted parts of a composite address in a request.
struct AddressInput {
  std::string first_name;
  std::string last_name;
  std::string country_code;
  std::string zip_code;
};

class KmsEncryptedMatchTaskCompositeAddressTest
    : public KmsEncryptedMatchTaskTest {
 protected:
  // Runs a match for a request with one composite address in data record 0,
  // whose names (and, if `encrypt_country_zip_code` is true, also its country
  // and zip code) are encrypted with `mock_key_` and decrypt to the values in
  // `address`. Data record 1 holds an email whose ciphertext decrypts to the
  // hashed `kHashedValue`. Lookup Service matches every lookup key. Sets
  // `lookup_request_` to the request sent to Lookup Service, if any, and
  // returns the match response.
  MatchResponse RunAddressMatch(const AddressInput& address,
                                bool encrypt_country_zip_code,
                                bool enable_auto_detection) {
    auto request = std::make_shared<MatchRequest>();
    EXPECT_TRUE(TextFormat::ParseFromString(
        R"pb(
          application: APPLICATION_ECL
          match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
          key_encoding: MATCH_KEY_ENCODING_BASE64
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
        )pb",
        request.get()));
    *request->mutable_match_request_options()
         ->mutable_user_data_normalizer_options() = normalizer_options_;
    request->mutable_match_request_options()
        ->set_enable_encrypted_plaintext_pii_auto_detection(
            enable_auto_detection);

    CompositeField* composite_field = request->add_data_records()
                                          ->add_match_keys()
                                          ->mutable_composite_field();
    composite_field->set_type(backend::COMPOSITE_FIELD_TYPE_ADDRESS);
    AddEncryptedValue(FieldType::FIELD_TYPE_FIRST_NAME, "enc_first",
                      address.first_name, *composite_field);
    AddEncryptedValue(FieldType::FIELD_TYPE_LAST_NAME, "enc_last",
                      address.last_name, *composite_field);
    if (encrypt_country_zip_code) {
      // Encrypted country and zip codes are detected by their ciphertext
      // length, so their ciphertexts must be long enough.
      AddEncryptedValue(FieldType::FIELD_TYPE_COUNTRY_CODE,
                        "enc_country_encrypted_address_part_0",
                        address.country_code, *composite_field);
      AddEncryptedValue(FieldType::FIELD_TYPE_ZIP_CODE,
                        "enc_zip_code_encrypted_address_part_0",
                        address.zip_code, *composite_field);
    } else {
      Field* country = composite_field->add_values();
      country->set_type(FieldType::FIELD_TYPE_COUNTRY_CODE);
      country->set_value(address.country_code);
      Field* zip = composite_field->add_values();
      zip->set_type(FieldType::FIELD_TYPE_ZIP_CODE);
      zip->set_value(address.zip_code);
    }

    Field* email =
        request->add_data_records()->add_match_keys()->mutable_field();
    email->set_type(FieldType::FIELD_TYPE_EMAIL);
    email->set_value(absl::Base64Escape("enc_email"));
    EXPECT_CALL(*mock_key_, Decrypt("enc_email"))
        .WillOnce(Return(std::string(kHashedValue)));

    EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
        .WillOnce(absl::bind_front(MockGetCryptoKeySuccess, mock_key_));
    EXPECT_CALL(*mock_lookup_service_client_, Lookup)
        .Times(AnyNumber())
        .WillRepeatedly([this](auto& ctx) {
          lookup_request_ = *ctx.request;
          LookupServiceResponse lookup_response;
          for (const auto& record : ctx.request->data_records()) {
            auto* result = lookup_response.add_lookup_results();
            result->set_status(backend::LookupResult::STATUS_SUCCESS);
            *result->mutable_client_data_record() = record;
            result->add_matched_data_records()->mutable_lookup_key()->set_key(
                record.lookup_key().key());
          }
          MockLookupSuccess(lookup_response, ctx);
        });

    MatchResponse response;
    absl::Notification finished;
    AsyncContext<MatchRequest, MatchResponse> context(
        request,
        [&](auto& ctx) {
          EXPECT_THAT(ctx.status, IsOk());
          if (ctx.response != nullptr) {
            response = *ctx.response;
          }
          finished.Notify();
        },
        logger_);
    kms_encrypted_match_task_.Match(context);
    finished.WaitForNotification();
    return response;
  }

  // Adds a value of `field_type` to `composite_field` whose ciphertext
  // `ciphertext` decrypts to `plaintext` with `mock_key_`.
  void AddEncryptedValue(FieldType field_type, absl::string_view ciphertext,
                         absl::string_view plaintext,
                         CompositeField& composite_field) {
    Field* field = composite_field.add_values();
    field->set_type(field_type);
    field->set_value(absl::Base64Escape(ciphertext));
    EXPECT_CALL(*mock_key_, Decrypt(ciphertext))
        .WillOnce(Return(std::string(plaintext)));
  }

  // Returns the lookup record sent for the address in data record 0.
  const backend::LookupDataRecord* FindAddressLookupRecord() const {
    for (const auto& record : lookup_request_.data_records()) {
      for (const auto& metadata : record.metadata()) {
        if (metadata.key() == "d" && metadata.int_value() == 0) {
          return &record;
        }
      }
    }
    return nullptr;
  }

  // Returns the matched values of the address in `response`, in the order
  // [first_name, last_name, country_code, zip_code].
  static std::vector<std::string> GetMatchedAddressValues(
      const MatchResponse& response) {
    std::vector<std::string> values;
    for (const auto& info : response.matched_data_records(0)
                                .matched_keys(0)
                                .composite_field()
                                .matched_field_info()) {
      values.push_back(info.field_value());
    }
    return values;
  }

  std::shared_ptr<MockCryptoKey> mock_key_ = std::make_shared<MockCryptoKey>();
  backend::UserDataNormalizerOptions normalizer_options_;
  LookupServiceRequest lookup_request_;
};

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       NormalizesOnlyCountryAndZipCodeWhenAutoDetectionIsDisabled) {
  // Match Service's existing country and zip code normalization is used, and
  // the names are not normalized or hashed.
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("Mr. JohnDoeusa501"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch({"Mr. John", "Doe", "USA", "501"},
                                           /*encrypt_country_zip_code=*/false,
                                           /*enable_auto_detection=*/false);

  const backend::LookupDataRecord* record = FindAddressLookupRecord();
  ASSERT_NE(record, nullptr);
  EXPECT_EQ(record->lookup_key().key(), absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(record->lookup_key().decrypted_key(), "hashed_address");
  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre("Mr. John", "Doe", "USA", "501"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       KeepsExistingNormalizationForHashedAddress) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(absl::StrCat(
                                 kHashedValue, kHashedValue, "usa501")))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch(
      {std::string(kHashedValue), std::string(kHashedValue), "USA", "501"},
      /*encrypt_country_zip_code=*/true, /*enable_auto_detection=*/true);

  const backend::LookupDataRecord* record = FindAddressLookupRecord();
  ASSERT_NE(record, nullptr);
  EXPECT_EQ(record->lookup_key().key(), absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(record->lookup_key().decrypted_key(), "hashed_address");
  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre(kHashedValue, kHashedValue, "USA", "501"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       NormalizesAndHashesPlaintextAddressWithPlaintextCountryAndZipCode) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  // The 9-digit US zip code is truncated to 5 digits.
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch(
      {"Mr. John", " DOE ", "USA", "94043-1234"},
      /*encrypt_country_zip_code=*/false, /*enable_auto_detection=*/true);

  const backend::LookupDataRecord* record = FindAddressLookupRecord();
  ASSERT_NE(record, nullptr);
  EXPECT_EQ(record->lookup_key().key(), absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(record->lookup_key().decrypted_key(), "hashed_address");
  // The match response holds the name hashes, never the plaintext names.
  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre("hashed_first", "hashed_last", "us", "94043"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       NormalizesAndHashesPlaintextAddressWithEncryptedCountryAndZipCode) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  // The US zip code is zero-padded to 5 digits.
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus00501"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch(
      {"John", "Doe", "United States", "501"},
      /*encrypt_country_zip_code=*/true, /*enable_auto_detection=*/true);

  const backend::LookupDataRecord* record = FindAddressLookupRecord();
  ASSERT_NE(record, nullptr);
  EXPECT_EQ(record->lookup_key().key(), absl::Base64Escape("encrypted_hash"));
  EXPECT_EQ(record->lookup_key().decrypted_key(), "hashed_address");
  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre("hashed_first", "hashed_last", "us", "00501"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       AppliesNameNormalizerOptionsToPlaintextAddress) {
  normalizer_options_.mutable_name_normalizer_options()
      ->set_strip_common_prefixes(false);
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("mr. john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch({"Mr. John", "Doe", "US", "94043"},
                                           /*encrypt_country_zip_code=*/false,
                                           /*enable_auto_detection=*/true);

  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre("hashed_first", "hashed_last", "us", "94043"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       HashesNamesOfUnknownFormatAddress) {
  // Names that are both valid hashes of different lengths are of unknown
  // format, so they are normalized and hashed like plaintext names.
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash(absl::AsciiStrToLower(kHashedValue)))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(kHexHashedValue))
      .WillOnce(Return("hashed_last"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return("encrypted_hash"));

  MatchResponse response = RunAddressMatch(
      {std::string(kHashedValue), std::string(kHexHashedValue), "US", "94043"},
      /*encrypt_country_zip_code=*/false, /*enable_auto_detection=*/true);

  EXPECT_THAT(GetMatchedAddressValues(response),
              ElementsAre("hashed_first", "hashed_last", "us", "94043"));
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       FailsOnlyAddressWhenAddressHashEncryptionFails) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("hashed_address"));
  EXPECT_CALL(*mock_key_, Encrypt("hashed_address"))
      .WillOnce(Return(Status(Error::ENCRYPTION_ERROR, "encryption failure")));

  MatchResponse response = RunAddressMatch({"John", "Doe", "US", "94043"},
                                           /*encrypt_country_zip_code=*/false,
                                           /*enable_auto_detection=*/true);

  // Only the hashed email is looked up.
  EXPECT_EQ(FindAddressLookupRecord(), nullptr);
  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            kHashedValue);
  const backend::MatchedCompositeField& matched_address =
      response.matched_data_records(0).matched_keys(0).composite_field();
  EXPECT_EQ(matched_address.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_address.error_reason(),
            backend::ERROR_REASON_ENCRYPTION_ERROR);
}

TEST_F(KmsEncryptedMatchTaskCompositeAddressTest,
       FailsOnlyAddressWhenNameHashingFails) {
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return(absl::InternalError("hash failure")));
  EXPECT_CALL(*mock_key_, Encrypt).Times(0);

  MatchResponse response = RunAddressMatch({"John", "Doe", "US", "94043"},
                                           /*encrypt_country_zip_code=*/false,
                                           /*enable_auto_detection=*/true);

  EXPECT_EQ(FindAddressLookupRecord(), nullptr);
  ASSERT_EQ(lookup_request_.data_records_size(), 1);
  EXPECT_EQ(lookup_request_.data_records(0).lookup_key().decrypted_key(),
            kHashedValue);
  const backend::MatchedCompositeField& matched_address =
      response.matched_data_records(0).matched_keys(0).composite_field();
  EXPECT_EQ(matched_address.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_address.error_reason(),
            backend::ERROR_REASON_INTERNAL_ERROR);
}

// A plaintext phone number that SCP normalizes to "+6502530000" without a
// country code hint, and to "+16502530000" with the hint "us".
constexpr absl::string_view kPlaintextPhone = "6502530000";

class KmsEncryptedMatchTaskCountryCodeHintTest
    : public KmsEncryptedMatchTaskTest {
 protected:
  KmsEncryptedMatchTaskCountryCodeHintTest() {
    EXPECT_TRUE(TextFormat::ParseFromString(
        R"pb(
          application: APPLICATION_ECL
          match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
          key_encoding: MATCH_KEY_ENCODING_BASE64
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
          match_request_options {
            enable_encrypted_plaintext_pii_auto_detection: true
            user_data_normalizer_options {
              phone_number_normalizer_options { use_country_code_hint: true }
            }
          }
        )pb",
        &request_));
  }

  // Adds to `record` a phone match key whose ciphertext decrypts to itself.
  static void AddPhone(backend::DataRecord& record, absl::string_view phone) {
    Field* field = record.add_match_keys()->mutable_field();
    field->set_type(FieldType::FIELD_TYPE_PHONE);
    field->set_value(absl::Base64Escape(phone));
  }

  // Adds to `record` an address match key whose encrypted first and last
  // names decrypt to `first_name` and "last", with plaintext `country` and
  // zip code. Returns the address so that tests can modify it.
  static CompositeField& AddAddress(backend::DataRecord& record,
                                    absl::string_view first_name,
                                    absl::string_view country) {
    CompositeField* address =
        record.add_match_keys()->mutable_composite_field();
    address->set_type(backend::COMPOSITE_FIELD_TYPE_ADDRESS);
    AddValue(*address, FieldType::FIELD_TYPE_FIRST_NAME,
             absl::Base64Escape(first_name));
    AddValue(*address, FieldType::FIELD_TYPE_LAST_NAME,
             absl::Base64Escape("last"));
    AddValue(*address, FieldType::FIELD_TYPE_COUNTRY_CODE, country);
    AddValue(*address, FieldType::FIELD_TYPE_ZIP_CODE, "90210");
    return *address;
  }

  static void AddValue(CompositeField& address, FieldType type,
                       absl::string_view value) {
    Field* field = address.add_values();
    field->set_type(type);
    field->set_value(value);
  }

  // Runs a match for `request_`. Every ciphertext decrypts to itself, except
  // `kFailDecryption`, which fails. The hash of a value is "h(<value>)",
  // except for values starting with `kFailHashing`, whose hashing fails. The
  // encryption of a hash is "e(<hash>)", except for hashes containing
  // `encryption_failure_` (if not empty), whose encryption fails. Lookup
  // Service matches every lookup key. Sets `lookup_records_` to the records
  // sent to Lookup Service, in order.
  MatchResponse RunMatch() {
    auto request = std::make_shared<MatchRequest>(request_);
    EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
        .WillRepeatedly(absl::bind_front(MockGetCryptoKeySuccess, mock_key_));
    EXPECT_CALL(*mock_key_, Decrypt)
        .WillRepeatedly(
            [](absl::string_view ciphertext) -> absl::StatusOr<std::string> {
              if (ciphertext == kFailDecryption) {
                return Status(Error::DECRYPTION_ERROR, "decryption failure");
              }
              absl::ConsumePrefix(&ciphertext, kEncryptedPrefix);
              return std::string(ciphertext);
            });
    EXPECT_CALL(*mock_hasher_, Base64EncodedHash)
        .WillRepeatedly(
            [](absl::string_view value) -> absl::StatusOr<std::string> {
              if (absl::StartsWith(value, kFailHashing)) {
                return absl::InternalError("hash failure");
              }
              return absl::StrCat("h(", value, ")");
            });
    EXPECT_CALL(*mock_key_, Encrypt)
        .WillRepeatedly(
            [this](absl::string_view hash) -> absl::StatusOr<std::string> {
              if (!encryption_failure_.empty() &&
                  absl::StrContains(hash, encryption_failure_)) {
                return Status(Error::ENCRYPTION_ERROR, "encryption failure");
              }
              return absl::StrCat("e(", hash, ")");
            });
    EXPECT_CALL(*mock_lookup_service_client_, Lookup)
        .WillRepeatedly([this](auto& ctx) {
          LookupServiceResponse lookup_response;
          for (const auto& record : ctx.request->data_records()) {
            lookup_records_.push_back(record);
            auto* result = lookup_response.add_lookup_results();
            result->set_status(backend::LookupResult::STATUS_SUCCESS);
            *result->mutable_client_data_record() = record;
            result->add_matched_data_records()->mutable_lookup_key()->set_key(
                record.lookup_key().key());
          }
          MockLookupSuccess(lookup_response, ctx);
        });

    MatchResponse response;
    absl::Notification finished;
    AsyncContext<MatchRequest, MatchResponse> context(
        request,
        [&](auto& ctx) {
          EXPECT_THAT(ctx.status, IsOk());
          if (ctx.response != nullptr) {
            response = *ctx.response;
          }
          finished.Notify();
        },
        logger_);
    kms_encrypted_match_task_.Match(context);
    finished.WaitForNotification();
    return response;
  }

  // Returns the matched single field of match key `match_keys_index` of data
  // record `data_records_index` in `response`.
  static const backend::MatchedField& GetField(const MatchResponse& response,
                                               int data_records_index,
                                               int match_keys_index) {
    return response.matched_data_records(data_records_index)
        .matched_keys(match_keys_index)
        .field();
  }

  // Returns the matched value of the single field of match key
  // `match_keys_index` of data record `data_records_index` in `response`.
  static std::string GetMatchedValue(const MatchResponse& response,
                                     int data_records_index,
                                     int match_keys_index) {
    return GetField(response, data_records_index, match_keys_index)
        .matched_field_info()
        .field_value();
  }

  // Returns the status of the composite field of match key
  // `match_keys_index` of data record `data_records_index` in `response`.
  static backend::Status GetCompositeFieldStatus(const MatchResponse& response,
                                                 int data_records_index,
                                                 int match_keys_index) {
    return response.matched_data_records(data_records_index)
        .matched_keys(match_keys_index)
        .composite_field()
        .status();
  }

  // Returns the (data record index, match key index) of `lookup_records_`, in
  // order.
  std::vector<std::pair<int64_t, int64_t>> GetLookupRecordIndices() const {
    std::vector<std::pair<int64_t, int64_t>> indices;
    for (const auto& record : lookup_records_) {
      std::pair<int64_t, int64_t> index;
      for (const auto& key_value : record.metadata()) {
        (key_value.key() == "d" ? index.first : index.second) =
            key_value.int_value();
      }
      indices.push_back(index);
    }
    return indices;
  }

  static constexpr absl::string_view kFailDecryption = "faildecryption";
  static constexpr absl::string_view kFailHashing = "failhashing";
  // Long enough that Base64-encoded ciphertexts exceed the encrypted
  // country/zip length threshold (38 chars).
  static constexpr absl::string_view kEncryptedPrefix =
      "0000000000000000000000000000:";

  MatchRequest request_;
  std::string encryption_failure_;
  std::shared_ptr<MockCryptoKey> mock_key_ = std::make_shared<MockCryptoKey>();
  std::vector<backend::LookupDataRecord> lookup_records_;
};

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesHintFromAddressInSameDataRecord) {
  backend::DataRecord& record = *request_.add_data_records();
  AddAddress(record, "first", "US");
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+16502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesHintFromAddressAfterPhoneInSameDataRecord) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "United Kingdom");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+446502530000)");
  // The phone number is deferred after the address.
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 1), Pair(0, 0)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressWithInvalidSubKeyCount) {
  backend::DataRecord& record = *request_.add_data_records();
  CompositeField& address = AddAddress(record, "first", "US");
  // Without a last name, only one sub-field is encrypted.
  address.mutable_values()->DeleteSubrange(1, 1);
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressWithDecryptionError) {
  backend::DataRecord& record = *request_.add_data_records();
  AddAddress(record, kFailDecryption, "US");
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressMissingZipCode) {
  backend::DataRecord& record = *request_.add_data_records();
  CompositeField& address = AddAddress(record, "first", "US");
  address.mutable_values()->RemoveLast();
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressThatFailsReconstruction) {
  backend::DataRecord& record = *request_.add_data_records();
  CompositeField& address = AddAddress(record, "first", "US");
  AddValue(address, FieldType::FIELD_TYPE_COUNTRY_CODE, "US");
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressWhoseHashingFails) {
  backend::DataRecord& record = *request_.add_data_records();
  AddAddress(record, kFailHashing, "US");
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintFromAddressWhoseEncryptionFails) {
  backend::DataRecord& record = *request_.add_data_records();
  AddAddress(record, "failencryption", "US");
  AddPhone(record, kPlaintextPhone);
  encryption_failure_ = "failencryption";

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0), backend::STATUS_FAILED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesLaterAddressWhenEarlierAddressesGiveNoHint) {
  backend::DataRecord& record = *request_.add_data_records();
  AddAddress(record, "first", "");
  AddAddress(record, "second", "Atlantis");
  AddAddress(record, kFailDecryption, "FR");
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "third", "GB");
  AddAddress(record, "fourth", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 3), "h(+446502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       DoesNotUseAddressOfAnotherDataRecord) {
  AddAddress(*request_.add_data_records(), "first", "GB");
  AddPhone(*request_.add_data_records(), kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 1, 0), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       DoesNotUseAddressInAnotherKeyGroup) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "GB");
  // The address is encrypted with another key, so it is in another KeyGroup.
  backend::EncryptionKey& key =
      *record.mutable_match_keys(1)->mutable_encryption_key();
  key = request_.encryption_key();
  key.mutable_wrapped_key()->set_encrypted_dek("other_dek");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 1),
            backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+6502530000)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       NoHintOrDeferralWhenCountryCodeHintIsDisabled) {
  request_.mutable_match_request_options()
      ->mutable_user_data_normalizer_options()
      ->mutable_phone_number_normalizer_options()
      ->set_use_country_code_hint(false);
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+6502530000)");
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 0), Pair(0, 1)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       ForwardsPhoneUntouchedWhenAutoDetectionIsDisabled) {
  request_.mutable_match_request_options()
      ->set_enable_encrypted_plaintext_pii_auto_detection(false);
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), kPlaintextPhone);
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 0), Pair(0, 1)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       ProcessesHashedPhoneUntouched) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kHashedValue);
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), kHashedValue);
  // Every phone number is deferred, but a hashed one is forwarded untouched.
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 1), Pair(0, 0)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       FailsDeferredPhoneWhenItsEncryptionFails) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "US");
  encryption_failure_ = "h(+16502530000)";

  MatchResponse response = RunMatch();

  const backend::MatchedField& phone = GetField(response, 0, 0);
  EXPECT_EQ(phone.status(), backend::STATUS_FAILED);
  EXPECT_EQ(phone.error_reason(), backend::ERROR_REASON_ENCRYPTION_ERROR);
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 1)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesHintFromFullyEncryptedAddress) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, kPlaintextPhone);
  CompositeField& address = AddAddress(record, "first", "");
  address.mutable_values(2)->set_value(
      absl::Base64Escape(absl::StrCat(kEncryptedPrefix, "US")));
  address.mutable_values(3)->set_value(
      absl::Base64Escape(absl::StrCat(kEncryptedPrefix, "90210")));

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 1),
            backend::STATUS_SUCCESS_MATCHED);
  // The plaintext address is normalized, so its country is canonicalized.
  EXPECT_EQ(response.matched_data_records(0)
                .matched_keys(1)
                .composite_field()
                .matched_field_info(2)
                .field_value(),
            "us");
  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+16502530000)");
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 1), Pair(0, 0)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesHintForUnknownFormatPhone) {
  backend::DataRecord& record = *request_.add_data_records();
  // Fewer than 4 digits is classified as kUnknown, not kHashed, so it is still
  // deferred and normalized with the address country code hint.
  AddPhone(record, "123");
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+1123)");
  EXPECT_THAT(GetLookupRecordIndices(), ElementsAre(Pair(0, 1), Pair(0, 0)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       DoesNotDoublePrefixE164PhoneWithHint) {
  backend::DataRecord& record = *request_.add_data_records();
  AddPhone(record, "+442012345678");
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+442012345678)");
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       ProcessesMultipleDeferredPhonesAcrossDataRecords) {
  backend::DataRecord& record_0 = *request_.add_data_records();
  AddPhone(record_0, kPlaintextPhone);
  AddPhone(record_0, "4155550100");
  AddAddress(record_0, "first", "US");

  backend::DataRecord& record_1 = *request_.add_data_records();
  AddPhone(record_1, "2079460123");
  AddAddress(record_1, "second", "GB");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(+16502530000)");
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+14155550100)");
  EXPECT_EQ(GetMatchedValue(response, 1, 0), "h(+442079460123)");
  EXPECT_THAT(
      GetLookupRecordIndices(),
      ElementsAre(Pair(0, 2), Pair(1, 1), Pair(0, 0), Pair(0, 1), Pair(1, 0)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       ProcessesEmailInlineAndUnaffectedWhenCountryCodeHintIsEnabled) {
  backend::DataRecord& record = *request_.add_data_records();
  Field* email = record.add_match_keys()->mutable_field();
  email->set_type(FieldType::FIELD_TYPE_EMAIL);
  email->set_value(absl::Base64Escape("John.Doe@Example.com"));
  AddPhone(record, kPlaintextPhone);
  AddAddress(record, "first", "US");

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetMatchedValue(response, 0, 0), "h(john.doe@example.com)");
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+16502530000)");
  EXPECT_THAT(GetLookupRecordIndices(),
              ElementsAre(Pair(0, 0), Pair(0, 2), Pair(0, 1)));
}

TEST_F(KmsEncryptedMatchTaskCountryCodeHintTest,
       UsesHintFromHashedCompositeAddress) {
  backend::DataRecord& record = *request_.add_data_records();
  CompositeField& address = AddAddress(record, kHashedValue, "US");
  address.mutable_values(1)->set_value(absl::Base64Escape(kHashedValue));
  AddPhone(record, kPlaintextPhone);

  MatchResponse response = RunMatch();

  EXPECT_EQ(GetCompositeFieldStatus(response, 0, 0),
            backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(GetMatchedValue(response, 0, 1), "h(+16502530000)");
}

TEST_F(KmsEncryptedMatchTaskTest,
       ProcessKeyGroupsConcurrentlyWithoutHoldingMutex) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_A_dek"
              kek_kms_resource_id: "key_A_kek"
              gcp_wrapped_key_info { wip_provider: "key_A_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2FsaWNl"  # base64("enc_alice")
            }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_B_dek"
              kek_kms_resource_id: "key_B_kek"
              gcp_wrapped_key_info { wip_provider: "key_B_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2JvYg=="  # base64("enc_bob")
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key_a = std::make_shared<MockCryptoKey>();
  auto mock_key_b = std::make_shared<MockCryptoKey>();
  std::vector<std::thread> key_threads;
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly([&](auto ctx) {
        auto key =
            ctx.request->wrapped_key_info().encrypted_dek() == "key_A_dek"
                ? mock_key_a
                : mock_key_b;
        key_threads.emplace_back(MockGetCryptoKeySuccess, key, ctx);
      });

  EXPECT_CALL(*mock_key_a, Decrypt("enc_alice"))
      .WillOnce(Return("Alice@Example.com"));
  EXPECT_CALL(*mock_key_b, Decrypt("enc_bob"))
      .WillOnce(Return("Bob@Example.com"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("alice@example.com"))
      .WillOnce(Return("hashed_alice"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("bob@example.com"))
      .WillOnce(Return("hashed_bob"));

  // Rendezvous inside Encrypt: if CreateLookupRequest held state.mutex, the
  // first thread would block here while holding the lock and the second thread
  // would never enter Encrypt, causing the timeout to fail.
  absl::Notification key_a_in_encrypt;
  absl::Notification key_b_in_encrypt;
  EXPECT_CALL(*mock_key_a, Encrypt("hashed_alice"))
      .WillOnce([&](absl::string_view) {
        key_a_in_encrypt.Notify();
        EXPECT_TRUE(
            key_b_in_encrypt.WaitForNotificationWithTimeout(absl::Seconds(5)));
        return std::string("enc_hashed_alice");
      });
  EXPECT_CALL(*mock_key_b, Encrypt("hashed_bob"))
      .WillOnce([&](absl::string_view) {
        key_b_in_encrypt.Notify();
        EXPECT_TRUE(
            key_a_in_encrypt.WaitForNotificationWithTimeout(absl::Seconds(5)));
        return std::string("enc_hashed_bob");
      });

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          result->add_matched_data_records()->mutable_lookup_key()->set_key(
              record.lookup_key().key());
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  const bool completed =
      finished.WaitForNotificationWithTimeout(absl::Seconds(5));
  for (std::thread& t : key_threads) {
    t.join();
  }
  ASSERT_TRUE(completed);

  ASSERT_EQ(response.matched_data_records_size(), 2);
  EXPECT_EQ(response.matched_data_records(0)
                .matched_keys(0)
                .field()
                .matched_field_info()
                .field_value(),
            "hashed_alice");
  EXPECT_EQ(response.matched_data_records(1)
                .matched_keys(0)
                .field()
                .matched_field_info()
                .field_value(),
            "hashed_bob");
}

TEST_F(KmsEncryptedMatchTaskTest,
       ConcurrentKeyGroupsWithInterleavedMixedOutcomes) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        data_records {
          match_keys {
            encryption_key {
              wrapped_key {
                key_type: KEY_TYPE_XCHACHA20_POLY1305
                encrypted_dek: "key_A_dek"
                kek_kms_resource_id: "key_A_kek"
                gcp_wrapped_key_info { wip_provider: "key_A_wip" }
              }
            }
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2Ew"  # base64("enc_a0")
            }
          }
          match_keys {
            encryption_key {
              wrapped_key {
                key_type: KEY_TYPE_XCHACHA20_POLY1305
                encrypted_dek: "key_B_dek"
                kek_kms_resource_id: "key_B_kek"
                gcp_wrapped_key_info { wip_provider: "key_B_wip" }
              }
            }
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2Iw"  # base64("enc_b0")
            }
          }
          match_keys {
            encryption_key {
              wrapped_key {
                key_type: KEY_TYPE_XCHACHA20_POLY1305
                encrypted_dek: "key_A_dek"
                kek_kms_resource_id: "key_A_kek"
                gcp_wrapped_key_info { wip_provider: "key_A_wip" }
              }
            }
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2Ex"  # base64("enc_a1")
            }
          }
          match_keys {
            encryption_key {
              wrapped_key {
                key_type: KEY_TYPE_XCHACHA20_POLY1305
                encrypted_dek: "key_B_dek"
                kek_kms_resource_id: "key_B_kek"
                gcp_wrapped_key_info { wip_provider: "key_B_wip" }
              }
            }
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2Ix"  # base64("enc_b1")
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key_a = std::make_shared<MockCryptoKey>();
  auto mock_key_b = std::make_shared<MockCryptoKey>();
  std::vector<std::thread> key_threads;
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly([&](auto ctx) {
        auto key =
            ctx.request->wrapped_key_info().encrypted_dek() == "key_A_dek"
                ? mock_key_a
                : mock_key_b;
        key_threads.emplace_back(MockGetCryptoKeySuccess, key, ctx);
      });

  // Group A: index 0 succeeds, index 2 fails decryption.
  EXPECT_CALL(*mock_key_a, Decrypt("enc_a0"))
      .WillOnce(Return("a0@example.com"));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_a1"))
      .WillOnce(Return(Status(Error::DECRYPTION_ERROR, "decrypt failed")));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("a0@example.com"))
      .WillOnce(Return("hashed_a0"));
  EXPECT_CALL(*mock_key_a, Encrypt("hashed_a0"))
      .WillOnce(Return("enc_hashed_a0"));

  // Group B: index 1 fails encryption, index 3 succeeds.
  EXPECT_CALL(*mock_key_b, Decrypt("enc_b0"))
      .WillOnce(Return("b0@example.com"));
  EXPECT_CALL(*mock_key_b, Decrypt("enc_b1"))
      .WillOnce(Return("b1@example.com"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("b0@example.com"))
      .WillOnce(Return("hashed_b0"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("b1@example.com"))
      .WillOnce(Return("hashed_b1"));
  EXPECT_CALL(*mock_key_b, Encrypt("hashed_b0"))
      .WillOnce(Return(Status(Error::ENCRYPTION_ERROR, "encrypt failed")));
  EXPECT_CALL(*mock_key_b, Encrypt("hashed_b1"))
      .WillOnce(Return("enc_hashed_b1"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          result->add_matched_data_records()->mutable_lookup_key()->set_key(
              record.lookup_key().key());
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  const bool completed =
      finished.WaitForNotificationWithTimeout(absl::Seconds(5));
  for (std::thread& t : key_threads) {
    t.join();
  }
  ASSERT_TRUE(completed);

  ASSERT_EQ(response.matched_data_records_size(), 1);
  ASSERT_EQ(response.matched_data_records(0).matched_keys_size(), 4);
  const auto& keys = response.matched_data_records(0).matched_keys();
  EXPECT_EQ(keys.Get(0).field().status(), backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(keys.Get(0).field().matched_field_info().field_value(),
            "hashed_a0");
  EXPECT_EQ(keys.Get(1).field().status(), backend::STATUS_FAILED);
  EXPECT_EQ(keys.Get(1).field().error_reason(),
            backend::ERROR_REASON_ENCRYPTION_ERROR);
  EXPECT_EQ(keys.Get(2).field().status(), backend::STATUS_FAILED);
  EXPECT_EQ(keys.Get(2).field().error_reason(),
            backend::ERROR_REASON_DECRYPTION_ERROR);
  EXPECT_EQ(keys.Get(3).field().status(), backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(keys.Get(3).field().matched_field_info().field_value(),
            "hashed_b1");
}

TEST_F(KmsEncryptedMatchTaskTest,
       ConcurrentKeyGroupsWithDeferredPhoneAndCompositeAddress) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
          user_data_normalizer_options {
            phone_number_normalizer_options { use_country_code_hint: true }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_A_dek"
              kek_kms_resource_id: "key_A_kek"
              gcp_wrapped_key_info { wip_provider: "key_A_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_PHONE
              value: "ZW5jX3Bob25l"  # base64("enc_phone")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "key_B_dek"
              kek_kms_resource_id: "key_B_kek"
              gcp_wrapped_key_info { wip_provider: "key_B_wip" }
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2JvYg=="  # base64("enc_bob")
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key_a = std::make_shared<MockCryptoKey>();
  auto mock_key_b = std::make_shared<MockCryptoKey>();
  std::vector<std::thread> key_threads;
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .Times(2)
      .WillRepeatedly([&](auto ctx) {
        auto key =
            ctx.request->wrapped_key_info().encrypted_dek() == "key_A_dek"
                ? mock_key_a
                : mock_key_b;
        key_threads.emplace_back(MockGetCryptoKeySuccess, key, ctx);
      });

  EXPECT_CALL(*mock_key_a, Decrypt("enc_phone")).WillOnce(Return("6502530000"));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_first")).WillOnce(Return("Alice"));
  EXPECT_CALL(*mock_key_a, Decrypt("enc_last")).WillOnce(Return("Smith"));
  EXPECT_CALL(*mock_key_b, Decrypt("enc_bob"))
      .WillOnce(Return("Bob@Example.com"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("alice"))
      .WillOnce(Return("hashed_alice"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("smith"))
      .WillOnce(Return("hashed_smith"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_alicehashed_smithus90210"))
      .WillOnce(Return("hashed_addr"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530000"))
      .WillOnce(Return("hashed_phone"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("bob@example.com"))
      .WillOnce(Return("hashed_bob"));

  EXPECT_CALL(*mock_key_a, Encrypt("hashed_addr"))
      .WillOnce(Return("enc_hashed_addr"));

  // Rendezvous between Group A's ProcessDeferredPhones and Group B's
  // ProcessSingleField to verify concurrent execution without holding mutex.
  absl::Notification key_a_in_encrypt;
  absl::Notification key_b_in_encrypt;
  EXPECT_CALL(*mock_key_a, Encrypt("hashed_phone"))
      .WillOnce([&](absl::string_view) {
        key_a_in_encrypt.Notify();
        EXPECT_TRUE(
            key_b_in_encrypt.WaitForNotificationWithTimeout(absl::Seconds(5)));
        return std::string("enc_hashed_phone");
      });
  EXPECT_CALL(*mock_key_b, Encrypt("hashed_bob"))
      .WillOnce([&](absl::string_view) {
        key_b_in_encrypt.Notify();
        EXPECT_TRUE(
            key_a_in_encrypt.WaitForNotificationWithTimeout(absl::Seconds(5)));
        return std::string("enc_hashed_bob");
      });

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          result->add_matched_data_records()->mutable_lookup_key()->set_key(
              record.lookup_key().key());
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  const bool completed =
      finished.WaitForNotificationWithTimeout(absl::Seconds(5));
  for (std::thread& t : key_threads) {
    t.join();
  }
  ASSERT_TRUE(completed);

  ASSERT_EQ(response.matched_data_records_size(), 2);
  ASSERT_EQ(response.matched_data_records(0).matched_keys_size(), 2);
  EXPECT_EQ(response.matched_data_records(0)
                .matched_keys(0)
                .field()
                .matched_field_info()
                .field_value(),
            "hashed_phone");
  EXPECT_EQ(response.matched_data_records(0)
                .matched_keys(1)
                .composite_field()
                .status(),
            backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(response.matched_data_records(1)
                .matched_keys(0)
                .field()
                .matched_field_info()
                .field_value(),
            "hashed_bob");
}

std::string FindCounterMetricValue(
    const std::vector<google::cmrt::sdk::metric_service::v1::Metric>& metrics,
    absl::string_view name, absl::string_view encryption_type,
    absl::string_view pii_field_type, absl::string_view label_key,
    absl::string_view label_val) {
  int64_t total = 0;
  bool found = false;
  for (const auto& m : metrics) {
    const auto has_label = [&](absl::string_view k, absl::string_view v) {
      auto it = m.labels().find(k);
      return it != m.labels().end() && it->second == v;
    };
    if (m.name() == name && has_label("Application", "APPLICATION_ECL") &&
        has_label("EncryptionType", encryption_type) &&
        has_label("PiiFieldType", pii_field_type) &&
        has_label(label_key, label_val)) {
      EXPECT_EQ(m.type(), google::cmrt::sdk::metric_service::v1::MetricType::
                              METRIC_TYPE_COUNTER);
      EXPECT_EQ(
          m.unit(),
          google::cmrt::sdk::metric_service::v1::MetricUnit::METRIC_UNIT_COUNT);
      int64_t val = 0;
      EXPECT_TRUE(absl::SimpleAtoi(m.value(), &val));
      total += val;
      found = true;
    }
  }
  return found ? absl::StrCat(total) : "";
}

class KmsEncryptedMatchTaskMetricsTest : public KmsEncryptedMatchTaskTest {
 protected:
  std::vector<google::cmrt::sdk::metric_service::v1::Metric>
  RunMatchAndCollectMetrics(std::shared_ptr<MatchRequest> request) {
    google::scp::cpio::MockMetricClient mock_metric_client;
    KmsEncryptedMatchTask task_with_metrics(
        mock_lookup_service_client_.get(), mock_aead_crypto_client_.get(),
        mock_hasher_.get(), mock_hybrid_crypto_client_.get(),
        PrivateKeyEndpoints(), &mock_metric_client, "test_namespace");

    std::vector<google::cmrt::sdk::metric_service::v1::Metric>
        recorded_metrics;
    EXPECT_CALL(mock_metric_client, PutMetrics)
        .Times(AnyNumber())
        .WillRepeatedly([&](auto& ctx) {
          ctx.result = scp::core::SuccessExecutionResult();
          for (const auto& metric : ctx.request->metrics()) {
            recorded_metrics.push_back(metric);
          }
          ctx.Finish();
        });

    AsyncContext<MatchRequest, MatchResponse> context(logger_);
    context.request = std::move(request);
    absl::Notification finished;
    context.callback = [&](auto& ctx) {
      EXPECT_THAT(ctx.status, IsOk());
      finished.Notify();
    };
    task_with_metrics.Match(context);
    finished.WaitForNotification();
    return recorded_metrics;
  }
};

TEST_F(KmsEncryptedMatchTaskMetricsTest,
       RecordsPiiFormatDetectionAndNormalizationMetricsForSingleFields) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "Y2lwaGVyX2hhc2hlZF9lbWFpbA=="
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "Y2lwaGVyX3BsYWludGV4dF9lbWFpbA=="
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "Y2lwaGVyX3BsYWludGV4dF9lbWFpbF8y"
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_PHONE
              value: "Y2lwaGVyX3BsYWludGV4dF9waG9uZQ=="
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "Y2lwaGVyX3Vua25vd25fZW1haWw="
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(
          Invoke([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); }));
  EXPECT_CALL(*mock_key, Decrypt("cipher_hashed_email"))
      .WillOnce(Return(std::string(kHashedValue)));
  EXPECT_CALL(*mock_key, Decrypt("cipher_plaintext_email"))
      .WillOnce(Return("John.Doe@Example.com"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_plaintext_email_2"))
      .WillOnce(Return("Jane.Roe@Example.com"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_plaintext_phone"))
      .WillOnce(Return("+16502530000"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_unknown_email"))
      .WillOnce(Return("not-an-email"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return("hashed_email"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("jane.roe@example.com"))
      .WillOnce(Return("hashed_email_2"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530000"))
      .WillOnce(Return("hashed_phone"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("not-an-email"))
      .WillOnce(Return("hashed_unknown"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_email")).WillOnce(Return("enc_email"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_email_2"))
      .WillOnce(Return("enc_email_2"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_phone")).WillOnce(Return("enc_phone"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_unknown"))
      .WillOnce(Return("enc_unknown"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke(
          [](auto& ctx) { MockLookupSuccess(LookupServiceResponse(), ctx); }));

  std::vector<google::cmrt::sdk::metric_service::v1::Metric> recorded_metrics =
      RunMatchAndCollectMetrics(request);

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "WRAPPED_KEY", "EMAIL", "DetectedFormat", "HASHED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "WRAPPED_KEY", "EMAIL", "DetectedFormat", "PLAINTEXT"),
            "2");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "WRAPPED_KEY", "EMAIL", "DetectedFormat", "UNKNOWN"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "WRAPPED_KEY", "PHONE", "DetectedFormat", "PLAINTEXT"),
            "1");

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "WRAPPED_KEY", "EMAIL", "NormalizationOutcome",
                "NORMALIZED_MODIFIED"),
            "2");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "WRAPPED_KEY", "EMAIL", "NormalizationOutcome",
                "FALLBACK_UNNORMALIZED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "WRAPPED_KEY", "PHONE", "NormalizationOutcome",
                "NORMALIZED_UNCHANGED"),
            "1");
}

TEST_F(KmsEncryptedMatchTaskMetricsTest,
       RecordsPiiFormatDetectionAndNormalizationMetricsForCompositeAddress) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key { coordinator_key { key_id: "coord_key_1" } }
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "Y2lwaGVyX2hhc2hlZF9maXJzdA=="
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "Y2lwaGVyX2hhc2hlZF9sYXN0"
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "94043" }
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "Y2lwaGVyX3Jhd19maXJzdA=="
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "Y2lwaGVyX3Jhd19sYXN0"
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "94043" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(
          Invoke([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); }));
  EXPECT_CALL(*mock_key, Decrypt("cipher_hashed_first"))
      .WillOnce(Return(std::string(kHashedValue)));
  EXPECT_CALL(*mock_key, Decrypt("cipher_hashed_last"))
      .WillOnce(Return(std::string(kHashedValue)));
  EXPECT_CALL(*mock_key, Decrypt("cipher_raw_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_raw_last")).WillOnce(Return("doe"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(absl::StrCat(
                                 kHashedValue, kHashedValue, "us94043")))
      .WillOnce(Return("addr_hash_1"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("addr_hash_2"));
  EXPECT_CALL(*mock_key, Encrypt("addr_hash_1")).WillOnce(Return("enc_addr_1"));
  EXPECT_CALL(*mock_key, Encrypt("addr_hash_2")).WillOnce(Return("enc_addr_2"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke(
          [](auto& ctx) { MockLookupSuccess(LookupServiceResponse(), ctx); }));

  std::vector<google::cmrt::sdk::metric_service::v1::Metric> recorded_metrics =
      RunMatchAndCollectMetrics(request);

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "COORDINATOR_KEY", "ADDRESS", "DetectedFormat", "HASHED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "COORDINATOR_KEY", "ADDRESS", "DetectedFormat", "PLAINTEXT"),
            "1");

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "FIRST_NAME", "NormalizationOutcome",
                "NORMALIZED_MODIFIED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "LAST_NAME", "NormalizationOutcome",
                "NORMALIZED_UNCHANGED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "COUNTRY_CODE", "NormalizationOutcome",
                "NORMALIZED_MODIFIED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "ZIP_CODE", "NormalizationOutcome",
                "NORMALIZED_UNCHANGED"),
            "1");

  // Confirm normalization metrics are only emitted for the 4 subfields of the
  // plaintext address and not for the hashed address.
  int normalization_metric_count = 0;
  for (const auto& m : recorded_metrics) {
    if (m.name() == "MatchRequestPlaintextPiiNormalizationCount") {
      normalization_metric_count++;
    }
  }
  EXPECT_EQ(normalization_metric_count, 4);
}

TEST_F(KmsEncryptedMatchTaskMetricsTest,
       DoesNotRecordPiiFormatOrNormalizationMetricsWhenAutoDetectionDisabled) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key { coordinator_key { key_id: "coord_key_1" } }
        data_records {
          match_keys {
            field { type: FIELD_TYPE_EMAIL value: "Y2lwaGVyX2VtYWls" }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(
          Invoke([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); }));
  EXPECT_CALL(*mock_key, Decrypt("cipher_email"))
      .WillOnce(Return(std::string(kHashedValue)));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke(
          [](auto& ctx) { MockLookupSuccess(LookupServiceResponse(), ctx); }));

  std::vector<google::cmrt::sdk::metric_service::v1::Metric> recorded_metrics =
      RunMatchAndCollectMetrics(request);

  for (const auto& metric : recorded_metrics) {
    EXPECT_NE(metric.name(), "MatchRequestPiiFormatDetectionCount");
    EXPECT_NE(metric.name(), "MatchRequestPlaintextPiiNormalizationCount");
  }
}

TEST_F(KmsEncryptedMatchTaskMetricsTest,
       RecordsPiiMetricsForDeferredPhoneWithCountryCodeHint) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        encryption_key { coordinator_key { key_id: "coord_key_1" } }
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
          user_data_normalizer_options {
            phone_number_normalizer_options { use_country_code_hint: true }
          }
        }
        data_records {
          match_keys {
            field { type: FIELD_TYPE_PHONE value: "Y2lwaGVyX3Bob25l" }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "Y2lwaGVyX2ZpcnN0"
              }
              values { type: FIELD_TYPE_LAST_NAME value: "Y2lwaGVyX2xhc3Q=" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "94043" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(
          Invoke([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); }));
  EXPECT_CALL(*mock_key, Decrypt("cipher_phone"))
      .WillOnce(Return("6502530000"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("cipher_last")).WillOnce(Return("doe"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530000"))
      .WillOnce(Return("hashed_phone"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_first"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_last"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_firsthashed_lastus94043"))
      .WillOnce(Return("addr_hash"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_phone")).WillOnce(Return("enc_phone"));
  EXPECT_CALL(*mock_key, Encrypt("addr_hash")).WillOnce(Return("enc_addr"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce(Invoke(
          [](auto& ctx) { MockLookupSuccess(LookupServiceResponse(), ctx); }));

  std::vector<google::cmrt::sdk::metric_service::v1::Metric> recorded_metrics =
      RunMatchAndCollectMetrics(request);

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "COORDINATOR_KEY", "PHONE", "DetectedFormat", "PLAINTEXT"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "COORDINATOR_KEY", "ADDRESS", "DetectedFormat", "PLAINTEXT"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "PHONE", "NormalizationOutcome",
                "NORMALIZED_MODIFIED"),
            "1");
}

TEST_F(KmsEncryptedMatchTaskMetricsTest,
       RecordsPiiMetricsPerKeyGroupWithDifferentEncryptionTypes) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        data_records {
          encryption_key {
            wrapped_key {
              key_type: KEY_TYPE_XCHACHA20_POLY1305
              encrypted_dek: "test_dek"
              kek_kms_resource_id: "test_kek_id"
              gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
            }
          }
          match_keys {
            field { type: FIELD_TYPE_EMAIL value: "Y2lwaGVyX2VtYWlsXzE=" }
          }
        }
        data_records {
          encryption_key { coordinator_key { key_id: "coord_key_1" } }
          match_keys {
            field { type: FIELD_TYPE_EMAIL value: "Y2lwaGVyX2VtYWlsXzI=" }
          }
        }
      )pb",
      request.get()));

  auto mock_wrapped_key = std::make_shared<MockCryptoKey>();
  auto mock_coord_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(Invoke(
          [&](auto ctx) { MockGetCryptoKeySuccess(mock_wrapped_key, ctx); }));
  EXPECT_CALL(*mock_hybrid_crypto_client_, GetCryptoKeyAsync)
      .WillOnce(Invoke(
          [&](auto ctx) { MockGetCryptoKeySuccess(mock_coord_key, ctx); }));

  EXPECT_CALL(*mock_wrapped_key, Decrypt("cipher_email_1"))
      .WillOnce(Return("John.Doe@Example.com"));
  EXPECT_CALL(*mock_coord_key, Decrypt("cipher_email_2"))
      .WillOnce(Return("jane@example.com"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john.doe@example.com"))
      .WillOnce(Return("hashed_email_1"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("jane@example.com"))
      .WillOnce(Return("hashed_email_2"));
  EXPECT_CALL(*mock_wrapped_key, Encrypt("hashed_email_1"))
      .WillOnce(Return("enc_email_1"));
  EXPECT_CALL(*mock_coord_key, Encrypt("hashed_email_2"))
      .WillOnce(Return("enc_email_2"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .Times(2)
      .WillRepeatedly(Invoke(
          [](auto& ctx) { MockLookupSuccess(LookupServiceResponse(), ctx); }));

  std::vector<google::cmrt::sdk::metric_service::v1::Metric> recorded_metrics =
      RunMatchAndCollectMetrics(request);

  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "WRAPPED_KEY", "EMAIL", "DetectedFormat", "PLAINTEXT"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "WRAPPED_KEY", "EMAIL", "NormalizationOutcome",
                "NORMALIZED_MODIFIED"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPiiFormatDetectionCount",
                "COORDINATOR_KEY", "EMAIL", "DetectedFormat", "PLAINTEXT"),
            "1");
  EXPECT_EQ(FindCounterMetricValue(
                recorded_metrics, "MatchRequestPlaintextPiiNormalizationCount",
                "COORDINATOR_KEY", "EMAIL", "NormalizationOutcome",
                "NORMALIZED_UNCHANGED"),
            "1");
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsUnsetWhenAutoDetectionDisabled) {
  constexpr absl::string_view kHashedFirstName =
      "l4p3M4z5j6K7L8M9N0O1P2Q3R4S5T6U7V8W9X0Y1Z2A=";
  constexpr absl::string_view kHashedLastName =
      "a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6q7r8s9t0u1v=";

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: false
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2VtYWls"  # base64("enc_email")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });
  EXPECT_CALL(*mock_key, Decrypt("enc_email")).WillOnce(Return("dec_email"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first"))
      .WillOnce(Return(std::string(kHashedFirstName)));
  EXPECT_CALL(*mock_key, Decrypt("enc_last"))
      .WillOnce(Return(std::string(kHashedLastName)));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash(
                  absl::StrCat(kHashedFirstName, kHashedLastName, "us90210")))
      .WillOnce(Return("hashed_addr"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_addr"))
      .WillOnce(Return("enc_hashed_addr"));
  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          result->add_matched_data_records()->mutable_lookup_key()->set_key(
              record.lookup_key().key());
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& info = response.matched_data_records(0)
                         .matched_keys(0)
                         .field()
                         .matched_field_info();
  EXPECT_FALSE(info.has_user_data_diagnostics());

  const auto& addr =
      response.matched_data_records(0).matched_keys(1).composite_field();
  ASSERT_EQ(addr.matched_field_info_size(), 4);
  for (const auto& subfield_info : addr.matched_field_info()) {
    EXPECT_FALSE(subfield_info.has_user_data_diagnostics());
  }
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsUnsetWhenKeyFailsBeforeDetection) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2VtYWls"  # base64("enc_email")
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });
  EXPECT_CALL(*mock_key, Decrypt("enc_email"))
      .WillOnce(Return(absl::InternalError("decrypt failed")));

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& matched_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(matched_field.status(), backend::STATUS_FAILED);
  EXPECT_FALSE(matched_field.matched_field_info().has_user_data_diagnostics());
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedWhenKeyFailsAfterDetection) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2VtYWls"  # base64("enc_email")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });
  EXPECT_CALL(*mock_key, Decrypt("enc_email"))
      .WillOnce(Return("John.Doe@Gmail.com"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("Doe"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(_))
      .WillRepeatedly(Return("hashed_part"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_part"))
      .Times(2)
      .WillRepeatedly(Return(absl::InternalError("encrypt failed")));

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& matched_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(matched_field.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_field.matched_field_info()
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_EQ(matched_field.matched_field_info()
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  const auto& addr =
      response.matched_data_records(0).matched_keys(1).composite_field();
  EXPECT_EQ(addr.status(), backend::STATUS_FAILED);
  ASSERT_EQ(addr.matched_field_info_size(), 4);
  EXPECT_EQ(addr.matched_field_info(0)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_EQ(addr.matched_field_info(1)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_EQ(addr.matched_field_info(2)
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);
  EXPECT_EQ(addr.matched_field_info(3)
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedForSingleFieldsMatchedAndUnmatched) {
  // Base64-encoded 32-byte SHA-256 hash.
  constexpr absl::string_view kHashedEmail =
      "BqJA0RzCAWdtqXb3tJNBGB/RgNo3y+QKd0MsCjZsgMM=";

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX21vZGlmaWVk"  # base64("enc_modified")
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_PHONE
              value: "ZW5jX3VuY2hhbmdlZA=="  # base64("enc_unchanged")
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2ZhbGxiYWNr"  # base64("enc_fallback")
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2hhc2hlZA=="  # base64("enc_hashed")
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_modified"))
      .WillOnce(Return("John.Doe@Gmail.com"));
  EXPECT_CALL(*mock_key, Decrypt("enc_unchanged"))
      .WillOnce(Return("+16502530000"));
  EXPECT_CALL(*mock_key, Decrypt("enc_fallback"))
      .WillOnce(Return("not-an-email"));
  EXPECT_CALL(*mock_key, Decrypt("enc_hashed"))
      .WillOnce(Return(std::string(kHashedEmail)));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("johndoe@gmail.com"))
      .WillOnce(Return("hashed_john"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530000"))
      .WillOnce(Return("hashed_phone"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("not-an-email"))
      .WillOnce(Return("hashed_fallback"));

  EXPECT_CALL(*mock_key, Encrypt("hashed_john"))
      .WillOnce(Return("enc_hashed_john"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_phone"))
      .WillOnce(Return("enc_hashed_phone"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_fallback"))
      .WillOnce(Return("enc_hashed_fallback"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (int i = 0; i < ctx.request->data_records_size(); ++i) {
          const auto& record = ctx.request->data_records(i);
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          // Match index 0 (plaintext modified) and index 3 (hashed); leave
          // index 1 (plaintext unchanged) and index 2 (plaintext fallback)
          // unmatched.
          if (i == 0 || i == 3) {
            result->add_matched_data_records()->mutable_lookup_key()->set_key(
                record.lookup_key().key());
          }
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  ASSERT_EQ(response.matched_data_records_size(), 1);
  ASSERT_EQ(response.matched_data_records(0).matched_keys_size(), 4);

  // Key 0: matched plaintext modified email.
  const auto& key0 = response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(key0.status(), backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(key0.matched_field_info().field_value(), "hashed_john");
  backend::UserDataDiagnostics expected_key0;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_PLAINTEXT
        normalization_metadata {
          normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED
        }
      )pb",
      &expected_key0));
  EXPECT_THAT(key0.matched_field_info().user_data_diagnostics(),
              EqualsProto(expected_key0));

  // Key 1: unmatched plaintext unchanged phone (field_value cleared,
  // diagnostics preserved).
  const auto& key1 = response.matched_data_records(0).matched_keys(1).field();
  EXPECT_EQ(key1.status(), backend::STATUS_SUCCESS_UNMATCHED);
  EXPECT_TRUE(key1.matched_field_info().field_value().empty());
  backend::UserDataDiagnostics expected_key1;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_PLAINTEXT
        normalization_metadata {
          normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED
        }
      )pb",
      &expected_key1));
  EXPECT_THAT(key1.matched_field_info().user_data_diagnostics(),
              EqualsProto(expected_key1));

  // Key 2: unmatched unknown-format email (treated as plaintext, fallback).
  const auto& key2 = response.matched_data_records(0).matched_keys(2).field();
  EXPECT_EQ(key2.status(), backend::STATUS_SUCCESS_UNMATCHED);
  EXPECT_TRUE(key2.matched_field_info().field_value().empty());
  backend::UserDataDiagnostics expected_key2;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_UNKNOWN
        normalization_metadata {
          normalization_outcome: NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED
        }
      )pb",
      &expected_key2));
  EXPECT_THAT(key2.matched_field_info().user_data_diagnostics(),
              EqualsProto(expected_key2));

  // Key 3: matched hashed email (no normalization_metadata).
  const auto& key3 = response.matched_data_records(0).matched_keys(3).field();
  EXPECT_EQ(key3.status(), backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(key3.matched_field_info().field_value(), kHashedEmail);
  backend::UserDataDiagnostics expected_key3;
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_HASHED
      )pb",
      &expected_key3));
  EXPECT_THAT(key3.matched_field_info().user_data_diagnostics(),
              EqualsProto(expected_key3));
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedForCompositeAddressesPlaintextAndHashed) {
  constexpr absl::string_view kHashedFirstName =
      "l4p3M4z5j6K7L8M9N0O1P2Q3R4S5T6U7V8W9X0Y1Z2A=";
  constexpr absl::string_view kHashedLastName =
      "a1b2c3d4e5f6g7h8i9j0k1l2m3n4o5p6q7r8s9t0u1v=";

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          # Plaintext composite address (unmatched) with non-canonical subfield order.
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "United States" }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
            }
          }
          # Hashed composite address (matched).
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2hhc2hlZF9maXJzdA=="  # base64("enc_hashed_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2hhc2hlZF9sYXN0"  # base64("enc_hashed_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("Mr. John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("doe"));
  EXPECT_CALL(*mock_key, Decrypt("enc_hashed_first"))
      .WillOnce(Return(std::string(kHashedFirstName)));
  EXPECT_CALL(*mock_key, Decrypt("enc_hashed_last"))
      .WillOnce(Return(std::string(kHashedLastName)));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_john"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_doe"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_johnhashed_doeus90210"))
      .WillOnce(Return("hashed_plaintext_addr"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash(absl::StrCat(kHashedFirstName, kHashedLastName,
                                             "us90210")))
      .WillOnce(Return("hashed_addr"));

  EXPECT_CALL(*mock_key, Encrypt("hashed_plaintext_addr"))
      .WillOnce(Return("enc_hashed_plaintext_addr"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_addr"))
      .WillOnce(Return("enc_hashed_addr"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (int i = 0; i < ctx.request->data_records_size(); ++i) {
          const auto& record = ctx.request->data_records(i);
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          if (i == 1) {
            result->add_matched_data_records()->mutable_lookup_key()->set_key(
                record.lookup_key().key());
          }
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  ASSERT_EQ(response.matched_data_records_size(), 1);
  ASSERT_EQ(response.matched_data_records(0).matched_keys_size(), 2);

  // Key 0: unmatched plaintext composite address (field_values cleared,
  // diagnostics preserved in request subfield order).
  const auto& plaintext_addr =
      response.matched_data_records(0).matched_keys(0).composite_field();
  EXPECT_EQ(plaintext_addr.status(), backend::STATUS_SUCCESS_UNMATCHED);
  ASSERT_EQ(plaintext_addr.matched_field_info_size(), 4);
  for (const auto& info : plaintext_addr.matched_field_info()) {
    EXPECT_TRUE(info.field_value().empty());
  }
  auto parse_diagnostics = [](absl::string_view text) {
    backend::UserDataDiagnostics msg;
    EXPECT_TRUE(TextFormat::ParseFromString(text, &msg));
    return msg;
  };
  // Index 0: ZIP_CODE ("90210" -> unchanged, no decrypted_user_data_format).
  EXPECT_THAT(plaintext_addr.matched_field_info(0).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                normalization_metadata {
                  normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED
                }
              )pb")));
  // Index 1: COUNTRY_CODE ("United States" -> "us", modified, no format).
  EXPECT_THAT(plaintext_addr.matched_field_info(1).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                normalization_metadata {
                  normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED
                }
              )pb")));
  // Index 2: LAST_NAME ("doe" -> unchanged, PLAINTEXT).
  EXPECT_THAT(plaintext_addr.matched_field_info(2).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_PLAINTEXT
                normalization_metadata {
                  normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED
                }
              )pb")));
  // Index 3: FIRST_NAME ("Mr. John" -> modified, PLAINTEXT).
  EXPECT_THAT(plaintext_addr.matched_field_info(3).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_PLAINTEXT
                normalization_metadata {
                  normalization_outcome: NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED
                }
              )pb")));

  // Key 1: matched hashed composite address.
  const auto& hashed_addr =
      response.matched_data_records(0).matched_keys(1).composite_field();
  EXPECT_EQ(hashed_addr.status(), backend::STATUS_SUCCESS_MATCHED);
  ASSERT_EQ(hashed_addr.matched_field_info_size(), 4);
  EXPECT_THAT(hashed_addr.matched_field_info(0).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_HASHED
              )pb")));
  EXPECT_THAT(hashed_addr.matched_field_info(1).user_data_diagnostics(),
              EqualsProto(parse_diagnostics(R"pb(
                decrypted_user_data_format: DECRYPTED_USER_DATA_FORMAT_HASHED
              )pb")));
  EXPECT_FALSE(hashed_addr.matched_field_info(2).has_user_data_diagnostics());
  EXPECT_FALSE(hashed_addr.matched_field_info(3).has_user_data_diagnostics());
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedForCompositeAddressUnknownAndFallback) {
  constexpr absl::string_view kHashedFirstName =
      "l4p3M4z5j6K7L8M9N0O1P2Q3R4S5T6U7V8W9X0Y1Z2A=";
  constexpr absl::string_view kHexLastName =
      "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "us" }
              values { type: FIELD_TYPE_ZIP_CODE value: "---" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_first"))
      .WillOnce(Return(std::string(kHashedFirstName)));
  EXPECT_CALL(*mock_key, Decrypt("enc_last"))
      .WillOnce(Return(std::string(kHexLastName)));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(_))
      .WillRepeatedly(Return("hashed_part"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_part"))
      .WillOnce(Return("enc_hashed_addr"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        const auto& record = ctx.request->data_records(0);
        auto* result = lookup_response.add_lookup_results();
        result->set_status(backend::LookupResult::STATUS_SUCCESS);
        *result->mutable_client_data_record() = record;
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& addr =
      response.matched_data_records(0).matched_keys(0).composite_field();
  ASSERT_EQ(addr.matched_field_info_size(), 4);
  EXPECT_EQ(addr.matched_field_info(0)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN);
  EXPECT_EQ(addr.matched_field_info(1)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN);
  EXPECT_FALSE(addr.matched_field_info(2)
                   .user_data_diagnostics()
                   .has_decrypted_user_data_format());
  EXPECT_EQ(addr.matched_field_info(2)
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
  EXPECT_EQ(addr.matched_field_info(3)
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED);
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPreservedOnLookupServiceFieldFailure) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2VtYWls"  # base64("enc_email")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_email"))
      .WillOnce(Return("John.Doe@Gmail.com"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("Doe"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(_))
      .WillRepeatedly(Return("hashed_part"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_part"))
      .Times(2)
      .WillRepeatedly(Return("enc_hashed_part"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_FAILED);
          *result->mutable_client_data_record() = record;
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& single_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(single_field.status(), backend::STATUS_FAILED);
  EXPECT_TRUE(single_field.matched_field_info().field_value().empty());
  EXPECT_EQ(single_field.matched_field_info()
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);

  const auto& addr =
      response.matched_data_records(0).matched_keys(1).composite_field();
  EXPECT_EQ(addr.status(), backend::STATUS_FAILED);
  ASSERT_EQ(addr.matched_field_info_size(), 4);
  for (const auto& info : addr.matched_field_info()) {
    EXPECT_TRUE(info.field_value().empty());
    EXPECT_TRUE(info.has_user_data_diagnostics());
  }
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedForDeferredPhonesWithCountryCodeHint) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
          user_data_normalizer_options {
            phone_number_normalizer_options { use_country_code_hint: true }
          }
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_PHONE
              value: "ZW5jX3Bob25lXzE="  # base64("enc_phone_1")
            }
          }
          match_keys {
            field {
              type: FIELD_TYPE_PHONE
              value: "ZW5jX3Bob25lXzI="  # base64("enc_phone_2")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_phone_1"))
      .WillOnce(Return("6502530000"));
  EXPECT_CALL(*mock_key, Decrypt("enc_phone_2"))
      .WillOnce(Return("+16502530001"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("Doe"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530000"))
      .WillOnce(Return("hashed_phone_1"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("+16502530001"))
      .WillOnce(Return("hashed_phone_2"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("john"))
      .WillOnce(Return("hashed_john"));
  EXPECT_CALL(*mock_hasher_, Base64EncodedHash("doe"))
      .WillOnce(Return("hashed_doe"));
  EXPECT_CALL(*mock_hasher_,
              Base64EncodedHash("hashed_johnhashed_doeus90210"))
      .WillOnce(Return("hashed_addr"));

  EXPECT_CALL(*mock_key, Encrypt("hashed_phone_1"))
      .WillOnce(Return("enc_hashed_phone_1"));
  EXPECT_CALL(*mock_key, Encrypt("hashed_phone_2"))
      .WillOnce(Return(absl::InternalError("encrypt failed")));
  EXPECT_CALL(*mock_key, Encrypt("hashed_addr"))
      .WillOnce(Return("enc_hashed_addr"));

  EXPECT_CALL(*mock_lookup_service_client_, Lookup)
      .WillOnce([](auto& ctx) {
        LookupServiceResponse lookup_response;
        for (const auto& record : ctx.request->data_records()) {
          auto* result = lookup_response.add_lookup_results();
          result->set_status(backend::LookupResult::STATUS_SUCCESS);
          *result->mutable_client_data_record() = record;
          result->add_matched_data_records()->mutable_lookup_key()->set_key(
              record.lookup_key().key());
        }
        MockLookupSuccess(lookup_response, ctx);
      });

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& phone1 =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(phone1.status(), backend::STATUS_SUCCESS_MATCHED);
  EXPECT_EQ(phone1.matched_field_info()
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_EQ(phone1.matched_field_info()
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  const auto& phone2 =
      response.matched_data_records(0).matched_keys(1).field();
  EXPECT_EQ(phone2.status(), backend::STATUS_FAILED);
  EXPECT_EQ(phone2.matched_field_info()
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_EQ(phone2.matched_field_info()
                .user_data_diagnostics()
                .normalization_metadata()
                .normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
}

TEST_F(KmsEncryptedMatchTaskTest,
       UserDataDiagnosticsPopulatedWhenHashingFailsAfterDetection) {
  auto request = std::make_shared<MatchRequest>();
  ASSERT_TRUE(TextFormat::ParseFromString(
      R"pb(
        application: APPLICATION_ECL
        match_key_format: MATCH_KEY_FORMAT_HASHED_ENCRYPTED
        key_encoding: MATCH_KEY_ENCODING_BASE64
        match_request_options {
          enable_encrypted_plaintext_pii_auto_detection: true
        }
        encryption_key {
          wrapped_key {
            key_type: KEY_TYPE_XCHACHA20_POLY1305
            encrypted_dek: "test_dek"
            kek_kms_resource_id: "test_kek_id"
            gcp_wrapped_key_info { wip_provider: "test_wip_provider" }
          }
        }
        data_records {
          match_keys {
            field {
              type: FIELD_TYPE_EMAIL
              value: "ZW5jX2VtYWls"  # base64("enc_email")
            }
          }
          match_keys {
            composite_field {
              type: COMPOSITE_FIELD_TYPE_ADDRESS
              values {
                type: FIELD_TYPE_FIRST_NAME
                value: "ZW5jX2ZpcnN0"  # base64("enc_first")
              }
              values {
                type: FIELD_TYPE_LAST_NAME
                value: "ZW5jX2xhc3Q="  # base64("enc_last")
              }
              values { type: FIELD_TYPE_COUNTRY_CODE value: "US" }
              values { type: FIELD_TYPE_ZIP_CODE value: "90210" }
            }
          }
        }
      )pb",
      request.get()));

  auto mock_key = std::make_shared<MockCryptoKey>();
  EXPECT_CALL(*mock_aead_crypto_client_, GetCryptoKeyAsync)
      .WillOnce([&](auto ctx) { MockGetCryptoKeySuccess(mock_key, ctx); });

  EXPECT_CALL(*mock_key, Decrypt("enc_email"))
      .WillOnce(Return("John.Doe@Gmail.com"));
  EXPECT_CALL(*mock_key, Decrypt("enc_first")).WillOnce(Return("John"));
  EXPECT_CALL(*mock_key, Decrypt("enc_last")).WillOnce(Return("Doe"));

  EXPECT_CALL(*mock_hasher_, Base64EncodedHash(_))
      .WillRepeatedly(Return(absl::InternalError("hash failed")));

  MatchResponse response;
  absl::Notification finished;
  AsyncContext<MatchRequest, MatchResponse> context(
      request,
      [&](auto& ctx) {
        EXPECT_THAT(ctx.status, IsOk());
        if (ctx.response != nullptr) {
          response = *ctx.response;
        }
        finished.Notify();
      },
      logger_);
  kms_encrypted_match_task_.Match(context);
  ASSERT_TRUE(finished.WaitForNotificationWithTimeout(absl::Seconds(5)));

  const auto& matched_field =
      response.matched_data_records(0).matched_keys(0).field();
  EXPECT_EQ(matched_field.status(), backend::STATUS_FAILED);
  EXPECT_EQ(matched_field.matched_field_info()
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_FALSE(matched_field.matched_field_info()
                   .user_data_diagnostics()
                   .has_normalization_metadata());

  const auto& addr =
      response.matched_data_records(0).matched_keys(1).composite_field();
  EXPECT_EQ(addr.status(), backend::STATUS_FAILED);
  ASSERT_EQ(addr.matched_field_info_size(), 4);
  EXPECT_EQ(addr.matched_field_info(0)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_FALSE(addr.matched_field_info(0)
                   .user_data_diagnostics()
                   .has_normalization_metadata());
  EXPECT_EQ(addr.matched_field_info(1)
                .user_data_diagnostics()
                .decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_FALSE(addr.matched_field_info(1)
                   .user_data_diagnostics()
                   .has_normalization_metadata());
  EXPECT_FALSE(addr.matched_field_info(2).has_user_data_diagnostics());
  EXPECT_FALSE(addr.matched_field_info(3).has_user_data_diagnostics());
}

}  // namespace
}  // namespace google::confidential_match::match_service
