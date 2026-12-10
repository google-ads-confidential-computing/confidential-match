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

#include "cc/match_service/converters/user_data_diagnostics_converters.h"

#include "absl/status/status.h"
#include "absl/status/status_matchers.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"

#include "protos/match_service/api/v1/match_service.pb.h"
#include "protos/match_service/backend/match_service.pb.h"

namespace google::confidential_match::match_service {
namespace {

using ::absl::StatusCode;
using ::absl_testing::IsOk;
using ::absl_testing::StatusIs;

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendConvertsEmptyObject) {
  api::v1::UserDataDiagnostics in;
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendClearsPrePopulatedOutputFields) {
  api::v1::UserDataDiagnostics in;
  backend::UserDataDiagnostics out;
  out.set_decrypted_user_data_format(
      backend::DECRYPTED_USER_DATA_FORMAT_HASHED);
  out.mutable_normalization_metadata()->set_normalization_outcome(
      backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendConvertsFormatOnly) {
  api::v1::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(
      api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_TRUE(out.has_decrypted_user_data_format());
  EXPECT_EQ(out.decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendConvertsNormalizationMetadataOnly) {
  api::v1::UserDataDiagnostics in;
  in.mutable_normalization_metadata()->set_normalization_outcome(
      api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_TRUE(out.has_normalization_metadata());
  EXPECT_TRUE(out.normalization_metadata().has_normalization_outcome());
  EXPECT_EQ(out.normalization_metadata().normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendConvertsAllFields) {
  api::v1::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(
      api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  in.mutable_normalization_metadata()->set_normalization_outcome(
      api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_TRUE(out.has_decrypted_user_data_format());
  EXPECT_EQ(out.decrypted_user_data_format(),
            backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  EXPECT_TRUE(out.has_normalization_metadata());
  EXPECT_TRUE(out.normalization_metadata().has_normalization_outcome());
  EXPECT_EQ(out.normalization_metadata().normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendFailsOnInvalidFormat) {
  api::v1::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(
      static_cast<api::v1::DecryptedUserDataFormat>(-1));
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToBackendFailsOnInvalidNormalizationMetadata) {
  api::v1::UserDataDiagnostics in;
  in.mutable_normalization_metadata()->set_normalization_outcome(
      static_cast<api::v1::NormalizationOutcome>(-1));
  backend::UserDataDiagnostics out;

  EXPECT_THAT(ToBackend(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiConvertsEmptyObject) {
  backend::UserDataDiagnostics in;
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiClearsPrePopulatedOutputFields) {
  backend::UserDataDiagnostics in;
  api::v1::UserDataDiagnostics out;
  out.set_decrypted_user_data_format(
      api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);
  out.mutable_normalization_metadata()->set_normalization_outcome(
      api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiConvertsFormatOnly) {
  backend::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(
      backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_TRUE(out.has_decrypted_user_data_format());
  EXPECT_EQ(out.decrypted_user_data_format(),
            api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);
  EXPECT_FALSE(out.has_normalization_metadata());
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiConvertsNormalizationMetadataOnly) {
  backend::UserDataDiagnostics in;
  in.mutable_normalization_metadata()->set_normalization_outcome(
      backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED);
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_FALSE(out.has_decrypted_user_data_format());
  EXPECT_TRUE(out.has_normalization_metadata());
  EXPECT_TRUE(out.normalization_metadata().has_normalization_outcome());
  EXPECT_EQ(out.normalization_metadata().normalization_outcome(),
            api::v1::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED);
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiConvertsAllFields) {
  backend::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(backend::DECRYPTED_USER_DATA_FORMAT_HASHED);
  in.mutable_normalization_metadata()->set_normalization_outcome(
      backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_TRUE(out.has_decrypted_user_data_format());
  EXPECT_EQ(out.decrypted_user_data_format(),
            api::v1::DECRYPTED_USER_DATA_FORMAT_HASHED);
  EXPECT_TRUE(out.has_normalization_metadata());
  EXPECT_TRUE(out.normalization_metadata().has_normalization_outcome());
  EXPECT_EQ(out.normalization_metadata().normalization_outcome(),
            api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiFailsOnInvalidFormat) {
  backend::UserDataDiagnostics in;
  in.set_decrypted_user_data_format(
      static_cast<backend::DecryptedUserDataFormat>(-1));
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     UserDataDiagnostics_ToApiFailsOnInvalidNormalizationMetadata) {
  backend::UserDataDiagnostics in;
  in.mutable_normalization_metadata()->set_normalization_outcome(
      static_cast<backend::NormalizationOutcome>(-1));
  api::v1::UserDataDiagnostics out;

  EXPECT_THAT(ToApi(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToBackendConvertsEmptyObject) {
  api::v1::NormalizationMetadata in;
  backend::NormalizationMetadata out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_FALSE(out.has_normalization_outcome());
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToBackendClearsPrePopulatedOutputFields) {
  api::v1::NormalizationMetadata in;
  backend::NormalizationMetadata out;
  out.set_normalization_outcome(
      backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_FALSE(out.has_normalization_outcome());
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToBackendConvertsNormalizationOutcome) {
  api::v1::NormalizationMetadata in;
  in.set_normalization_outcome(api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED);
  backend::NormalizationMetadata out;

  EXPECT_THAT(ToBackend(in, out), IsOk());
  EXPECT_TRUE(out.has_normalization_outcome());
  EXPECT_EQ(out.normalization_outcome(),
            backend::NORMALIZATION_OUTCOME_UNSPECIFIED);
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToBackendFailsOnInvalidInput) {
  api::v1::NormalizationMetadata in;
  in.set_normalization_outcome(static_cast<api::v1::NormalizationOutcome>(-1));
  backend::NormalizationMetadata out;

  EXPECT_THAT(ToBackend(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToApiConvertsEmptyObject) {
  backend::NormalizationMetadata in;
  api::v1::NormalizationMetadata out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_FALSE(out.has_normalization_outcome());
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToApiClearsPrePopulatedOutputFields) {
  backend::NormalizationMetadata in;
  api::v1::NormalizationMetadata out;
  out.set_normalization_outcome(
      api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_FALSE(out.has_normalization_outcome());
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToApiConvertsNormalizationOutcome) {
  backend::NormalizationMetadata in;
  in.set_normalization_outcome(backend::NORMALIZATION_OUTCOME_UNSPECIFIED);
  api::v1::NormalizationMetadata out;

  EXPECT_THAT(ToApi(in, out), IsOk());
  EXPECT_TRUE(out.has_normalization_outcome());
  EXPECT_EQ(out.normalization_outcome(),
            api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED);
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationMetadata_ToApiFailsOnInvalidInput) {
  backend::NormalizationMetadata in;
  in.set_normalization_outcome(static_cast<backend::NormalizationOutcome>(-1));
  api::v1::NormalizationMetadata out;

  EXPECT_THAT(ToApi(in, out), StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     DecryptedUserDataFormat_ToBackendConvertsAllValidValues) {
  backend::DecryptedUserDataFormat out;

  EXPECT_THAT(ToBackend(api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED, out),
              IsOk());
  EXPECT_EQ(out, backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);

  EXPECT_THAT(ToBackend(api::v1::DECRYPTED_USER_DATA_FORMAT_HASHED, out),
              IsOk());
  EXPECT_EQ(out, backend::DECRYPTED_USER_DATA_FORMAT_HASHED);

  EXPECT_THAT(ToBackend(api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT, out),
              IsOk());
  EXPECT_EQ(out, backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);

  EXPECT_THAT(ToBackend(api::v1::DECRYPTED_USER_DATA_FORMAT_UNKNOWN, out),
              IsOk());
  EXPECT_EQ(out, backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN);
}

TEST(UserDataDiagnosticsConvertersTest,
     DecryptedUserDataFormat_ToBackendFailsOnInvalidInput) {
  backend::DecryptedUserDataFormat out;
  EXPECT_THAT(ToBackend(static_cast<api::v1::DecryptedUserDataFormat>(-1), out),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     DecryptedUserDataFormat_ToApiConvertsAllValidValues) {
  api::v1::DecryptedUserDataFormat out;

  EXPECT_THAT(ToApi(backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED, out),
              IsOk());
  EXPECT_EQ(out, api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED);

  EXPECT_THAT(ToApi(backend::DECRYPTED_USER_DATA_FORMAT_HASHED, out), IsOk());
  EXPECT_EQ(out, api::v1::DECRYPTED_USER_DATA_FORMAT_HASHED);

  EXPECT_THAT(ToApi(backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT, out),
              IsOk());
  EXPECT_EQ(out, api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT);

  EXPECT_THAT(ToApi(backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN, out), IsOk());
  EXPECT_EQ(out, api::v1::DECRYPTED_USER_DATA_FORMAT_UNKNOWN);
}

TEST(UserDataDiagnosticsConvertersTest,
     DecryptedUserDataFormat_ToApiFailsOnInvalidInput) {
  api::v1::DecryptedUserDataFormat out;
  EXPECT_THAT(ToApi(static_cast<backend::DecryptedUserDataFormat>(-1), out),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationOutcome_ToBackendConvertsAllValidValues) {
  backend::NormalizationOutcome out;

  EXPECT_THAT(ToBackend(api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED, out),
              IsOk());
  EXPECT_EQ(out, backend::NORMALIZATION_OUTCOME_UNSPECIFIED);

  EXPECT_THAT(
      ToBackend(api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED, out),
      IsOk());
  EXPECT_EQ(out, backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  EXPECT_THAT(
      ToBackend(api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED, out),
      IsOk());
  EXPECT_EQ(out, backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);

  EXPECT_THAT(
      ToBackend(api::v1::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED, out),
      IsOk());
  EXPECT_EQ(out, backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED);
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationOutcome_ToBackendFailsOnInvalidInput) {
  backend::NormalizationOutcome out;
  EXPECT_THAT(ToBackend(static_cast<api::v1::NormalizationOutcome>(-1), out),
              StatusIs(StatusCode::kInvalidArgument));
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationOutcome_ToApiConvertsAllValidValues) {
  api::v1::NormalizationOutcome out;

  EXPECT_THAT(ToApi(backend::NORMALIZATION_OUTCOME_UNSPECIFIED, out), IsOk());
  EXPECT_EQ(out, api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED);

  EXPECT_THAT(ToApi(backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED, out),
              IsOk());
  EXPECT_EQ(out, api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED);

  EXPECT_THAT(ToApi(backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED, out),
              IsOk());
  EXPECT_EQ(out, api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED);

  EXPECT_THAT(ToApi(backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED, out),
              IsOk());
  EXPECT_EQ(out, api::v1::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED);
}

TEST(UserDataDiagnosticsConvertersTest,
     NormalizationOutcome_ToApiFailsOnInvalidInput) {
  api::v1::NormalizationOutcome out;
  EXPECT_THAT(ToApi(static_cast<backend::NormalizationOutcome>(-1), out),
              StatusIs(StatusCode::kInvalidArgument));
}

}  // namespace
}  // namespace google::confidential_match::match_service
