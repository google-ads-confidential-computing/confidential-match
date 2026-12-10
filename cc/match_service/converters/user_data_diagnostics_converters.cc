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
#include "absl/strings/str_cat.h"

#include "cc/core/error/status_macros.h"
#include "cc/match_service/error/error.h"
#include "protos/match_service/api/v1/match_service.pb.h"
#include "protos/match_service/backend/error.pb.h"
#include "protos/match_service/backend/match_service.pb.h"

namespace google::confidential_match::match_service {

using ::google::confidential_match::match_service::backend::Error;

absl::Status ToBackend(const api::v1::UserDataDiagnostics& in,
                       backend::UserDataDiagnostics& out) {
  out.Clear();
  if (in.has_decrypted_user_data_format()) {
    backend::DecryptedUserDataFormat format;
    RETURN_IF_ERROR(ToBackend(in.decrypted_user_data_format(), format));
    out.set_decrypted_user_data_format(format);
  }
  if (in.has_normalization_metadata()) {
    RETURN_IF_ERROR(ToBackend(in.normalization_metadata(),
                              *out.mutable_normalization_metadata()));
  }
  return absl::OkStatus();
}

absl::Status ToApi(const backend::UserDataDiagnostics& in,
                   api::v1::UserDataDiagnostics& out) {
  out.Clear();
  if (in.has_decrypted_user_data_format()) {
    api::v1::DecryptedUserDataFormat format;
    RETURN_IF_ERROR(ToApi(in.decrypted_user_data_format(), format));
    out.set_decrypted_user_data_format(format);
  }
  if (in.has_normalization_metadata()) {
    RETURN_IF_ERROR(ToApi(in.normalization_metadata(),
                          *out.mutable_normalization_metadata()));
  }
  return absl::OkStatus();
}

absl::Status ToBackend(const api::v1::NormalizationMetadata& in,
                       backend::NormalizationMetadata& out) {
  out.Clear();
  if (in.has_normalization_outcome()) {
    backend::NormalizationOutcome outcome;
    RETURN_IF_ERROR(ToBackend(in.normalization_outcome(), outcome));
    out.set_normalization_outcome(outcome);
  }
  return absl::OkStatus();
}

absl::Status ToApi(const backend::NormalizationMetadata& in,
                   api::v1::NormalizationMetadata& out) {
  out.Clear();
  if (in.has_normalization_outcome()) {
    api::v1::NormalizationOutcome outcome;
    RETURN_IF_ERROR(ToApi(in.normalization_outcome(), outcome));
    out.set_normalization_outcome(outcome);
  }
  return absl::OkStatus();
}

absl::Status ToBackend(const api::v1::DecryptedUserDataFormat& in,
                       backend::DecryptedUserDataFormat& out) {
  switch (in) {
    case api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED:
      out = backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED;
      return absl::OkStatus();
    case api::v1::DECRYPTED_USER_DATA_FORMAT_HASHED:
      out = backend::DECRYPTED_USER_DATA_FORMAT_HASHED;
      return absl::OkStatus();
    case api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT:
      out = backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT;
      return absl::OkStatus();
    case api::v1::DECRYPTED_USER_DATA_FORMAT_UNKNOWN:
      out = backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN;
      return absl::OkStatus();
    default:
      return Status(Error::CONVERTER_PARSE_ERROR,
                    absl::StrCat("Failed to parse DecryptedUserDataFormat: ",
                                 in));
  }
}

absl::Status ToApi(const backend::DecryptedUserDataFormat& in,
                   api::v1::DecryptedUserDataFormat& out) {
  switch (in) {
    case backend::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED:
      out = api::v1::DECRYPTED_USER_DATA_FORMAT_UNSPECIFIED;
      return absl::OkStatus();
    case backend::DECRYPTED_USER_DATA_FORMAT_HASHED:
      out = api::v1::DECRYPTED_USER_DATA_FORMAT_HASHED;
      return absl::OkStatus();
    case backend::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT:
      out = api::v1::DECRYPTED_USER_DATA_FORMAT_PLAINTEXT;
      return absl::OkStatus();
    case backend::DECRYPTED_USER_DATA_FORMAT_UNKNOWN:
      out = api::v1::DECRYPTED_USER_DATA_FORMAT_UNKNOWN;
      return absl::OkStatus();
    default:
      return Status(Error::CONVERTER_PARSE_ERROR,
                    absl::StrCat("Failed to parse DecryptedUserDataFormat: ",
                                 in));
  }
}

absl::Status ToBackend(const api::v1::NormalizationOutcome& in,
                       backend::NormalizationOutcome& out) {
  switch (in) {
    case api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED:
      out = backend::NORMALIZATION_OUTCOME_UNSPECIFIED;
      return absl::OkStatus();
    case api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED:
      out = backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED;
      return absl::OkStatus();
    case api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED:
      out = backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED;
      return absl::OkStatus();
    case api::v1::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED:
      out = backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED;
      return absl::OkStatus();
    default:
      return Status(
          Error::CONVERTER_PARSE_ERROR,
          absl::StrCat("Failed to parse NormalizationOutcome: ", in));
  }
}

absl::Status ToApi(const backend::NormalizationOutcome& in,
                   api::v1::NormalizationOutcome& out) {
  switch (in) {
    case backend::NORMALIZATION_OUTCOME_UNSPECIFIED:
      out = api::v1::NORMALIZATION_OUTCOME_UNSPECIFIED;
      return absl::OkStatus();
    case backend::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED:
      out = api::v1::NORMALIZATION_OUTCOME_NORMALIZED_MODIFIED;
      return absl::OkStatus();
    case backend::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED:
      out = api::v1::NORMALIZATION_OUTCOME_NORMALIZED_UNCHANGED;
      return absl::OkStatus();
    case backend::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED:
      out = api::v1::NORMALIZATION_OUTCOME_FALLBACK_UNNORMALIZED;
      return absl::OkStatus();
    default:
      return Status(
          Error::CONVERTER_PARSE_ERROR,
          absl::StrCat("Failed to parse NormalizationOutcome: ", in));
  }
}

}  // namespace google::confidential_match::match_service
