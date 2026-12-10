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

#ifndef CC_MATCH_SERVICE_CONVERTERS_USER_DATA_DIAGNOSTICS_CONVERTERS_H_
#define CC_MATCH_SERVICE_CONVERTERS_USER_DATA_DIAGNOSTICS_CONVERTERS_H_

#include "absl/status/status.h"

#include "protos/match_service/api/v1/match_service.pb.h"
#include "protos/match_service/backend/match_service.pb.h"

namespace google::confidential_match::match_service {

// Converts an API UserDataDiagnostics to the backend format. Only the fields
// that are set in `in` are copied, so unset fields stay unset in `out`.
absl::Status ToBackend(const api::v1::UserDataDiagnostics& in,
                       backend::UserDataDiagnostics& out);

// Converts a backend UserDataDiagnostics to the API format. Only the fields
// that are set in `in` are copied, so unset fields stay unset in `out`.
absl::Status ToApi(const backend::UserDataDiagnostics& in,
                   api::v1::UserDataDiagnostics& out);

// Converts an API NormalizationMetadata to the backend format. Only the fields
// that are set in `in` are copied, so unset fields stay unset in `out`.
absl::Status ToBackend(const api::v1::NormalizationMetadata& in,
                       backend::NormalizationMetadata& out);

// Converts a backend NormalizationMetadata to the API format. Only the fields
// that are set in `in` are copied, so unset fields stay unset in `out`.
absl::Status ToApi(const backend::NormalizationMetadata& in,
                   api::v1::NormalizationMetadata& out);

// Converts an API DecryptedUserDataFormat to the backend format.
absl::Status ToBackend(const api::v1::DecryptedUserDataFormat& in,
                       backend::DecryptedUserDataFormat& out);

// Converts a backend DecryptedUserDataFormat to the API format.
absl::Status ToApi(const backend::DecryptedUserDataFormat& in,
                   api::v1::DecryptedUserDataFormat& out);

// Converts an API NormalizationOutcome to the backend format.
absl::Status ToBackend(const api::v1::NormalizationOutcome& in,
                       backend::NormalizationOutcome& out);

// Converts a backend NormalizationOutcome to the API format.
absl::Status ToApi(const backend::NormalizationOutcome& in,
                   api::v1::NormalizationOutcome& out);

}  // namespace google::confidential_match::match_service

#endif  // CC_MATCH_SERVICE_CONVERTERS_USER_DATA_DIAGNOSTICS_CONVERTERS_H_
