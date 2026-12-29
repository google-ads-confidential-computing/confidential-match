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

#ifndef CC_MATCH_SERVICE_VALIDATORS_MATCH_KEY_ENCODING_VALIDATOR_H_
#define CC_MATCH_SERVICE_VALIDATORS_MATCH_KEY_ENCODING_VALIDATOR_H_

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

#include "protos/match_service/backend/match_service.pb.h"

namespace google::confidential_match::match_service {

// Validates that a match key is encoded using the provided encoding type.
absl::Status ValidateMatchKeyEncoding(backend::MatchKeyEncoding encoding,
                                      absl::string_view match_key);

// Returns true if `value` matches a standard Base64-encoded SHA-256 digest of
// a known invalid/placeholder string (currently "").
// Callers must pass standard Base64 (e.g., after ConvertToBase64).
// Checks both padded and unpadded Base64 because callers may pass unpadded
// hashes in Hash-Only (MATCH_KEY_ENCODING_BASE64 pass-through) or
// Encrypted single-field PII (decrypted plaintext), whereas composite Address
// hashing always produces padded Base64 via absl::Base64Escape.
// TODO(b/592000047): Normalize single-field and composite Address inputs to
// padded Base64 in follow-up CLs so unpadded checks can be removed.
bool IsBase64Sha256OfInvalidString(absl::string_view value);

}  // namespace google::confidential_match::match_service

#endif  // CC_MATCH_SERVICE_VALIDATORS_MATCH_KEY_ENCODING_VALIDATOR_H_
