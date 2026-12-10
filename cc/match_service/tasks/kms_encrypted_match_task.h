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

#ifndef CC_MATCH_SERVICE_TASKS_KMS_ENCRYPTED_MATCH_TASK_H_
#define CC_MATCH_SERVICE_TASKS_KMS_ENCRYPTED_MATCH_TASK_H_

#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/mutex.h"
#include "absl/time/time.h"
#include "absl/types/span.h"
#include "cc/core/async/async_context.h"
#include "cc/core/hash/hasher_interface.h"
#include "cc/core/logger/logger_interface.h"
#include "cc/match_service/crypto_client/crypto_client_interface.h"
#include "cc/match_service/crypto_client/crypto_key_interface.h"
#include "cc/match_service/data_format_detectors/user_data_detector.h"
#include "cc/match_service/data_normalizer/user_data_normalizer.h"
#include "cc/match_service/lookup_service_client/lookup_service_client_interface.h"
#include "cc/match_service/tasks/match_task_interface.h"
#include "cc/public/cpio/interface/metric_client/metric_client_interface.h"
#include "protos/core/encryption_key_info.pb.h"
#include "protos/match_service/backend/lookup.pb.h"
#include "protos/match_service/backend/match_service.pb.h"
#include "protos/match_service/backend/private_key_endpoints.pb.h"

namespace google::confidential_match::match_service {

namespace encrypted_match_task_internal {

// Stores the indices of a specific match key in the original request.
struct KeyIndex {
  // The index of the data record containing the key.
  int data_records_index;
  // The index of the match key containing the key.
  int match_keys_index;

  // The equality and inequality operators need to be defined currently since
  // the codebase is configured to compile with C++17.
  bool operator==(const KeyIndex& other) const {
    return data_records_index == other.data_records_index &&
           match_keys_index == other.match_keys_index;
  }

  bool operator!=(const KeyIndex& other) const { return !(*this == other); }
};

// Represents an encrypted match key and associated metadata.
struct EncryptedMatchKey {
  // The encrypted match key, encoded in base-64, regardless of the original
  // encoding in the request.
  std::string encrypted_match_key;
  // The type of match key being stored.
  backend::FieldType field_type = backend::FieldType::FIELD_TYPE_UNSPECIFIED;
  // The position of the encrypted match key within the original request.
  KeyIndex key_index;
};

// A group of match keys that share the same encryption configuration.
struct KeyGroup {
  // The specific key info proto required for the LookupServiceRequest.
  std::shared_ptr<backend::EncryptionKey> key_info;
  // A list of match keys encrypted with the key in this group.
  // Any fields sharing the same key index (eg. composite fields like first and
  // last name) must be stored contiguously.
  std::vector<EncryptedMatchKey> keys;
};

// Reconstructs all parts of a composite address field.
absl::Status ReconstructAddressParts(
    absl::Span<const std::pair<backend::FieldType, absl::string_view>>
        decrypted_fields,
    const backend::CompositeField& composite_field,
    std::vector<std::string>& decrypted_parts);

// Returns the number of contiguous keys in `keys` starting from `start_index`
// that share the same KeyIndex (data_records_index and match_keys_index).
size_t CountSubkeysForMatchKey(absl::Span<const EncryptedMatchKey> keys,
                               size_t start_index);

// Returns a std::nullopt if all subkeys succeed decryption. If both country
// code and zip code fail decryption (and first/last names succeed), returns
// a specialized internal error indicating likely format mis-classification.
std::optional<backend::ErrorReason> CheckDecryptionError(
    absl::Span<const EncryptedMatchKey> sub_keys,
    absl::Span<const absl::StatusOr<std::string>> decrypted_results,
    LoggerInterface* logger = nullptr);

}  // namespace encrypted_match_task_internal

// A task to perform a matching operation for KMS-encrypted data.
class KmsEncryptedMatchTask : public MatchTaskInterface {
 public:
  // Does not take any ownership, and all pointers must refer to valid objects
  // that outlive the KmsEncryptedMatchTask object.
  explicit KmsEncryptedMatchTask(
      LookupServiceClientInterface* lookup_service_client,
      CryptoClientInterface* aead_crypto_client, HasherInterface* sha256_hasher,
      CryptoClientInterface* hybrid_crypto_client,
      const backend::PrivateKeyEndpoints& private_key_endpoints,
      scp::cpio::MetricClientInterface* metric_client = nullptr,
      absl::string_view metric_namespace = "",
      bool enable_encrypted_country_zip_code = false,
      bool enable_hashed_pii_validation = false)
      : lookup_service_client_(lookup_service_client),
        aead_crypto_client_(aead_crypto_client),
        sha256_hasher_(sha256_hasher),
        hybrid_crypto_client_(hybrid_crypto_client),
        private_key_endpoints_(private_key_endpoints),
        metric_client_(metric_client),
        metric_namespace_(metric_namespace),
        enable_encrypted_country_zip_code_(enable_encrypted_country_zip_code),
        enable_hashed_pii_validation_(enable_hashed_pii_validation),
        user_data_normalizer_(sha256_hasher) {}

  // Returns whether match keys whose decrypted PII is not a valid hash are
  // failed (true) or only counted in shadow mode (false).
  bool IsHashedPiiValidationEnabled() const noexcept {
    return enable_hashed_pii_validation_;
  }

  // Performs the match operation.
  void Match(AsyncContext<backend::MatchRequest, backend::MatchResponse>
                 context) noexcept override;

 private:
  // A structure to hold decrypted values corresponding to the original request
  // structure, of the form: [data_record_index][match_key_index][field_index]
  // The data record and key indices map 1:1 with the indices in the request.
  // The field index represents each decrypted value within a composite
  // field in the concatenation ordering required by Lookup Service, or the
  // sole decrypted value for a non-composite field.
  using DecryptedValues = std::vector<std::vector<std::vector<std::string>>>;

  // Shared state to manage synchronization of multiple concurrent groups.
  struct MatchRequestContext {
    explicit MatchRequestContext(
        AsyncContext<backend::MatchRequest, backend::MatchResponse> ctx)
        : match_context(ctx) {}

    // Records a failed status to the context, or appends if one exists.
    // IMPORTANT: The caller is required to hold the mutex before calling this.
    void RecordFailureHoldingLock(absl::Status failed_status) noexcept;

    // The original context to eventually finish.
    AsyncContext<backend::MatchRequest, backend::MatchResponse> match_context;

    // Grid storing decrypted values: [record_index][key_index][field_index].
    // Composite fields are stored in the same concatenation order required
    // by Lookup Service, while regular fields have a single decrypted value
    // at field_index = 0.
    DecryptedValues decrypted_values;

    // Start times for each key group fetch operation.
    std::vector<absl::Time> key_group_start_times;

    // The response object, which is built up over the course of the request.
    // Any field-level errors (eg. decryption errors) are populated onto the
    // match response throughout the processing of the request.
    std::shared_ptr<backend::MatchResponse> match_response;

    // Collected responses from separate LookupService calls;
    std::vector<std::shared_ptr<backend::LookupServiceResponse>>
        lookup_responses;

    // Synchronization primitives.
    absl::Mutex mutex;
    // Indicates the current number of lookup threads that haven't finished yet.
    int pending_groups = 0;
    // The status of the operation. The first failed status code is used in the
    // event of multiple failures.
    absl::Status status = absl::OkStatus();
  };

  // A phone number whose processing is deferred until the country code hints
  // of its KeyGroup are known. Points into the KeyGroup and its decryption
  // results, which outlive it.
  struct DeferredPhone {
    const encrypted_match_task_internal::EncryptedMatchKey* key;
    absl::string_view decrypted_val;
  };

  // Handles the processing for a group of keys: Decrypts them, then calls
  // LookupService.
  void OnGroupCryptoKeyReady(
      std::shared_ptr<MatchRequestContext> state,
      encrypted_match_task_internal::KeyGroup group, size_t group_index,
      AsyncContext<google::confidential_match::EncryptionKeyInfo,
                   CryptoKeyInterface>
          key_context) noexcept;

  // Handles the response from a Lookup Service match operation.
  void OnLookupCallback(
      std::shared_ptr<MatchRequestContext> state,
      AsyncContext<backend::LookupServiceRequest,
                   backend::LookupServiceResponse>& lookup_context) noexcept;

  // Helper method to group keys by their encryption configuration.
  absl::StatusOr<std::vector<encrypted_match_task_internal::KeyGroup>>
  GroupByEncryptionKey(const backend::MatchRequest& request,
                       backend::MatchResponse& match_response);

  // Helper to create the LookupServiceRequest and populate decrypted values.
  absl::StatusOr<std::shared_ptr<backend::LookupServiceRequest>>
  CreateLookupRequest(
      MatchRequestContext& state,
      const encrypted_match_task_internal::KeyGroup& encrypted_match_keys_group,
      const CryptoKeyInterface& crypto_key);

  // Helper to batch decrypt all encrypted items for this group.
  std::vector<absl::StatusOr<std::string>> DecryptKeysInGroup(
      const encrypted_match_task_internal::KeyGroup& group,
      const CryptoKeyInterface& crypto_key);

  // The lookup record built for a match key, and the values to store in
  // `MatchRequestContext::decrypted_values` for that match key.
  struct KeyLookupResult {
    backend::LookupDataRecord lookup_record;
    std::vector<std::string> decrypted_values;
  };

  // The outcome of processing a match key: an error reason if it failed, else
  // the values to store in `MatchRequestContext::decrypted_values`.
  struct KeyOutcome {
    encrypted_match_task_internal::KeyIndex key_index;
    std::optional<backend::ErrorReason> error_reason;
    std::vector<std::string> decrypted_values;
    std::vector<backend::UserDataDiagnostics> user_data_diagnostics;
  };

  // Helper to handle processing of single field types. When plaintext PII
  // auto-detection is enabled for the request, an email or phone number that
  // is not detected as hashed is normalized, hashed, and encrypted with
  // `crypto_key` before it is looked up. Such a phone number is normalized
  // with `country_code_hint` (see
  // UserDataNormalizer::NormalizeAndHashPhoneNumber). Overwrites
  // `diagnostics_out` with any collected diagnostics even if a subsequent step
  // fails. Does not modify any shared state.
  absl::StatusOr<KeyLookupResult> ProcessSingleField(
      const encrypted_match_task_internal::EncryptedMatchKey& key,
      absl::string_view decrypted_val, const CryptoKeyInterface& crypto_key,
      const backend::MatchRequest& request, absl::string_view encryption_type,
      const std::shared_ptr<LoggerInterface>& logger,
      std::optional<absl::string_view> country_code_hint,
      std::vector<backend::UserDataDiagnostics>& diagnostics_out) const;

  // Processes `deferred_phones` with ProcessSingleField, using the hint of
  // their data record in `country_code_hints` (keyed by data record index) if
  // any; the hint is only used for phone numbers that are not detected as
  // hashed. Appends lookup records to `lookup_request` and outcomes to
  // `outcomes` without modifying any shared state.
  void ProcessDeferredPhones(
      absl::Span<const DeferredPhone> deferred_phones,
      const absl::flat_hash_map<int, std::string>& country_code_hints,
      const CryptoKeyInterface& crypto_key,
      const backend::MatchRequest& request, absl::string_view encryption_type,
      const std::shared_ptr<LoggerInterface>& logger,
      backend::LookupServiceRequest& lookup_request,
      std::vector<KeyOutcome>& outcomes) const;

  // Normalizes a single-field match key (email or phone number) on a
  // best-effort basis and returns its Base64 SHA-256 hash. A phone number is
  // normalized with `country_code_hint` (see
  // UserDataNormalizer::NormalizeAndHashPhoneNumber). Returns an error if
  // `field_type` is not an email or phone number, or if normalization or
  // hashing fails. If `outcome` is non-null, it is populated with the
  // normalization outcome.
  absl::StatusOr<std::string> NormalizeAndHashSingleField(
      backend::FieldType field_type, absl::string_view decrypted_value,
      std::optional<absl::string_view> country_code_hint,
      const backend::UserDataNormalizerOptions& normalizer_options,
      NormalizationOutcome* outcome = nullptr) const;

  // Helper to handle reconstruction, hashing, and encryption of composite
  // fields. Requires decrypted field pairs. When plaintext PII auto-detection
  // is enabled for the request, an address that is not detected as hashed is
  // normalized and its names are hashed; otherwise, only its country and zip
  // code are normalized. In either case, the address parts are then
  // concatenated, the resulting string is hashed, and the hash is encrypted
  // with `crypto_key`. Populates `diagnostics_out` in
  // [first_name, last_name, country_code, zip_code] order when format
  // detection runs, even if a subsequent step fails. Does not modify any
  // shared state.
  absl::StatusOr<KeyLookupResult> ProcessCompositeField(
      absl::Span<const std::pair<backend::FieldType, absl::string_view>>
          decrypted_fields,
      const encrypted_match_task_internal::KeyIndex& key_index,
      const CryptoKeyInterface& crypto_key,
      const backend::MatchRequest& request, absl::string_view encryption_type,
      const std::shared_ptr<LoggerInterface>& logger,
      std::vector<backend::UserDataDiagnostics>& diagnostics_out) const;

  // Publishes a single PII format detection or plaintext normalization counter
  // metric (with count = 1) via `metric_client_`.
  void RecordPiiCounterMetric(const std::shared_ptr<LoggerInterface>& logger,
                              absl::string_view metric_name,
                              absl::string_view application,
                              absl::string_view encryption_type,
                              absl::string_view pii_field_type,
                              absl::string_view outcome_label,
                              absl::string_view outcome_value) const;

  // Helper to populate the coordinator info for an encryption key.
  template <typename T>
  void PopulateCoordinatorInfo(T* coord_key) const {
    coord_key->clear_coordinator_info();
    for (const auto& endpoint : private_key_endpoints_.endpoints()) {
      auto* info = coord_key->add_coordinator_info();
      info->set_key_service_endpoint(endpoint.endpoint());
      info->set_kms_wip_provider(endpoint.gcp_wip_provider());
      info->set_key_service_audience_url(endpoint.gcp_cloud_function_url());
    }
  }

  // The client used to call Lookup Service.
  LookupServiceClientInterface* lookup_service_client_;
  // The client used to decrypt wrapped keys.
  CryptoClientInterface* aead_crypto_client_;
  // The hasher used to generate SHA-256 hashes.
  HasherInterface* sha256_hasher_;
  // The client used to acquire coordinator keys.
  CryptoClientInterface* hybrid_crypto_client_;
  // The endpoints for the private key service.
  backend::PrivateKeyEndpoints private_key_endpoints_;
  // The client responsible for recording metrics.
  scp::cpio::MetricClientInterface* metric_client_;
  // The namespace that metrics will be written to.
  std::string metric_namespace_;
  // A boolean to enable support for encrypted country code and zip code.
  bool enable_encrypted_country_zip_code_ = false;
  // Whether to fail match keys whose decrypted PII is not a valid hash when
  // plaintext PII auto-detection is disabled. When false, invalid values are
  // only counted (shadow mode).
  bool enable_hashed_pii_validation_ = false;
  // Detects whether decrypted PII is hashed when plaintext PII auto-detection
  // is enabled for a request.
  UserDataDetector user_data_detector_;
  // Normalizes and hashes decrypted plaintext PII using `sha256_hasher_`.
  UserDataNormalizer user_data_normalizer_;
};

}  // namespace google::confidential_match::match_service

#endif  // CC_MATCH_SERVICE_TASKS_KMS_ENCRYPTED_MATCH_TASK_H_
