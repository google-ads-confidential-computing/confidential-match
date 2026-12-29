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

#include "cc/core/logger/stdout_log_sink.h"

#include <cstdio>

#include "absl/base/log_severity.h"
#include "absl/log/globals.h"
#include "absl/log/log_entry.h"
#include "absl/strings/string_view.h"

namespace google::confidential_match {

void StdoutLogSink::Send(const absl::LogEntry& entry) {
  if (output_ == nullptr) {
    return;
  }
  if (entry.log_severity() < absl::StderrThreshold()) {
    const absl::string_view msg = entry.text_message_with_prefix_and_newline();
    std::fwrite(msg.data(), 1, msg.size(), output_);
    std::fflush(output_);
  }
}

void StdoutLogSink::Flush() {
  if (output_ != nullptr) {
    std::fflush(output_);
  }
}

}  // namespace google::confidential_match
