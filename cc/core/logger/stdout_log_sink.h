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

#ifndef CC_CORE_LOGGER_STDOUT_LOG_SINK_H_
#define CC_CORE_LOGGER_STDOUT_LOG_SINK_H_

#include <cstdio>

#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"

namespace google::confidential_match {

// Routes Abseil logs below absl::StderrThreshold() to stdout (or an injected
// stream) so Confidential Space Cloud Logging ingests INFO/WARNING at INFO
// severity rather than ERROR (which is used for stderr).
class StdoutLogSink final : public absl::LogSink {
 public:
  // `output` is non-owning and must outlive this sink (or remain valid until
  // `absl::RemoveLogSink`).
  explicit StdoutLogSink(std::FILE* output = stdout) : output_(output) {}

  StdoutLogSink(const StdoutLogSink&) = delete;
  StdoutLogSink& operator=(const StdoutLogSink&) = delete;

  void Send(const absl::LogEntry& entry) override;
  void Flush() override;

 private:
  std::FILE* output_;
};

}  // namespace google::confidential_match

#endif  // CC_CORE_LOGGER_STDOUT_LOG_SINK_H_
