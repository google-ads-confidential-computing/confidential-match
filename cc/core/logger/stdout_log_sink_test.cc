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
#include <string>

#include "absl/base/log_severity.h"
#include "absl/log/globals.h"
#include "absl/log/log.h"
#include "absl/log/log_sink_registry.h"
#include "gmock/gmock.h"
#include "gtest/gtest.h"

namespace google::confidential_match {
namespace {

using ::testing::HasSubstr;
using ::testing::Not;

std::string ReadAll(std::FILE* file) {
  std::rewind(file);
  std::string result;
  char buffer[256];
  while (std::size_t n = std::fread(buffer, 1, sizeof(buffer), file)) {
    result.append(buffer, n);
  }
  return result;
}

TEST(StdoutLogSinkTest, RoutesInfoAndWarningBelowStderrThreshold) {
  std::FILE* output = std::tmpfile();
  ASSERT_NE(output, nullptr);

  StdoutLogSink sink(output);
  absl::ScopedStderrThreshold stderr_threshold(
      absl::LogSeverityAtLeast::kError);
  absl::AddLogSink(&sink);

  LOG(INFO) << "info message";
  LOG(WARNING) << "warning message";
  LOG(ERROR) << "error message";
  sink.Flush();

  absl::RemoveLogSink(&sink);

  const std::string logged = ReadAll(output);
  std::fclose(output);

  EXPECT_THAT(logged, HasSubstr("info message\n"));
  EXPECT_THAT(logged, HasSubstr("warning message\n"));
  EXPECT_THAT(logged, Not(HasSubstr("error message")));
}

TEST(StdoutLogSinkTest, SkipsAllLogsWhenStderrThresholdIsInfo) {
  std::FILE* output = std::tmpfile();
  ASSERT_NE(output, nullptr);

  StdoutLogSink sink(output);
  absl::ScopedStderrThreshold stderr_threshold(absl::LogSeverityAtLeast::kInfo);
  absl::AddLogSink(&sink);

  LOG(INFO) << "info message";
  LOG(WARNING) << "warning message";
  LOG(ERROR) << "error message";

  absl::RemoveLogSink(&sink);

  const std::string logged = ReadAll(output);
  std::fclose(output);

  EXPECT_TRUE(logged.empty());
}

}  // namespace
}  // namespace google::confidential_match
