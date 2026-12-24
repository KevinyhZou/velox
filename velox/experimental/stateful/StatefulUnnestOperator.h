/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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
#pragma once

#include <cstdint>
#include <vector>

#include "velox/core/PlanNode.h"
#include "velox/experimental/stateful/StatefulOperator.h"

namespace facebook::velox::stateful {

// Replicates the changelog kind along with the other input columns and drains
// all output batches before the upstream operator can send another input.
class StatefulUnnestOperator final : public StatefulOperator {
 public:
  StatefulUnnestOperator(
      int32_t operatorId,
      exec::DriverCtx* driverCtx,
      const core::UnnestNode& node,
      std::vector<StatefulOperatorPtr> targets);

  void addInput(StreamElementPtr input) override;
  void advance() override;

 private:
  const RowTypePtr outputType_;
  const column_index_t rowKindChannel_;
  bool appendOnly_{true};
};

} // namespace facebook::velox::stateful
