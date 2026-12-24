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
#include "velox/experimental/stateful/StatefulUnnestOperator.h"

#include "velox/exec/Unnest.h"
#include "velox/experimental/stateful/RowKind.h"
#include "velox/experimental/stateful/SchemaWithRowKindNode.h"

namespace facebook::velox::stateful {
namespace {

std::unique_ptr<exec::Operator> buildUnnestWithRowKind(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const core::UnnestNode& node) {
  auto replicated = node.replicateVariables();
  replicated.emplace_back(std::make_shared<core::FieldAccessTypedExpr>(
      TINYINT(), std::string(kRowKindColumnName)));
  auto source = std::make_shared<SchemaWithRowKindNode>(
      node.id() + "-rowkind-schema", node.sources().front());
  auto augmented = core::UnnestNode::Builder(node)
                       .replicateVariables(std::move(replicated))
                       .source(std::move(source))
                       .build();
  return std::make_unique<exec::Unnest>(operatorId, driverCtx, augmented);
}

} // namespace

StatefulUnnestOperator::StatefulUnnestOperator(
    int32_t operatorId,
    exec::DriverCtx* driverCtx,
    const core::UnnestNode& node,
    std::vector<StatefulOperatorPtr> targets)
    : StatefulOperator(
          buildUnnestWithRowKind(operatorId, driverCtx, node),
          std::move(targets)),
      outputType_(node.outputType()),
      rowKindChannel_(node.replicateVariables().size()) {}

void StatefulUnnestOperator::addInput(StreamElementPtr input) {
  auto record = std::static_pointer_cast<StreamRecord>(input);
  appendOnly_ = record->appendOnly();
  auto rows = record->toMergedRowVector(/*alwaysAppendRowKind=*/true);
  op()->traceInput(rows);
  op()->addInput(std::move(rows));
}

void StatefulUnnestOperator::advance() {
  while (auto output = op()->getOutput()) {
    auto children = output->children();
    SimpleVectorPtr<int8_t> rowKind;
    if (!appendOnly_) {
      rowKind = std::static_pointer_cast<SimpleVector<int8_t>>(
          children[rowKindChannel_]);
    }
    children.erase(children.begin() + rowKindChannel_);
    auto rows = std::make_shared<RowVector>(
        output->pool(),
        outputType_,
        output->nulls(),
        output->size(),
        std::move(children));
    pushOutput(std::make_shared<StreamRecord>(
        getPlanNodeId(), std::move(rows), std::move(rowKind)));
  }
}

} // namespace facebook::velox::stateful
