/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#include "JsonToProtoConverter.h"

#include <filesystem>
#include "bolt/common/base/tests/GTestUtils.h"
#include "bolt/connectors/hive/HiveConnectorSplit.h"
#include "bolt/dwio/common/tests/utils/DataFiles.h"
#include "bolt/exec/tests/utils/AssertQueryBuilder.h"
#include "bolt/exec/tests/utils/HiveConnectorTestBase.h"
#include "bolt/exec/tests/utils/TempDirectoryPath.h"
#include "bolt/type/Type.h"
#include "compute/BoltMetrics.h"
#include "compute/BoltPlanConverter.h"
#include "compute/WholeStageResultIterator.h"
#include "substrait/SubstraitToBoltPlan.h"

#include <folly/json.h>
#include <google/protobuf/wrappers.pb.h>

#include "FilePathGenerator.h"

using namespace bytedance::bolt;
using namespace bytedance::bolt::test;
using namespace bytedance::bolt::connector::hive;
using namespace bytedance::bolt::exec;

namespace gluten {

class Substrait2BoltPlanConversionTest : public exec::test::HiveConnectorTestBase {
 protected:
  std::vector<std::shared_ptr<bytedance::bolt::connector::ConnectorSplit>> makeSplits(
      std::shared_ptr<const core::PlanNode> planNode) {
    const auto& splitInfos = planConverter_->splitInfos();
    auto leafPlanNodeIds = planNode->leafPlanNodeIds();
    // Only one leaf node is expected here.
    EXPECT_EQ(1, leafPlanNodeIds.size());
    const auto& splitInfo = splitInfos.at(*leafPlanNodeIds.begin());

    const auto& paths = splitInfo->paths;
    const auto& starts = splitInfo->starts;
    const auto& lengths = splitInfo->lengths;
    const auto fileFormat = splitInfo->format;

    std::vector<std::shared_ptr<bytedance::bolt::connector::ConnectorSplit>> splits;
    splits.reserve(paths.size());

    for (int i = 0; i < paths.size(); i++) {
      auto path = fmt::format("{}{}", tmpDir_->getPath(), paths[i]);
      auto start = starts[i];
      auto length = lengths[i];
      auto split = HiveConnectorSplitBuilder(path)
                       .connectorId(exec::test::kHiveConnectorId)
                       .fileFormat(fileFormat)
                       .start(start)
                       .length(length)
                       .build();
      splits.emplace_back(split);
    }
    return splits;
  }

  std::shared_ptr<exec::test::TempDirectoryPath> tmpDir_{exec::test::TempDirectoryPath::create()};
  std::shared_ptr<bytedance::bolt::config::ConfigBase> boltCfg_ =
      std::make_shared<bytedance::bolt::config::ConfigBase>(std::unordered_map<std::string, std::string>());
  std::shared_ptr<BoltPlanConverter> planConverter_ =
      std::make_shared<BoltPlanConverter>(std::vector<std::shared_ptr<ResultIterator>>(), pool(), boltCfg_.get());
};

// This test will firstly generate mock TPC-H lineitem ORC file. Then, Bolt's
// computing will be tested based on the generated ORC file.
// Input: Json file of the Substrait plan for the below modified TPC-H Q6 query:
//
//  SELECT sum(l_extendedprice * l_discount) AS revenue
//  FROM lineitem
//  WHERE
//    l_shipdate_new >= 8766 AND l_shipdate_new < 9131 AND
//    l_discount BETWEEN .06 - 0.01 AND .06 + 0.01 AND
//    l_quantity < 24
//
//  Tested Bolt operators: TableScan (Filter Pushdown), Project, Aggregate.
TEST_F(Substrait2BoltPlanConversionTest, q6) {
  FLAGS_bolt_exception_user_stacktrace_enabled = true;
  FLAGS_bolt_exception_system_stacktrace_enabled = true;
  std::unordered_map<std::string, std::string> hiveConfig{
      {"hive.orc.use-column-names", "true"}, {"hive.parquet.use-column-names", "true"}};
  std::shared_ptr<const bytedance::bolt::config::ConfigBase> config{
      std::make_shared<bytedance::bolt::config::ConfigBase>(std::move(hiveConfig))};
  resetHiveConnector(config);

  // Generate the used ORC file.
  auto type =
      ROW({"l_orderkey",
           "l_partkey",
           "l_suppkey",
           "l_linenumber",
           "l_quantity",
           "l_extendedprice",
           "l_discount",
           "l_tax",
           "l_returnflag",
           "l_linestatus",
           "l_shipdate",
           "l_commitdate",
           "l_receiptdate",
           "l_shipinstruct",
           "l_shipmode",
           "l_comment"},
          {BIGINT(),
           BIGINT(),
           BIGINT(),
           INTEGER(),
           DOUBLE(),
           DOUBLE(),
           DOUBLE(),
           DOUBLE(),
           VARCHAR(),
           VARCHAR(),
           DOUBLE(),
           DOUBLE(),
           DOUBLE(),
           VARCHAR(),
           VARCHAR(),
           VARCHAR()});
  std::vector<VectorPtr> vectors;
  // TPC-H lineitem table has 16 columns.
  int colNum = 16;
  vectors.reserve(colNum);
  std::vector<int64_t> lOrderkeyData = {
      4636438147,
      2012485446,
      1635327427,
      8374290148,
      2972204230,
      8001568994,
      989963396,
      2142695974,
      6354246853,
      4141748419};
  vectors.emplace_back(makeFlatVector<int64_t>(lOrderkeyData));
  std::vector<int64_t> lPartkeyData = {
      263222018, 255918298, 143549509, 96877642, 201976875, 196938305, 100260625, 273511608, 112999357, 299103530};
  vectors.emplace_back(makeFlatVector<int64_t>(lPartkeyData));
  std::vector<int64_t> lSuppkeyData = {
      2102019, 13998315, 12989528, 4717643, 9976902, 12618306, 11940632, 871626, 1639379, 3423588};
  vectors.emplace_back(makeFlatVector<int64_t>(lSuppkeyData));
  std::vector<int32_t> lLinenumberData = {4, 6, 1, 5, 1, 2, 1, 5, 2, 6};
  vectors.emplace_back(makeFlatVector<int32_t>(lLinenumberData));
  std::vector<double> lQuantityData = {6.0, 1.0, 19.0, 4.0, 6.0, 12.0, 23.0, 11.0, 16.0, 19.0};
  vectors.emplace_back(makeFlatVector<double>(lQuantityData));
  std::vector<double> lExtendedpriceData = {
      30586.05, 7821.0, 1551.33, 30681.2, 1941.78, 66673.0, 6322.44, 41754.18, 8704.26, 63780.36};
  vectors.emplace_back(makeFlatVector<double>(lExtendedpriceData));
  std::vector<double> lDiscountData = {0.05, 0.06, 0.01, 0.07, 0.05, 0.06, 0.07, 0.05, 0.06, 0.07};
  vectors.emplace_back(makeFlatVector<double>(lDiscountData));
  std::vector<double> lTaxData = {0.02, 0.03, 0.01, 0.0, 0.01, 0.01, 0.03, 0.07, 0.01, 0.04};
  vectors.emplace_back(makeFlatVector<double>(lTaxData));
  std::vector<std::string> lReturnflagData = {"N", "A", "A", "R", "A", "N", "A", "A", "N", "R"};
  vectors.emplace_back(makeFlatVector<std::string>(lReturnflagData));
  std::vector<std::string> lLinestatusData = {"O", "F", "F", "F", "F", "O", "F", "F", "O", "F"};
  vectors.emplace_back(makeFlatVector<std::string>(lLinestatusData));
  std::vector<double> lShipdateNewData = {
      8953.666666666666,
      8773.666666666666,
      9034.666666666666,
      8558.666666666666,
      9072.666666666666,
      8864.666666666666,
      9004.666666666666,
      8778.666666666666,
      9013.666666666666,
      8832.666666666666};
  vectors.emplace_back(makeFlatVector<double>(lShipdateNewData));
  std::vector<double> lCommitdateNewData = {
      10447.666666666666,
      8953.666666666666,
      8325.666666666666,
      8527.666666666666,
      8438.666666666666,
      10049.666666666666,
      9036.666666666666,
      8666.666666666666,
      9519.666666666666,
      9138.666666666666};
  vectors.emplace_back(makeFlatVector<double>(lCommitdateNewData));
  std::vector<double> lReceiptdateNewData = {
      10456.666666666666,
      8979.666666666666,
      8299.666666666666,
      8474.666666666666,
      8525.666666666666,
      9996.666666666666,
      9103.666666666666,
      8726.666666666666,
      9593.666666666666,
      9178.666666666666};
  vectors.emplace_back(makeFlatVector<double>(lReceiptdateNewData));
  std::vector<std::string> lShipinstructData = {
      "COLLECT COD",
      "NONE",
      "TAKE BACK RETURN",
      "NONE",
      "TAKE BACK RETURN",
      "NONE",
      "DELIVER IN PERSON",
      "DELIVER IN PERSON",
      "TAKE BACK RETURN",
      "NONE"};
  vectors.emplace_back(makeFlatVector<std::string>(lShipinstructData));
  std::vector<std::string> lShipmodeData = {
      "FOB", "REG AIR", "MAIL", "FOB", "RAIL", "SHIP", "REG AIR", "REG AIR", "TRUCK", "AIR"};
  vectors.emplace_back(makeFlatVector<std::string>(lShipmodeData));
  std::vector<std::string> lCommentData = {
      " the furiously final foxes. quickly final p",
      "thely ironic",
      "ate furiously. even, pending pinto bean",
      "ackages af",
      "odolites. slyl",
      "ng the regular requests sleep above",
      "lets above the slyly ironic theodolites sl",
      "lyly regular excuses affi",
      "lly unusual theodolites grow slyly above",
      " the quickly ironic pains lose car"};
  vectors.emplace_back(makeFlatVector<std::string>(lCommentData));

  // Write data into an DWRF file.
  writeToFile(tmpDir_->getPath() + "/mock_lineitem.dwrf", {makeRowVector(type->names(), vectors)});

  // Find and deserialize Substrait plan json file.
  std::string subPlanPath = FilePathGenerator::getDataFilePath("q6_first_stage.json");
  std::string splitPath = FilePathGenerator::getDataFilePath("q6_first_stage_split.json");

  // Read q6_first_stage.json and resume the Substrait plan.
  ::substrait::Plan substraitPlan;
  JsonToProtoConverter::readFromFile(subPlanPath, substraitPlan);
  ::substrait::ReadRel_LocalFiles split;
  JsonToProtoConverter::readFromFile(splitPath, split);

  // Convert to Bolt PlanNode.
  auto planNode = planConverter_->toBoltPlan(substraitPlan, std::vector<::substrait::ReadRel_LocalFiles>{split});
  auto expectedResult = makeRowVector({
      makeFlatVector<double>(1, [](auto /*row*/) { return 13613.1921; }),
  });

  exec::test::AssertQueryBuilder(planNode).splits(makeSplits(planNode)).assertResults(expectedResult);
}

// TODO sync bolt and restore it
// TEST_F(Substrait2BoltPlanConversionTest, ifthenTest) {
//   std::string subPlanPath = FilePathGenerator::getDataFilePath("if_then.json");
//   std::string splitPath = FilePathGenerator::getDataFilePath("if_then_split.json");

//   ::substrait::Plan substraitPlan;
//   JsonToProtoConverter::readFromFile(subPlanPath, substraitPlan);
//   ::substrait::ReadRel_LocalFiles split;
//   JsonToProtoConverter::readFromFile(splitPath, split);

//   // Convert to Bolt PlanNode.
//   auto planNode = planConverter_->toBoltPlan(substraitPlan, std::vector<::substrait::ReadRel_LocalFiles>{split});
//   ASSERT_EQ(
//       "-- Project[1][expressions: ] -> \n  -- TableScan[0][table: hive_table, remaining filter:
//       (and(and(and(and(isnotnull(\"hd_vehicle_count\"),or(equalto(\"hd_buy_potential\",>10000),equalto(\"hd_buy_potential\",unknown))),greaterthan(\"hd_vehicle_count\",0)),if(greaterthan(\"hd_vehicle_count\",0),greaterthan(divide(cast(\"hd_dep_count\"
//       as DOUBLE),cast(\"hd_vehicle_count\" as DOUBLE)),1.2))),isnotnull(\"hd_demo_sk\"))), data columns:
//       ROW<hd_demo_sk:BIGINT,hd_buy_potential:VARCHAR,hd_dep_count:BIGINT,hd_vehicle_count:BIGINT>] -> n0_0:BIGINT,
//       n0_1:VARCHAR, n0_2:BIGINT, n0_3:BIGINT\n", planNode->toString(true, true));
// }

// TEST_F(Substrait2BoltPlanConversionTest, filterUpper) {
//   std::string subPlanPath = FilePathGenerator::getDataFilePath("filter_upper.json");
//   std::string splitPath = FilePathGenerator::getDataFilePath("filter_upper_split.json");

//   ::substrait::Plan substraitPlan;
//   JsonToProtoConverter::readFromFile(subPlanPath, substraitPlan);
//   ::substrait::ReadRel_LocalFiles split;
//   JsonToProtoConverter::readFromFile(splitPath, split);

//   // Convert to Bolt PlanNode.
//   auto planNode = planConverter_->toBoltPlan(substraitPlan, std::vector<::substrait::ReadRel_LocalFiles>{split});
//   ASSERT_EQ(
//       "-- Project[1][expressions: ] -> \n  -- TableScan[0][table: hive_table, remaining filter:
//       (and(isnotnull(\"key\"),lessthan(\"key\",3))), data columns: ROW<key:INTEGER>] -> n0_0:INTEGER\n",
//       planNode->toString(true, true));
// }

namespace {

void addFn(::substrait::Plan* plan, uint32_t anchor, const std::string& name) {
  auto* ext = plan->add_extensions()->mutable_extension_function();
  ext->set_function_anchor(anchor);
  ext->set_name(name);
}

::substrait::Expression* makeFieldRef(::substrait::Expression* expr, int32_t idx) {
  expr->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(idx);
  return expr;
}

::substrait::Rel* makeVirtualRead(
    const std::vector<std::string>& names,
    const std::vector<std::vector<int32_t>>& columns) {
  auto* rel = new ::substrait::Rel();
  auto* read = rel->mutable_read();
  auto* schema = read->mutable_base_schema();
  auto* structType = schema->mutable_struct_();
  for (const auto& name : names) {
    schema->add_names(name);
    structType->add_types()->mutable_i32()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  }
  if (!columns.empty()) {
    auto* row = read->mutable_virtual_table()->add_expressions();
    for (const auto& col : columns) {
      for (int32_t v : col) {
        row->add_fields()->mutable_literal()->set_i32(v);
      }
    }
  }
  return rel;
}

::substrait::Rel* makeJoinRel(
    ::substrait::Rel* left,
    ::substrait::Rel* right,
    ::substrait::JoinRel::JoinType joinType,
    uint32_t eqAnchor,
    int32_t leftKey,
    int32_t rightKey,
    const std::string& joinParams = "") {
  auto* rel = new ::substrait::Rel();
  auto* j = rel->mutable_join();
  j->set_allocated_left(left);
  j->set_allocated_right(right);
  j->set_type(joinType);
  auto* fn = j->mutable_expression()->mutable_scalar_function();
  fn->set_function_reference(eqAnchor);
  fn->mutable_output_type()->mutable_bool_()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  makeFieldRef(fn->add_arguments()->mutable_value(), leftKey);
  makeFieldRef(fn->add_arguments()->mutable_value(), rightKey);
  if (!joinParams.empty()) {
    google::protobuf::StringValue msg;
    msg.set_value(joinParams);
    j->mutable_advanced_extension()->add_optimization()->PackFrom(msg);
  }
  return rel;
}

::substrait::Rel* wrapEmitProject(::substrait::Rel* input, const std::vector<int32_t>& mapping) {
  auto* rel = new ::substrait::Rel();
  auto* p = rel->mutable_project();
  p->set_allocated_input(input);
  auto* emit = p->mutable_common()->mutable_emit();
  for (int32_t idx : mapping) {
    emit->add_output_mapping(idx);
  }
  return rel;
}

::substrait::Rel* wrapAddProject(
    ::substrait::Rel* input,
    uint32_t addAnchor,
    int32_t lhs,
    int32_t rhs,
    const std::vector<int32_t>& mapping) {
  auto* rel = wrapEmitProject(input, mapping);
  auto* fn = rel->mutable_project()->add_expressions()->mutable_scalar_function();
  fn->set_function_reference(addAnchor);
  fn->mutable_output_type()->mutable_i32()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  makeFieldRef(fn->add_arguments()->mutable_value(), lhs);
  makeFieldRef(fn->add_arguments()->mutable_value(), rhs);
  return rel;
}

} // namespace

TEST_F(Substrait2BoltPlanConversionTest, foldJoinPureProjections) {
  // HashJoin: postProjection + upper pure Project both fold into HashJoinNode.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* left = makeVirtualRead({"lk", "lv"}, {{1, 2, 3}, {10, 20, 30}});
    auto* right = makeVirtualRead({"rk", "rv"}, {{2, 3}, {200, 300}});
    auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
    auto* upper = wrapEmitProject(wrapEmitProject(join, {3, 1, 0}), {0, 1});
    plan.add_relations()->mutable_root()->set_allocated_input(upper);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
    ASSERT_NE(hashJoin, nullptr) << boltPlan->toString(true, true);
    ASSERT_EQ(hashJoin->outputType()->size(), 2);
    EXPECT_EQ(hashJoin->outputType()->nameOf(0), "n1_1");
    EXPECT_EQ(hashJoin->outputType()->nameOf(1), "n0_1");
    EXPECT_EQ(converter.elidedProjectCounts().at(hashJoin->id()), 2);

    auto expected = makeRowVector({makeFlatVector<int32_t>({200, 300}), makeFlatVector<int32_t>({20, 30})});
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }

  // HashJoin: zero output columns.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* left = makeVirtualRead({"lk", "lv"}, {{1, 2, 3}, {10, 20, 30}});
    auto* right = makeVirtualRead({"rk", "rv"}, {{2, 3, 2}, {200, 300, 201}});
    auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(join, {}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
    ASSERT_NE(hashJoin, nullptr) << boltPlan->toString(true, true);
    EXPECT_EQ(hashJoin->outputType()->size(), 0);
    auto result = exec::test::AssertQueryBuilder(boltPlan).copyResults(pool());
    ASSERT_NE(result, nullptr);
    EXPECT_EQ(result->size(), 3);
  }

  // MergeJoin (isSMJ=1).
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* left = makeVirtualRead({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeVirtualRead({"rk", "rv"}, {{2, 3}, {200, 300}});
    auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2, "JoinParameters:isSMJ=1\n");
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(join, {3, 1}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    ASSERT_NE(std::dynamic_pointer_cast<const core::MergeJoinNode>(boltPlan), nullptr);
    auto expected = makeRowVector({makeFlatVector<int32_t>({200}), makeFlatVector<int32_t>({20})});
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }

  // NestedLoopJoin.
  {
    ::substrait::Plan plan;
    auto* nljRel = new ::substrait::Rel();
    auto* nlj = nljRel->mutable_nested_loop_join();
    nlj->set_allocated_left(makeVirtualRead({"lk", "lv"}, {{1, 2}, {10, 20}}));
    nlj->set_allocated_right(makeVirtualRead({"rk", "rv"}, {{5}, {50}}));
    nlj->set_type(::substrait::NestedLoopJoinRel::JOIN_TYPE_INNER);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(nljRel, {3, 1}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    ASSERT_NE(std::dynamic_pointer_cast<const core::NestedLoopJoinNode>(boltPlan), nullptr);
    auto expected = makeRowVector({makeFlatVector<int32_t>({50, 50}), makeFlatVector<int32_t>({10, 20})});
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, foldSemiJoinAndGuards) {
  auto makeSemiPlan = [](const std::vector<int32_t>& mapping) {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* join = makeJoinRel(
        makeVirtualRead({"lk", "lv"}, {{1, 2}, {10, 20}}),
        makeVirtualRead({"rk"}, {{2}}),
        ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI,
        1,
        0,
        2,
        "JoinParameters:isExistenceJoin=1\n");
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(join, mapping));
    return plan;
  };

  // exists stays last -> folds; moved non-last or dropped -> keeps ProjectNode.
  {
    auto plan = makeSemiPlan({1, 2});
    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    ASSERT_NE(std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan), nullptr);
    auto expected = makeRowVector({makeFlatVector<int32_t>({10, 20}), makeFlatVector<bool>({false, true})});
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }
  for (const auto& mapping : {std::vector<int32_t>{2, 1}, std::vector<int32_t>{1}}) {
    auto plan = makeSemiPlan(mapping);
    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(converter.toBoltPlan(plan, {})), nullptr);
  }

  // Two LeftSemiProject joins produce unique exists_<id> column names.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* j1 = makeJoinRel(
        makeVirtualRead({"lk1"}, {{1, 2}}),
        makeVirtualRead({"rk1"}, {{2}}),
        ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI,
        1,
        0,
        1,
        "JoinParameters:isExistenceJoin=1\n");
    auto* j2 = makeJoinRel(
        makeVirtualRead({"lk2"}, {{1, 2}}),
        makeVirtualRead({"rk2"}, {{1}}),
        ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI,
        1,
        0,
        1,
        "JoinParameters:isExistenceJoin=1\n");
    auto* outer = makeJoinRel(j1, j2, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(outer, {0, 1, 3}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
    ASSERT_NE(hashJoin, nullptr);
    ASSERT_EQ(hashJoin->outputType()->size(), 3);
    EXPECT_NE(hashJoin->outputType()->nameOf(1), hashJoin->outputType()->nameOf(2));
    auto expected = makeRowVector({
        makeFlatVector<int32_t>({1, 2}),
        makeFlatVector<bool>({false, true}),
        makeFlatVector<bool>({true, false}),
    });
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }

  // RightSemiFilter 0 columns and duplicate output column refs keep ProjectNode.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* join = makeJoinRel(
        makeVirtualRead({"lk"}, {{1, 2}}),
        makeVirtualRead({"rk"}, {{2}}),
        ::substrait::JoinRel::JOIN_TYPE_RIGHT_SEMI,
        1,
        0,
        1);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(join, {}));
    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(converter.toBoltPlan(plan, {})), nullptr);
  }
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "equal:opt_i32_i32");
    auto* join = makeJoinRel(
        makeVirtualRead({"lk", "lv"}, {{1, 2}, {10, 20}}),
        makeVirtualRead({"rk"}, {{2}}),
        ::substrait::JoinRel::JOIN_TYPE_INNER,
        1,
        0,
        2);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(join, {1, 1}));
    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(converter.toBoltPlan(plan, {})), nullptr);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, foldProjectOverProjectAndFilterGuard) {
  // Dropping pure input field folds; dropping computed expression keeps outer ProjectNode.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "add:opt_i32_i32");
    auto* inner = wrapAddProject(makeVirtualRead({"a", "b"}, {{1, 2}, {3, 4}}), 1, 0, 1, {2, 0});
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(inner, {0}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto proj = std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan);
    ASSERT_NE(proj, nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ValuesNode>(proj->sources()[0]), nullptr);
    EXPECT_EQ(converter.elidedProjectCounts().at(proj->id()), 1);
  }
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "add:opt_i32_i32");
    auto* inner = wrapAddProject(makeVirtualRead({"a", "b"}, {{1, 2}, {3, 4}}), 1, 0, 1, {2, 0});
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(inner, {1}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto outerProj = std::dynamic_pointer_cast<const core::ProjectNode>(converter.toBoltPlan(plan, {}));
    ASSERT_NE(outerProj, nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(outerProj->sources()[0]), nullptr);
  }

  // Identity Project over FilterNode is preserved for FilterProject fusion.
  {
    ::substrait::Plan plan;
    addFn(&plan, 1, "gt:opt_i32_i32");
    auto* filterRel = new ::substrait::Rel();
    auto* f = filterRel->mutable_filter();
    f->set_allocated_input(makeVirtualRead({"a"}, {{1, 2, 3}}));
    auto* cond = f->mutable_condition()->mutable_scalar_function();
    cond->set_function_reference(1);
    cond->mutable_output_type()->mutable_bool_()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
    makeFieldRef(cond->add_arguments()->mutable_value(), 0);
    cond->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);
    plan.add_relations()->mutable_root()->set_allocated_input(wrapEmitProject(filterRel, {0}));

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto proj = std::dynamic_pointer_cast<const core::ProjectNode>(converter.toBoltPlan(plan, {}));
    ASSERT_NE(proj, nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<const core::FilterNode>(proj->sources()[0]), nullptr);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, elidedProjectMetricsStats) {
  bolt_metrics::PlanStats planStats;
  auto& joinStats = planStats["2"];
  joinStats.outputRows = 42;
  joinStats.outputVectors = 3;
  joinStats.outputBytes = 1024;
  auto opStats = std::make_unique<exec::PlanNodeStats>();
  opStats->cpuWallTiming.count = 10;
  opStats->cpuWallTiming.wallNanos = 50000;
  opStats->outputRows = 42;
  opStats->outputVectors = 3;
  opStats->outputBytes = 1024;
  joinStats.operatorStats["HashProbe"] = std::move(opStats);

  WholeStageResultIterator::populateElidedPlanStats(planStats, {{"2", 1}, {"9", 1}});
  const auto elidedId2 = WholeStageResultIterator::elidedPlanNodeId("2", 0);
  const auto elidedId9 = WholeStageResultIterator::elidedPlanNodeId("9", 0);
  auto metrics = bolt_metrics::toMetrics(planStats, {"2", elidedId2, elidedId9}, {elidedId2, elidedId9}, 0);
  ASSERT_EQ(metrics->numMetrics, 3);

  auto parsed = folly::parseJson(metrics->json);
  const auto& elidedArr = parsed["nodeStats"][elidedId2]["operatorStats"];
  ASSERT_EQ(elidedArr.size(), 1);
  const auto& elided = elidedArr[0];
  EXPECT_EQ(elided["cpuCount"].asInt(), 0);
  EXPECT_EQ(elided["wallNanos"].asInt(), 0);
  EXPECT_EQ(elided["numMemoryAllocations"].asInt(), 0);
  EXPECT_EQ(elided["inputRows"].asInt(), 42);
  EXPECT_EQ(elided["outputRows"].asInt(), 42);
  EXPECT_EQ(elided["outputVectors"].asInt(), 3);
  EXPECT_EQ(elided["outputBytes"].asInt(), 1024);

  ASSERT_EQ(parsed["omittedNodeIds"].size(), 1);
  EXPECT_EQ(parsed["omittedNodeIds"][0].asString(), elidedId9);
}

} // namespace gluten
