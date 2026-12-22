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
#include "config/BoltConfig.h"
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

void addI32Schema(
    ::substrait::ReadRel* readRel,
    const std::vector<std::string>& names,
    const std::vector<std::vector<int32_t>>& columns) {
  auto* schema = readRel->mutable_base_schema();
  auto* structType = schema->mutable_struct_();
  for (const auto& name : names) {
    schema->add_names(name);
    auto* t = structType->add_types();
    t->mutable_i32()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  }
  if (!columns.empty()) {
    auto* vt = readRel->mutable_virtual_table();
    auto* row = vt->add_expressions();
    for (const auto& col : columns) {
      for (int32_t v : col) {
        row->add_fields()->mutable_literal()->set_i32(v);
      }
    }
  }
}

void setJoinParamOpt(::substrait::extensions::AdvancedExtension* ext, const std::string& params) {
  google::protobuf::StringValue msg;
  msg.set_value(params);
  ext->add_optimization()->PackFrom(msg);
}

void addEqFunction(::substrait::Plan* plan, uint32_t anchor) {
  auto* ext = plan->add_extensions()->mutable_extension_function();
  ext->set_function_anchor(anchor);
  ext->set_name("equal:opt_i32_i32");
}

void addAddFunction(::substrait::Plan* plan, uint32_t anchor) {
  auto* ext = plan->add_extensions()->mutable_extension_function();
  ext->set_function_anchor(anchor);
  ext->set_name("add:opt_i32_i32");
}

void addGtFunction(::substrait::Plan* plan, uint32_t anchor) {
  auto* ext = plan->add_extensions()->mutable_extension_function();
  ext->set_function_anchor(anchor);
  ext->set_name("gt:opt_i32_i32");
}

::substrait::Expression* makeFieldRef(::substrait::Expression* expr, int32_t fieldIdx) {
  expr->mutable_selection()->mutable_direct_reference()->mutable_struct_field()->set_field(fieldIdx);
  return expr;
}

void setEqJoinExpr(::substrait::Expression* expr, uint32_t eqAnchor, int32_t leftIdx, int32_t rightIdx) {
  auto* fn = expr->mutable_scalar_function();
  fn->set_function_reference(eqAnchor);
  fn->mutable_output_type()->mutable_bool_()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  makeFieldRef(fn->add_arguments()->mutable_value(), leftIdx);
  makeFieldRef(fn->add_arguments()->mutable_value(), rightIdx);
}

::substrait::Rel* wrapPureEmitProject(::substrait::Rel* inputRel, const std::vector<int32_t>& mapping) {
  auto* projRel = new ::substrait::Rel();
  auto* p = projRel->mutable_project();
  p->set_allocated_input(inputRel);
  auto* emit = p->mutable_common()->mutable_emit();
  for (int32_t idx : mapping) {
    emit->add_output_mapping(idx);
  }
  return projRel;
}

::substrait::Rel* wrapBinaryAddProject(
    ::substrait::Rel* inputRel,
    uint32_t addAnchor,
    int32_t leftIdx,
    int32_t rightIdx,
    const std::vector<int32_t>& emitMapping) {
  auto* projRel = new ::substrait::Rel();
  auto* p = projRel->mutable_project();
  p->set_allocated_input(inputRel);
  auto* expr = p->add_expressions();
  auto* fn = expr->mutable_scalar_function();
  fn->set_function_reference(addAnchor);
  fn->mutable_output_type()->mutable_i32()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  makeFieldRef(fn->add_arguments()->mutable_value(), leftIdx);
  makeFieldRef(fn->add_arguments()->mutable_value(), rightIdx);
  auto* emit = p->mutable_common()->mutable_emit();
  for (int32_t idx : emitMapping) {
    emit->add_output_mapping(idx);
  }
  return projRel;
}

::substrait::Rel* makeJoinRel(
    ::substrait::Rel* leftRel,
    ::substrait::Rel* rightRel,
    ::substrait::JoinRel::JoinType joinType,
    uint32_t eqAnchor,
    int32_t leftKeyIdx,
    int32_t rightKeyIdx,
    const std::string& joinParams = "") {
  auto* rel = new ::substrait::Rel();
  auto* j = rel->mutable_join();
  j->set_allocated_left(leftRel);
  j->set_allocated_right(rightRel);
  j->set_type(joinType);
  setEqJoinExpr(j->mutable_expression(), eqAnchor, leftKeyIdx, rightKeyIdx);
  if (!joinParams.empty()) {
    setJoinParamOpt(j->mutable_advanced_extension(), joinParams);
  }
  return rel;
}

::substrait::Rel* makeReadVirtualI32(
    const std::vector<std::string>& names,
    const std::vector<std::vector<int32_t>>& columns) {
  auto* rel = new ::substrait::Rel();
  addI32Schema(rel->mutable_read(), names, columns);
  return rel;
}

} // namespace

TEST_F(Substrait2BoltPlanConversionTest, foldHashJoinPostAndUpperPureProject) {
  ::substrait::Plan plan;
  addEqFunction(&plan, 1);
  // left: (k, lv) -> cols 0, 1; right: (rk, rv) -> cols 2, 3
  auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2, 3}, {10, 20, 30}});
  auto* right = makeReadVirtualI32({"rk", "rv"}, {{2, 3}, {200, 300}});
  auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
  // Join postProjection reorders/prunes to [rv, lv, lk] (3 cols), then upper Project prunes to [rv, lv] (2 cols).
  auto* postProj = wrapPureEmitProject(join, {3, 1, 0});
  auto* upperProj = wrapPureEmitProject(postProj, {0, 1});
  plan.add_relations()->mutable_root()->set_allocated_input(upperProj);

  BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});

  auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
  ASSERT_NE(hashJoin, nullptr) << boltPlan->toString(true, true);
  ASSERT_EQ(hashJoin->outputType()->size(), 2);
  EXPECT_EQ(hashJoin->outputType()->nameOf(0), "n1_1");
  EXPECT_EQ(hashJoin->outputType()->nameOf(1), "n0_1");

  auto it = converter.elidedNodeIdsAfter().find(hashJoin->id());
  ASSERT_NE(it, converter.elidedNodeIdsAfter().end());
  EXPECT_EQ(it->second.size(), 2);

  auto expected = makeRowVector({
      makeFlatVector<int32_t>({200, 300}),
      makeFlatVector<int32_t>({20, 30}),
  });
  exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
}

TEST_F(Substrait2BoltPlanConversionTest, foldHashJoinZeroOutputColumns) {
  ::substrait::Plan plan;
  addEqFunction(&plan, 1);
  auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2, 3}, {10, 20, 30}});
  auto* right = makeReadVirtualI32({"rk", "rv"}, {{2, 3, 2}, {200, 300, 201}});
  auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
  auto* emptyProj = wrapPureEmitProject(join, {});
  plan.add_relations()->mutable_root()->set_allocated_input(emptyProj);

  BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});

  auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
  ASSERT_NE(hashJoin, nullptr) << boltPlan->toString(true, true);
  EXPECT_EQ(hashJoin->outputType()->size(), 0);

  auto result = exec::test::AssertQueryBuilder(boltPlan).copyResults(pool());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->type()->size(), 0);
  EXPECT_EQ(result->size(), 3);
}

TEST_F(Substrait2BoltPlanConversionTest, foldLeftSemiProjectAndUniqueMatchNames) {
  // Case 1: exists stays last -> folds cleanly.
  {
    ::substrait::Plan plan;
    addEqFunction(&plan, 1);
    auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeReadVirtualI32({"rk"}, {{2}});
    auto* join = makeJoinRel(
        left, right, ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI, 1, 0, 2, "JoinParameters:isExistenceJoin=1\n");
    auto* proj = wrapPureEmitProject(join, {1, 2});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto hashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
    ASSERT_NE(hashJoin, nullptr) << boltPlan->toString(true, true);
    ASSERT_EQ(hashJoin->outputType()->size(), 2);
    EXPECT_EQ(hashJoin->outputType()->childAt(1), BOOLEAN());

    auto expected = makeRowVector({
        makeFlatVector<int32_t>({10, 20}),
        makeFlatVector<bool>({false, true}),
    });
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }

  // Case 2: exists moved before another column -> must keep ProjectNode.
  {
    ::substrait::Plan plan;
    addEqFunction(&plan, 1);
    auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeReadVirtualI32({"rk"}, {{2}});
    auto* join = makeJoinRel(
        left, right, ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI, 1, 0, 2, "JoinParameters:isExistenceJoin=1\n");
    auto* proj = wrapPureEmitProject(join, {2, 1});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan), nullptr);
  }

  // Case 3: exists dropped -> must keep ProjectNode.
  {
    ::substrait::Plan plan;
    addEqFunction(&plan, 1);
    auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeReadVirtualI32({"rk"}, {{2}});
    auto* join = makeJoinRel(
        left, right, ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI, 1, 0, 2, "JoinParameters:isExistenceJoin=1\n");
    auto* proj = wrapPureEmitProject(join, {1});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan), nullptr);
  }

  // Case 4: joining two LeftSemiProject joins must produce unique exists_<id> names.
  {
    ::substrait::Plan plan;
    addEqFunction(&plan, 1);
    auto* l1 = makeReadVirtualI32({"lk1"}, {{1, 2}});
    auto* r1 = makeReadVirtualI32({"rk1"}, {{2}});
    auto* j1 =
        makeJoinRel(l1, r1, ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI, 1, 0, 1, "JoinParameters:isExistenceJoin=1\n");

    auto* l2 = makeReadVirtualI32({"lk2"}, {{1, 2}});
    auto* r2 = makeReadVirtualI32({"rk2"}, {{1}});
    auto* j2 =
        makeJoinRel(l2, r2, ::substrait::JoinRel::JOIN_TYPE_LEFT_SEMI, 1, 0, 1, "JoinParameters:isExistenceJoin=1\n");

    auto* outerJoin = makeJoinRel(j1, j2, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
    auto* proj = wrapPureEmitProject(outerJoin, {0, 1, 3});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto outerHashJoin = std::dynamic_pointer_cast<const core::HashJoinNode>(boltPlan);
    ASSERT_NE(outerHashJoin, nullptr) << boltPlan->toString(true, true);
    ASSERT_EQ(outerHashJoin->outputType()->size(), 3);
    EXPECT_NE(outerHashJoin->outputType()->nameOf(1), outerHashJoin->outputType()->nameOf(2));

    auto expected = makeRowVector({
        makeFlatVector<int32_t>({1, 2}),
        makeFlatVector<bool>({false, true}),
        makeFlatVector<bool>({true, false}),
    });
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, doNotFoldRightSemiFilterZeroColumns) {
  ::substrait::Plan plan;
  addEqFunction(&plan, 1);
  auto* left = makeReadVirtualI32({"lk"}, {{1, 2}});
  auto* right = makeReadVirtualI32({"rk"}, {{2}});
  auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_RIGHT_SEMI, 1, 0, 1);
  auto* emptyProj = wrapPureEmitProject(join, {});
  plan.add_relations()->mutable_root()->set_allocated_input(emptyProj);

  BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});
  EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan), nullptr);
}

TEST_F(Substrait2BoltPlanConversionTest, doNotFoldDuplicateColumns) {
  ::substrait::Plan plan;
  addEqFunction(&plan, 1);
  auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
  auto* right = makeReadVirtualI32({"rk"}, {{2}});
  auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
  auto* dupProj = wrapPureEmitProject(join, {1, 1});
  plan.add_relations()->mutable_root()->set_allocated_input(dupProj);

  BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});
  EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan), nullptr);
}

TEST_F(Substrait2BoltPlanConversionTest, foldProjectOverProjectRespectsComputedDrop) {
  // Dropping pure input field -> folds.
  {
    ::substrait::Plan plan;
    addAddFunction(&plan, 1);
    auto* scan = makeReadVirtualI32({"a", "b"}, {{1, 2}, {3, 4}});
    // inner emits [a + b, a]
    auto* inner = wrapBinaryAddProject(scan, 1, 0, 1, {2, 0});
    // outer keeps only [a + b], dropping pure input field 'a'.
    auto* outer = wrapPureEmitProject(inner, {0});
    plan.add_relations()->mutable_root()->set_allocated_input(outer);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto proj = std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan);
    ASSERT_NE(proj, nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ValuesNode>(proj->sources()[0]), nullptr);
    ASSERT_EQ(proj->outputType()->size(), 1);
    EXPECT_EQ(converter.elidedNodeIdsAfter().at(proj->id()).size(), 1);
  }

  // Dropping computed expression -> does NOT fold.
  {
    ::substrait::Plan plan;
    addAddFunction(&plan, 1);
    auto* scan = makeReadVirtualI32({"a", "b"}, {{1, 2}, {3, 4}});
    // inner emits [a + b, a]
    auto* inner = wrapBinaryAddProject(scan, 1, 0, 1, {2, 0});
    // outer keeps only [a], dropping computed 'a + b'.
    auto* outer = wrapPureEmitProject(inner, {1});
    plan.add_relations()->mutable_root()->set_allocated_input(outer);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto outerProj = std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan);
    ASSERT_NE(outerProj, nullptr);
    EXPECT_NE(std::dynamic_pointer_cast<const core::ProjectNode>(outerProj->sources()[0]), nullptr);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, doNotFoldIdentityProjectOverFilter) {
  ::substrait::Plan plan;
  addGtFunction(&plan, 1);
  auto* scan = makeReadVirtualI32({"a"}, {{1, 2, 3}});
  auto* filterRel = new ::substrait::Rel();
  auto* f = filterRel->mutable_filter();
  f->set_allocated_input(scan);
  auto* cond = f->mutable_condition()->mutable_scalar_function();
  cond->set_function_reference(1);
  cond->mutable_output_type()->mutable_bool_()->set_nullability(::substrait::Type::NULLABILITY_NULLABLE);
  makeFieldRef(cond->add_arguments()->mutable_value(), 0);
  cond->add_arguments()->mutable_value()->mutable_literal()->set_i32(1);

  auto* identityProj = wrapPureEmitProject(filterRel, {0});
  plan.add_relations()->mutable_root()->set_allocated_input(identityProj);

  BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});
  auto proj = std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan);
  ASSERT_NE(proj, nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<const core::FilterNode>(proj->sources()[0]), nullptr);
}

TEST_F(Substrait2BoltPlanConversionTest, foldMergeJoinAndNestedLoopJoin) {
  // MergeJoinNode (isSMJ=1).
  {
    ::substrait::Plan plan;
    addEqFunction(&plan, 1);
    auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeReadVirtualI32({"rk", "rv"}, {{2, 3}, {200, 300}});
    auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2, "JoinParameters:isSMJ=1\n");
    auto* proj = wrapPureEmitProject(join, {3, 1});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto mergeJoin = std::dynamic_pointer_cast<const core::MergeJoinNode>(boltPlan);
    ASSERT_NE(mergeJoin, nullptr) << boltPlan->toString(true, true);
    ASSERT_EQ(mergeJoin->outputType()->size(), 2);
    auto expected = makeRowVector({
        makeFlatVector<int32_t>({200}),
        makeFlatVector<int32_t>({20}),
    });
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }

  // NestedLoopJoinNode.
  {
    ::substrait::Plan plan;
    auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
    auto* right = makeReadVirtualI32({"rk", "rv"}, {{5}, {50}});
    auto* nljRel = new ::substrait::Rel();
    auto* nlj = nljRel->mutable_nested_loop_join();
    nlj->set_allocated_left(left);
    nlj->set_allocated_right(right);
    nlj->set_type(::substrait::NestedLoopJoinRel::JOIN_TYPE_INNER);
    auto* proj = wrapPureEmitProject(nljRel, {3, 1});
    plan.add_relations()->mutable_root()->set_allocated_input(proj);

    BoltPlanConverter converter({}, pool(), boltCfg_.get(), std::nullopt, std::nullopt, true);
    auto boltPlan = converter.toBoltPlan(plan, {});
    auto nljNode = std::dynamic_pointer_cast<const core::NestedLoopJoinNode>(boltPlan);
    ASSERT_NE(nljNode, nullptr) << boltPlan->toString(true, true);
    ASSERT_EQ(nljNode->outputType()->size(), 2);
    auto expected = makeRowVector({
        makeFlatVector<int32_t>({50, 50}),
        makeFlatVector<int32_t>({10, 20}),
    });
    exec::test::AssertQueryBuilder(boltPlan).assertResults(expected);
  }
}

TEST_F(Substrait2BoltPlanConversionTest, eliminateRedundantProjectConfigToggle) {
  ::substrait::Plan plan;
  addEqFunction(&plan, 1);
  auto* left = makeReadVirtualI32({"lk", "lv"}, {{1, 2}, {10, 20}});
  auto* right = makeReadVirtualI32({"rk", "rv"}, {{2}, {200}});
  auto* join = makeJoinRel(left, right, ::substrait::JoinRel::JOIN_TYPE_INNER, 1, 0, 2);
  auto* postProj = wrapPureEmitProject(join, {3, 1});
  plan.add_relations()->mutable_root()->set_allocated_input(postProj);

  auto disabledCfg = std::make_shared<bytedance::bolt::config::ConfigBase>(
      std::unordered_map<std::string, std::string>{{kEliminateRedundantProject, "false"}});
  BoltPlanConverter converter({}, pool(), disabledCfg.get(), std::nullopt, std::nullopt, true);
  auto boltPlan = converter.toBoltPlan(plan, {});

  auto proj = std::dynamic_pointer_cast<const core::ProjectNode>(boltPlan);
  ASSERT_NE(proj, nullptr);
  EXPECT_NE(std::dynamic_pointer_cast<const core::HashJoinNode>(proj->sources()[0]), nullptr);
  EXPECT_TRUE(converter.elidedNodeIdsAfter().empty());
}

TEST_F(Substrait2BoltPlanConversionTest, elidedMetricsMirrorOutputWithZeroCost) {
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

  std::vector<core::PlanNodeId> orderedIds{"2", "elided_0"};
  std::unordered_set<core::PlanNodeId> omittedIds{"elided_0"};
  std::unordered_map<core::PlanNodeId, core::PlanNodeId> elidedSource{{"elided_0", "2"}};

  auto metrics = bolt_metrics::toMetrics(planStats, orderedIds, omittedIds, 0, elidedSource);
  ASSERT_EQ(metrics->numMetrics, 2);
  auto parsed = folly::parseJson(metrics->json);
  const auto& elidedArr = parsed["nodeStats"]["elided_0"]["operatorStats"];
  ASSERT_EQ(elidedArr.size(), 1);
  const auto& elided = elidedArr[0];
  EXPECT_EQ(elided["cpuCount"].asInt(), 0);
  EXPECT_EQ(elided["wallNanos"].asInt(), 0);
  EXPECT_EQ(elided["numMemoryAllocations"].asInt(), 0);
  EXPECT_EQ(elided["inputRows"].asInt(), 42);
  EXPECT_EQ(elided["outputRows"].asInt(), 42);
  EXPECT_EQ(elided["outputVectors"].asInt(), 3);
  EXPECT_EQ(elided["outputBytes"].asInt(), 1024);
}

} // namespace gluten
