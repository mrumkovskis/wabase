package org.wabase

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class BusinessScenarioFilterSpecs extends AnyFlatSpec with Matchers {
  private val includeAll = ".+".r
  private val excludePg = Some(".*-pg".r)

  it should "skip a scenario whose name matches exclude" in {
    BusinessScenariosBaseSpecs.scenarioSelected("date-time-types", includeAll, excludePg) shouldBe true
    BusinessScenariosBaseSpecs.scenarioSelected("date-time-types-pg", includeAll, excludePg) shouldBe false
    BusinessScenariosBaseSpecs.scenarioSelected("api", includeAll, None) shouldBe true
  }

  it should "still require the test-only pattern" in {
    val include = "api|hello".r
    BusinessScenariosBaseSpecs.scenarioSelected("auth", include, excludePg) shouldBe false
    BusinessScenariosBaseSpecs.scenarioSelected("api", include, excludePg) shouldBe true
    BusinessScenariosBaseSpecs.scenarioSelected("hello-pg", include, excludePg) shouldBe false
  }
}
