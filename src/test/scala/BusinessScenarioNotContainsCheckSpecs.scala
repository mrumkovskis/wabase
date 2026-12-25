package org.wabase

import org.wabase.client.WabaseHttpClient

class BusinessScenarioNotContainsCheckSpecs extends BusinessScenariosBaseSpecs() {
  override def beforeAll() = ()
  override def afterAll() = ()
  override def initHttpClient: WabaseHttpClient = null

  private def check(response: Any, expected: Any, fullCompare: Boolean = true) =
    assertResponse(response, expected, "[ROOT]", fullCompare)

  private def failMsg(response: Any, expected: Any, fullCompare: Boolean = true): String =
    intercept[RuntimeException] { check(response, expected, fullCompare) }.getMessage

  it should "reject a listed element and allow an array that has none" in {
    check(List("guest", "admin"), Map("not_contains()" -> List("owner"))) shouldBe Map.empty
    check(List("a", "b", "a"), Map("not_contains()" -> List("c", "d"))) shouldBe Map.empty
    check(Nil, Map("not_contains()" -> List("a"))) shouldBe Map.empty
    check(Nil, Map("not_contains()" -> Nil)) shouldBe Map.empty
    check(List("a"), Map("not_contains()" -> Nil)) shouldBe Map.empty
    check(List("a", "b"), Map("not_contains()" -> List(null))) shouldBe Map.empty
    check(java.util.Arrays.asList("b", "a"), Map("not_contains()" -> List("c"))) shouldBe Map.empty
    check(Array("b", "a"), Map("not_contains()" -> List("c"))) shouldBe Map.empty
    check(List("b", "a"), Map("not_contains( )" -> List("c"))) shouldBe Map.empty
    failMsg(List("guest", "owner"), Map("not_contains()" -> List("owner"))) shouldBe
      "[ROOT]: Array should not contain owner. Found: owner"
    failMsg(List("a", null, "b"), Map("not_contains()" -> List(null))) shouldBe
      "[ROOT]: Array should not contain null. Found: null"
  }

  it should "check not_contains() at field and list-element level" in {
    check(
      Map("roles" -> List("guest", "admin"), "blocked" -> List("owner")),
      Map(
        "roles" -> Map("not_contains()" -> List("owner")),
        "blocked" -> Map("contains()" -> List("owner")),
      ),
    ) shouldBe Map.empty
    check(
      List(List("b", "a"), "x"),
      List(Map("not_contains()" -> List("c")), "x"),
    ) shouldBe Map.empty
    failMsg(
      Map("roles" -> List("guest", "admin")),
      Map("roles" -> Map("not_contains()" -> List("admin"))),
    ) shouldBe "[ROOT]/roles: Array should not contain admin. Found: admin"
  }

  it should "match object elements and keep full_compare for their fields" in {
    check(
      List(Map("code" -> "p1", "name" -> "John", "surname" -> "Doe")),
      Map("not_contains()" -> List(Map("code" -> "p1"))),
    ) shouldBe Map.empty
    failMsg(
      List(Map("code" -> "p1", "name" -> "John", "surname" -> "Doe")),
      Map("not_contains()" -> List(Map("code" -> "p1"))),
      fullCompare = false,
    ) should include ("Array should not contain")
    check(
      List(Map("code" -> "p1", "name" -> "John")),
      Map("not_contains()" -> List(Map("code" -> "p2"))),
      fullCompare = false,
    ) shouldBe Map.empty
    failMsg(
      List(Map("email" -> "nora@example.com"), Map("email" -> "rita@example.com")),
      Map("not_contains()" -> List(Map("email" -> "rita@example.com"))),
      fullCompare = false,
    ) shouldBe "[ROOT]: Array should not contain Map(email -> rita@example.com). Found: Map(email -> rita@example.com)"
  }

  it should "treat not_null() and size() as listed elements" in {
    check(List(null), Map("not_contains()" -> List("not_null()"))) shouldBe Map.empty
    failMsg(List(null, 1), Map("not_contains()" -> List("not_null()"))) shouldBe
      "[ROOT]: Array should not contain not_null(). Found: 1"
    check(List(List(1), Nil), Map("not_contains()" -> List("size(2)"))) shouldBe Map.empty
    failMsg(List(List(1, 2), "x"), Map("not_contains()" -> List("size(2)"))) should include
      ("Array should not contain size(2)")
  }

  it should "capture the whole array when no listed element matches" in {
    check(
      List("b", "a", "c"),
      Map("-> excluded = not_contains()" -> List("owner")),
    ) shouldBe Map("excluded" -> List("b", "a", "c"))
    check(
      List("b", "a"),
      Map("  -> excluded = not_contains()  " -> List("c")),
    ) shouldBe Map("excluded" -> List("b", "a"))
    failMsg(
      List("b", "a"),
      Map("-> excluded = not_contains()" -> List("a")),
    ) should include ("Array should not contain a")
  }

  it should "fail when the value is not an array or the expectation is not a list" in {
    failMsg("x", Map("not_contains()" -> List("x"))) shouldBe
      "[ROOT]: Element x should be an array to match not_contains()"
    failMsg(null, Map("not_contains()" -> Nil)) shouldBe
      "[ROOT]: Element null should be an array to match not_contains()"
    failMsg(1, Map("not_contains()" -> List(1))) shouldBe
      "[ROOT]: Element 1 should be an array to match not_contains()"
    failMsg(Map("a" -> 1), Map("not_contains()" -> List("a")), fullCompare = false) shouldBe
      "[ROOT]: Object should contain key: not_contains()"
    failMsg(List(1), Map("not_contains()" -> 1)) shouldBe
      "[ROOT]: not_contains() value 1 should be a list"
    failMsg(List(1), Map("not_contains()" -> null)) shouldBe
      "[ROOT]: not_contains() value null should be a list"
  }

  it should "keep exact list compare for an object field named not_contains()" in {
    failMsg(
      Map("not_contains()" -> List("admin", "guest", "owner")),
      Map("not_contains()" -> List("admin", "guest")),
    ) shouldBe "[ROOT]/not_contains(): List size 3 should be equal to 2"
    check(
      Map("not_contains()" -> List("admin", "guest")),
      Map("not_contains()" -> List("admin", "guest")),
    ) shouldBe Map.empty
  }
}
