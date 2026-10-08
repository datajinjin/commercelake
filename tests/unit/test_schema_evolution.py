"""Scenario 4: schema evolution planning."""
from spark.common.schema_evolution import plan_schema_evolution
from spark.common.table_specs import TABLE_SPECS

ORDERS = TABLE_SPECS["orders"].column_names


def test_new_column_on_normal_table_is_added():
    plan = plan_schema_evolution(ORDERS, [], ORDERS + ["coupon_code"], restricted=False)
    assert plan.add == ["coupon_code"] and not plan.quarantine


def test_already_evolved_column_not_added_twice():
    plan = plan_schema_evolution(ORDERS, ["coupon_code"], ORDERS + ["coupon_code"], restricted=False)
    assert plan.add == []


def test_new_column_on_pii_table_is_quarantined():
    cust = TABLE_SPECS["customers"].column_names
    plan = plan_schema_evolution(cust, [], cust + ["birth_year"], restricted=True)
    assert plan.add == [] and plan.quarantine == ["birth_year"]


def test_unsafe_identifier_rejected():
    plan = plan_schema_evolution(ORDERS, [], ORDERS + ["x; DROP TABLE y", "Bad-Name"], restricted=False)
    assert plan.add == [] and sorted(plan.rejected) == ["Bad-Name", "x; DROP TABLE y"]


def test_columns_are_never_dropped_only_reported():
    plan = plan_schema_evolution(ORDERS, [], [c for c in ORDERS if c != "currency"], restricted=False)
    assert plan.missing == ["currency"] and plan.add == []


def test_restricted_flags():
    assert TABLE_SPECS["customers"].pii_restricted and TABLE_SPECS["payments"].pii_restricted
    assert not TABLE_SPECS["orders"].pii_restricted
