import json
from collections.abc import Sequence
from operator import attrgetter

import pytest

from dbtmetabase.manifest import Column, Group, Manifest, Model
from tests._mocks import FIXTURES_PATH, MockManifest


def test_v11_disabled():
    manifest = MockManifest(FIXTURES_PATH / "manifest-v11-disabled.json")
    manifest.read_models()

    orders_mod = manifest.find_model("orders")
    assert orders_mod is None

    customer_id_col = manifest.find_column("customers", "customer_id")
    assert customer_id_col is not None
    assert customer_id_col.fk_target_table is None
    assert customer_id_col.fk_target_field is None


def test_cross_schema_foreign_key_constraint():
    manifest = MockManifest(FIXTURES_PATH / "manifest-cross-schema-fk.json")
    manifest.read_models()

    # `orders` lives in `public` but its foreign key targets `stg_customers`, which
    # lives in `staging`. The FK target must use the target model's schema, not the
    # referencing model's schema.
    customer_id_col = manifest.find_column("orders", "customer_id")
    assert customer_id_col is not None
    assert customer_id_col.semantic_type == "type/FK"
    assert customer_id_col.fk_target_table == "staging.stg_customers"
    assert customer_id_col.fk_target_field == "customer_id"


def test_cross_schema_foreign_key_constraint_with_alias():
    manifest = MockManifest(FIXTURES_PATH / "manifest-cross-schema-fk.json")
    manifest.read_models()

    supplier_id_col = manifest.find_column("orders", "supplier_id")
    assert supplier_id_col is not None
    assert supplier_id_col.semantic_type == "type/FK"
    assert supplier_id_col.fk_target_table == "staging.suppliers"
    assert supplier_id_col.fk_target_field == "supplier_id"


def test_relationships_depends_on_order(tmp_path):
    # dbt v2 lists the tested model first in depends_on.nodes; dbt-core lists it last.
    manifest = json.loads((FIXTURES_PATH / "manifest-v12.json").read_text())
    for node in manifest["nodes"].values():
        if node.get("test_metadata", {}).get("name") == "relationships":
            node["depends_on"]["nodes"].reverse()
    reversed_path = tmp_path / "manifest.json"
    reversed_path.write_text(json.dumps(manifest))

    def relationships(path):
        return {
            (model.name, column.name): (
                column.semantic_type,
                column.fk_target_table,
                column.fk_target_field,
            )
            for model in Manifest(path).read_models()
            for column in model.columns
        }

    expected = relationships(FIXTURES_PATH / "manifest-v12.json")
    assert expected[("orders", "customer_id")] == (
        "type/FK",
        "public.customers",
        "customer_id",
    )
    assert relationships(reversed_path) == expected


@pytest.mark.parametrize("quoted", ['"{}"', "`{}`", "[{}]"])
def test_relationships_quoted_column(tmp_path, quoted):
    # dbt quotes `column_name` of tests on columns that have `quote: true`.
    manifest = json.loads((FIXTURES_PATH / "manifest-v12.json").read_text())
    for node in manifest["nodes"].values():
        if node.get("test_metadata", {}).get("name") == "relationships":
            node["column_name"] = quoted.format(node["column_name"])
            kwargs = node["test_metadata"]["kwargs"]
            kwargs["field"] = quoted.format(kwargs["field"])
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    models = {model.name: model for model in Manifest(path).read_models()}
    column = next(c for c in models["stg_orders"].columns if c.name == "sku_id")

    assert column.semantic_type == "type/FK"
    assert column.fk_target_table == "inventory.skus"
    assert column.fk_target_field == "sku_id"


def test_relationships_on_source(tmp_path):
    # Turn the test on `stg_orders.sku_id` into a test on the source `skus.sku_id`
    # pointing at `stg_orders`: dbt-core sets no `attached_node` for those.
    manifest = json.loads((FIXTURES_PATH / "manifest-v12.json").read_text())
    for node in manifest["nodes"].values():
        if node.get("test_metadata", {}).get("name") == "relationships":
            if node["column_name"] == "sku_id":
                node.update(attached_node=None, file_key_name="sources.inventory")
    source = manifest["sources"]["source.sandbox.inventory.skus"]
    source["columns"] = {"sku_id": {"name": "sku_id"}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    models = {model.name: model for model in Manifest(path).read_models()}
    source_column = models["skus"].columns[0]
    model_column = next(c for c in models["stg_orders"].columns if c.name == "sku_id")

    assert source_column.fk_target_table == "public.stg_orders"
    assert source_column.fk_target_field == "sku_id"
    assert model_column.fk_target_table is None


def test_relationships_to_disabled_source(tmp_path):
    # dbt keeps a disabled source in `sources` of the test, but not in `depends_on`.
    manifest = json.loads((FIXTURES_PATH / "manifest-v12.json").read_text())
    for node in manifest["nodes"].values():
        if node.get("test_metadata", {}).get("name") == "relationships":
            if node["column_name"] == "sku_id":
                node["sources"] = [["inventory", "disabled"], ["inventory", "skus"]]
                node["refs"] = []
                node["depends_on"]["nodes"] = ["source.sandbox.inventory.skus"]
                node.update(attached_node=None, file_key_name="sources.inventory")
    source = manifest["sources"]["source.sandbox.inventory.skus"]
    source["columns"] = {"sku_id": {"name": "sku_id"}}
    path = tmp_path / "manifest.json"
    path.write_text(json.dumps(manifest))

    models = {model.name: model for model in Manifest(path).read_models()}

    assert models["skus"].columns[0].fk_target_table is None


def test_relationships_versioned_models():
    # Unique IDs of versioned models end in the version, not the model name.
    manifest = MockManifest(FIXTURES_PATH / "manifest-versioned.json")
    manifest.read_models()

    # Versioned target
    customer_id_col = manifest.find_column("orders", "customer_id")
    assert customer_id_col is not None
    assert customer_id_col.semantic_type == "type/FK"
    assert customer_id_col.fk_target_table == "public.customers_v2"
    assert customer_id_col.fk_target_field == "customer_id"

    # Versioned tested model
    region_id_col = manifest.find_column("customers", "region_id")
    assert region_id_col is not None
    assert region_id_col.semantic_type == "type/FK"
    assert region_id_col.fk_target_table == "public.regions"
    assert region_id_col.fk_target_field == "region_id"


def test_relationships_versioned_self_reference():
    manifest = MockManifest(FIXTURES_PATH / "manifest-versioned.json")
    manifest.read_models()

    # Pinned to a disabled version of the same model
    manager_id_col = manifest.find_column("staff", "manager_id")
    assert manager_id_col is not None
    assert manager_id_col.semantic_type is None
    assert manager_id_col.fk_target_table is None
    assert manager_id_col.fk_target_field is None

    # Not pinned while the latest version of the same model is disabled
    manager_id_col = manifest.find_column("contractors", "manager_id")
    assert manager_id_col is not None
    assert manager_id_col.semantic_type is None
    assert manager_id_col.fk_target_table is None
    assert manager_id_col.fk_target_field is None

    # Pinned to the tested version itself
    mentor_id_col = manifest.find_column("staff", "mentor_id")
    assert mentor_id_col is not None
    assert mentor_id_col.semantic_type == "type/FK"
    assert mentor_id_col.fk_target_table == "public.staff_v2"
    assert mentor_id_col.fk_target_field == "employee_id"


def test_v12():
    models = Manifest(FIXTURES_PATH / "manifest-v12.json").read_models()
    _assert_models_equal(
        models,
        [
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="payments",
                alias="transactions",
                description="This table has basic information about payments",
                unique_id="model.sandbox.payments",
                columns=[
                    Column(
                        name="payment_id",
                        description="This is a unique identifier for a payment",
                        semantic_type="type/PK",
                    ),
                    Column(
                        name="payment_method",
                        description="",
                    ),
                    Column(
                        name="order_id",
                        description="Foreign key to the orders table",
                        semantic_type="type/FK",
                        fk_target_table="public.orders",
                        fk_target_field="order_id",
                    ),
                    Column(
                        name="amount",
                        description="",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="customers",
                alias="customers",
                description="This table has basic information about a customer, as well as some derived facts based on a customer's orders",
                display_name="clients",
                unique_id="model.sandbox.customers",
                columns=[
                    Column(
                        name="customer_id",
                        description="This is a unique identifier for a customer",
                    ),
                    Column(
                        name="first_name",
                        description="Customer's first name. PII.",
                    ),
                    Column(
                        name="last_name",
                        description="Customer's last name. PII.",
                    ),
                    Column(
                        name="first_order",
                        description="Date (UTC) of a customer's first order",
                    ),
                    Column(
                        name="most_recent_order",
                        description="Date (UTC) of a customer's most recent order",
                    ),
                    Column(
                        name="number_of_orders",
                        description="Count of the number of orders a customer has placed",
                        display_name="order_count",
                    ),
                    Column(
                        name="customer_lifetime_value",
                        description="Total value (AUD) of a customer's orders",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="orders",
                alias="orders",
                description="This table has basic information about orders, as well as some derived facts based on payments",
                points_of_interest="Basic information only",
                caveats="Some facts are derived from payments",
                unique_id="model.sandbox.orders",
                columns=[
                    Column(
                        name="order_id",
                        description="This is a unique identifier for an order",
                        semantic_type="type/PK",
                    ),
                    Column(
                        name="customer_id",
                        description="Foreign key to the customers table",
                        semantic_type="type/FK",
                        fk_target_table="public.customers",
                        fk_target_field="customer_id",
                    ),
                    Column(
                        name="order_date",
                        description="Date (UTC) that the order was placed",
                    ),
                    Column(
                        name="status",
                        description="",
                    ),
                    Column(
                        name="amount",
                        description="Total amount (AUD) of the order",
                    ),
                    Column(
                        name="credit_card_amount",
                        description="Amount of the order (AUD) paid for by credit card",
                    ),
                    Column(
                        name="coupon_amount",
                        description="Amount of the order (AUD) paid for by coupon",
                    ),
                    Column(
                        name="bank_transfer_amount",
                        description="Amount of the order (AUD) paid for by bank transfer",
                    ),
                    Column(
                        name="gift_card_amount",
                        description="Amount of the order (AUD) paid for by gift card",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="stg_customers",
                alias="stg_customers",
                description="",
                unique_id="model.sandbox.stg_customers",
                visibility_type="hidden",
                columns=[
                    Column(
                        name="customer_id",
                        description="",
                    ),
                    Column(
                        name="first_name",
                        description="",
                    ),
                    Column(
                        name="last_name",
                        description="",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="stg_payments",
                alias="stg_payments",
                description="",
                unique_id="model.sandbox.stg_payments",
                columns=[
                    Column(
                        name="payment_id",
                        description="",
                    ),
                    Column(
                        name="payment_method",
                        description="",
                    ),
                    Column(
                        name="order_id",
                        description="",
                    ),
                    Column(
                        name="amount",
                        description="",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="stg_orders",
                alias="stg_orders",
                description="",
                unique_id="model.sandbox.stg_orders",
                columns=[
                    Column(
                        name="order_id",
                        description="",
                    ),
                    Column(
                        name="status",
                        description="",
                    ),
                    Column(
                        name="order_date",
                        description="",
                    ),
                    Column(
                        name="customer_id",
                        description="",
                    ),
                    Column(
                        name="sku_id",
                        description="",
                        semantic_type="type/FK",
                        fk_target_table="inventory.skus",
                        fk_target_field="sku_id",
                    ),
                ],
            ),
            Model(
                database="dbtmetabase",
                schema="inventory",
                group=Group.sources,
                name="skus",
                alias="skus",
                description="",
                unique_id="source.sandbox.inventory.skus",
                source="inventory",
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="raw_customers",
                alias="raw_customers",
                description="",
                unique_id="seed.sandbox.raw_customers",
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="raw_orders",
                alias="raw_orders",
                description="",
                unique_id="seed.sandbox.raw_orders",
            ),
            Model(
                database="dbtmetabase",
                schema="public",
                group=Group.nodes,
                name="raw_payments",
                alias="raw_payments",
                description="",
                unique_id="seed.sandbox.raw_payments",
            ),
        ],
    )


def test_v2():
    models = Manifest(FIXTURES_PATH / "manifest-v2.json").read_models()
    _assert_models_equal(
        models,
        [
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="orders",
                alias="orders",
                description="Basic and derived order information from payments",
                unique_id="model.jaffle_shop.orders",
                columns=[
                    Column(
                        name="order_id",
                        description="This is a unique identifier for an order",
                    ),
                    Column(
                        name="customer_id",
                        description="Foreign key to the customers table",
                        semantic_type="type/FK",
                        fk_target_table="public.customers",
                        fk_target_field="customer_id",
                    ),
                    Column(
                        name="order_date",
                        description="Date (UTC) that the order was placed",
                    ),
                    Column(
                        name="status",
                        description="Order status: placed, shipped, completed, return_pending, or returned.",
                    ),
                    Column(
                        name="amount",
                        description="Total amount (AUD) of the order",
                    ),
                    Column(
                        name="credit_card_amount",
                        description="Amount of the order (AUD) paid for by credit card",
                    ),
                    Column(
                        name="coupon_amount",
                        description="Amount of the order (AUD) paid for by coupon",
                    ),
                    Column(
                        name="bank_transfer_amount",
                        description="Amount of the order (AUD) paid for by bank transfer",
                    ),
                    Column(
                        name="gift_card_amount",
                        description="Amount of the order (AUD) paid for by gift card",
                    ),
                ],
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="customers",
                alias="customers",
                description="This table has basic information about a customer, as well as some derived facts based on a customer's orders",
                unique_id="model.jaffle_shop.customers",
                columns=[
                    Column(
                        name="customer_id",
                        description="This is a unique identifier for a customer",
                        semantic_type=None,  # This is a PK field, should not be detected as FK
                    ),
                    Column(
                        name="first_name",
                        description="Customer's first name. PII.",
                    ),
                    Column(
                        name="last_name",
                        description="Customer's last name. PII.",
                    ),
                    Column(
                        name="first_order",
                        description="Date (UTC) of a customer's first order",
                    ),
                    Column(
                        name="most_recent_order",
                        description="Date (UTC) of a customer's most recent order",
                    ),
                    Column(
                        name="number_of_orders",
                        description="Count of the number of orders a customer has placed",
                    ),
                    Column(
                        name="customer_lifetime_value",
                        description="Total value (AUD) of a customer's orders",
                    ),
                ],
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="stg_orders",
                alias="stg_orders",
                description="",
                unique_id="model.jaffle_shop.stg_orders",
                columns=[
                    Column(
                        name="order_id",
                        description="",
                    ),
                    Column(
                        name="status",
                        description="",
                    ),
                ],
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="stg_payments",
                alias="stg_payments",
                description="",
                unique_id="model.jaffle_shop.stg_payments",
                columns=[
                    Column(
                        name="payment_id",
                        description="",
                    ),
                    Column(
                        name="payment_method",
                        description="",
                    ),
                ],
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="stg_customers",
                alias="stg_customers",
                description="",
                unique_id="model.jaffle_shop.stg_customers",
                tags=[],
                columns=[
                    Column(
                        name="customer_id",
                        description="",
                    )
                ],
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="raw_customers",
                alias="raw_customers",
                description="",
                unique_id="seed.jaffle_shop.raw_customers",
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="raw_payments",
                alias="raw_payments",
                description="",
                unique_id="seed.jaffle_shop.raw_payments",
            ),
            Model(
                database="test",
                schema="public",
                group=Group.nodes,
                name="raw_orders",
                alias="raw_orders",
                description="",
                unique_id="seed.jaffle_shop.raw_orders",
            ),
        ],
    )


def test_read_models_includes_seed_and_snapshot():
    models = Manifest(FIXTURES_PATH / "manifest-resources.json").read_models()

    assert [(model.unique_id, model.ref) for model in models] == [
        ("model.sandbox.orders", "ref('orders')"),
        ("seed.sandbox.countries", "ref('countries')"),
        ("snapshot.sandbox.customers_snapshot", "ref('customers_snapshot')"),
    ]


@pytest.mark.parametrize(
    ("constraint_to", "expected_table"),
    [
        ("ref('orders')", "public.orders"),
        ("ref('orders', version=2)", "public.orders"),
        ('ref("orders")', "public.orders"),
        ("ref('package', 'orders')", "public.orders"),
        ("ref( 'orders' )", "public.orders"),
        ('"project"."public"."orders"', "public.orders"),
        ('"public"."orders"', "public.orders"),
        ("`project`.`public`.`orders`", "public.orders"),
        ("`public`.`orders`", "public.orders"),
        ("project.public.orders", "public.orders"),
        ("public.orders", "public.orders"),
    ],
)
def test_set_column_relationship_parses_constraint_to_formats(
    constraint_to: str, expected_table: str
):
    manifest = Manifest(FIXTURES_PATH / "manifest-v12.json")
    column = Column(name="order_id")
    manifest_column = {
        "name": "order_id",
        "constraints": [
            {
                "type": "foreign_key",
                "to": constraint_to,
                "to_columns": ["id"],
            }
        ],
    }

    manifest._set_column_relationship(
        manifest_column=manifest_column,
        column=column,
        schema="public",
        relationship=None,
    )

    assert column.semantic_type == "type/FK"
    assert column.fk_target_table == expected_table
    assert column.fk_target_field == "id"


def _assert_models_equal(
    first: Sequence[Model],
    second: Sequence[Model],
):
    assert len(first) == len(second), "mismatched model count"

    first = sorted(first, key=attrgetter("name"))
    second = sorted(second, key=attrgetter("name"))

    for i, first_model in enumerate(first):
        second_model = second[i]
        assert first_model.name == second_model.name, "wrong model"
        assert len(first_model.columns) == len(second_model.columns), (
            f"mismatched column count in {first_model.name}"
        )
        for j, first_column in enumerate(first_model.columns):
            second_column = second_model.columns[j]
            assert first_column.name == second_column.name, (
                f"wrong column in model {first_model.name}"
            )
            assert first_column == second_column, (
                f"mismatched column {first_model.name}.{first_column.name}"
            )
        assert first_model == second_model, f"mismatched model {first_model.name}"

    assert first == second
