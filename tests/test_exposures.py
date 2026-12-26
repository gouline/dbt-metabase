from operator import itemgetter
from pathlib import Path
from typing import cast

import pytest
import requests
import yaml

from dbtmetabase._exposures import (
    _build_model_refs,
    _Context,
    _Exposure,
    _format_native_query,
)
from dbtmetabase.format import safe_identifier
from dbtmetabase.manifest import Group, Manifest, Model
from tests._mocks import FIXTURES_PATH, TMP_PATH, MockDbtMetabase, MockMetabase


def _assert_exposures(expected_path: Path, actual_path: Path):
    with open(expected_path, encoding="utf-8") as f:
        expected = yaml.safe_load(f)
    with open(actual_path, encoding="utf-8") as f:
        actual = yaml.safe_load(f)

    assert actual["exposures"] == sorted(expected["exposures"], key=itemgetter("name"))


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_default(core: MockDbtMetabase, prefix: str):
    cast(MockMetabase, core.metabase).prefix = prefix

    fixtures_path = FIXTURES_PATH / prefix / "exposure" / "default"
    output_path = TMP_PATH / prefix / "exposure" / "default"
    core.extract_exposures(
        output_path=str(output_path),
        output_grouping=None,
        tags=["metabase"],
    )

    _assert_exposures(
        fixtures_path / "exposures.yml",
        output_path / "exposures.yml",
    )


def test_exposures_unique_names(core: MockDbtMetabase, monkeypatch):
    items = [{"id": i, "model": "card"} for i in (1, 2, 3)]
    names = {1: "Sales", 2: "Sales", 3: "Sales 1"}
    monkeypatch.setattr(
        core.metabase, "get_collections", lambda **_: [{"id": 1, "name": "A"}]
    )
    monkeypatch.setattr(core.metabase, "get_collection_items", lambda **_: items)
    monkeypatch.setattr(
        core.metabase,
        "find_card",
        lambda uid: {"name": names[uid], "created_at": "2024-01-01"},
    )

    exposures = core.extract_exposures(output_path=str(TMP_PATH / "unique_names"))

    assert [e["body"]["name"] for e in exposures] == ["sales", "sales_1", "sales_1_1"]


def test_exposures_dashboard_series(core: MockDbtMetabase, monkeypatch):
    dashboard = {
        "name": "Sales",
        "created_at": "2024-01-01",
        "dashcards": [{"card": {"id": 1}, "series": [{"id": 2}]}],
    }
    queries = {1: "SELECT * FROM orders", 2: "SELECT * FROM customers"}
    monkeypatch.setattr(
        core.metabase, "get_collections", lambda **_: [{"id": 1, "name": "A"}]
    )
    monkeypatch.setattr(
        core.metabase,
        "get_collection_items",
        lambda **_: [{"id": 1, "model": "dashboard"}],
    )
    monkeypatch.setattr(core.metabase, "find_dashboard", lambda uid: dashboard)
    monkeypatch.setattr(
        core.metabase,
        "find_card",
        lambda uid: {
            "dataset_query": {
                "type": "native",
                "database": 2,
                "native": {"query": queries[uid]},
            }
        },
    )

    exposures = core.extract_exposures(output_path=str(TMP_PATH / "dashboard_series"))

    assert exposures[0]["body"]["depends_on"] == ["ref('customers')", "ref('orders')"]


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_collection_grouping(core: MockDbtMetabase, prefix: str):
    cast(MockMetabase, core.metabase).prefix = prefix

    fixtures_path = FIXTURES_PATH / prefix / "exposure" / "collection"
    output_path = TMP_PATH / prefix / "exposure" / "collection"
    core.extract_exposures(
        output_path=str(output_path),
        output_grouping="collection",
    )

    for file in fixtures_path.iterdir():
        _assert_exposures(file, output_path / file.name)

    assert (output_path / f"{safe_identifier('коллекция')}.yml").exists()


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_grouping_type(core: MockDbtMetabase, prefix: str):
    cast(MockMetabase, core.metabase).prefix = prefix

    fixtures_path = FIXTURES_PATH / prefix / "exposure" / "type"
    output_path = TMP_PATH / prefix / "exposure" / "type"
    core.extract_exposures(
        output_path=str(output_path),
        output_grouping="type",
    )

    for file in (fixtures_path / "card").iterdir():
        _assert_exposures(file, output_path / "card" / file.name)

    for file in (fixtures_path / "dashboard").iterdir():
        _assert_exposures(file, output_path / "dashboard" / file.name)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT * FROM database.schema.table0",
            {"database.schema.table0"},
        ),
        (
            "SELECT * FROM schema.table0",
            {"database.schema.table0"},
        ),
        (
            "SELECT * FROM table1",
            {"database.public.table1"},
        ),
        (
            'SELECT * FROM "schema".table0',
            {"database.schema.table0"},
        ),
        (
            'SELECT * FROM schema."table0"',
            {"database.schema.table0"},
        ),
        (
            'SELECT * FROM "schema"."table0"',
            {"database.schema.table0"},
        ),
        (
            "SELECT * FROM `schema.table0`",
            {"database.schema.table0"},
        ),
    ],
)
def test_extract_exposures_native_depends(
    core: MockDbtMetabase,
    query: str,
    expected: set,
):
    ctx = _Context(
        model_refs={
            "database.schema.table0": "model0",
            "database.public.table1": "model1",
        },
        database_names={1: "database"},
        table_names={},
    )
    exposure = _Exposure(
        model="card",
        uid="",
        label="",
    )
    core._extract_exposure_card(
        ctx=ctx,
        exposure=exposure,
        card={
            "dataset_query": {
                "type": "native",
                "database": 1,
                "native": {"query": query},
            }
        },
    )
    assert expected == exposure.depends
    assert query == exposure.native_query


@pytest.mark.parametrize(
    "table",
    [
        "my-project.schema.table0",
        "`my-project.schema.table0`",
        "`my-project`.schema.table0",
        "`my-project`.`schema`.`table0`",
        "`schema`.`table0`",
        "schema.table0--comment",
    ],
)
def test_extract_exposures_native_depends_bigquery(core: MockDbtMetabase, table: str):
    query = f"SELECT * FROM {table}"
    exposure = _Exposure(model="card", uid="", label="")
    core._extract_exposure_card(
        ctx=_Context(
            model_refs={"my-project.schema.table0": "model0"},
            database_names={1: "my-project"},
            table_names={},
        ),
        exposure=exposure,
        card={
            "dataset_query": {
                "type": "native",
                "database": 1,
                "native": {"query": query},
            }
        },
    )
    assert exposure.depends == {"my-project.schema.table0"}
    assert exposure.native_query == query


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (
            "SELECT * FROM schema.table0",
            {"schema.table0"},
        ),
        (
            "SELECT * FROM table1",
            {"public.table1"},
        ),
    ],
)
def test_extract_exposures_native_depends_without__database_name(
    core: MockDbtMetabase,
    query: str,
    expected: set,
):
    ctx = _Context(
        model_refs={
            "schema.table0": "model0",
            "public.table1": "model1",
        },
        database_names={1: ""},
        table_names={},
    )
    exposure = _Exposure(
        model="card",
        uid="",
        label="",
    )
    core._extract_exposure_card(
        ctx=ctx,
        exposure=exposure,
        card={
            "dataset_query": {
                "type": "native",
                "database": 1,
                "native": {"query": query},
            }
        },
    )
    assert expected == exposure.depends
    assert query == exposure.native_query


def test_model_refs_schema_alias_fallback_is_only_used_when_unique(
    core: MockDbtMetabase,
):
    unique_models = [
        Model(
            database="warehouse",
            schema="analytics",
            group=Group.nodes,
            name="orders",
            alias="orders",
        )
    ]
    unique_refs = _build_model_refs(unique_models)

    assert unique_refs["warehouse.analytics.orders"] == "ref('orders')"
    assert unique_refs["analytics.orders"] == "ref('orders')"

    ambiguous_models = [
        Model(
            database="warehouse",
            schema="analytics",
            group=Group.nodes,
            name="orders",
            alias="orders",
        ),
        Model(
            database="other_warehouse",
            schema="analytics",
            group=Group.nodes,
            name="orders_alt",
            alias="orders",
        ),
    ]
    ambiguous_refs = _build_model_refs(ambiguous_models)

    assert ambiguous_refs["warehouse.analytics.orders"] == "ref('orders')"
    assert ambiguous_refs["other_warehouse.analytics.orders"] == "ref('orders_alt')"
    assert "analytics.orders" not in ambiguous_refs


@pytest.mark.parametrize(
    ("table", "expected_ref"),
    [
        ("countries", "ref('countries')"),
        ("customers_snapshot", "ref('customers_snapshot')"),
    ],
)
def test_extract_exposures_resolves_seed_and_snapshot_dependencies(
    core: MockDbtMetabase, table: str, expected_ref: str
):
    models = Manifest(FIXTURES_PATH / "manifest-resources.json").read_models()
    ctx = _Context(
        model_refs=_build_model_refs(models),
        database_names={1: "warehouse"},
        table_names={},
    )
    exposure = _Exposure(model="card", uid="", label="")

    core._extract_exposure_card(
        ctx=ctx,
        exposure=exposure,
        card={
            "dataset_query": {
                "type": "native",
                "database": 1,
                "native": {"query": f"SELECT * FROM analytics.{table}"},
            }
        },
    )

    assert exposure.depends == {f"warehouse.analytics.{table}"}
    assert ctx.model_refs[f"warehouse.analytics.{table}"] == expected_ref


def _native_card(prefix: str, query: str, tags: object = None) -> dict:
    """Native question in the format of the API version, `tags` is `template-tags`."""
    if prefix == "mbql4":
        dataset_query = {
            "type": "native",
            "database": 1,
            "native": {"query": query, "template-tags": tags},
        }
    else:
        dataset_query = {
            "lib/type": "mbql/query",
            "database": 1,
            "stages": [
                {
                    "lib/type": "mbql.stage/native",
                    "native": query,
                    "template-tags": tags,
                }
            ],
        }
    return {
        "name": query,
        "created_at": "2026-01-01T00:00:00Z",
        "dataset_query": dataset_query,
    }


def _gui_card(source_card: int) -> dict:
    return {
        "dataset_query": {
            "lib/type": "mbql/query",
            "database": 1,
            "stages": [{"lib/type": "mbql.stage/mbql", "source-card": source_card}],
        }
    }


def _card_tag(uid: int, slug: str = "") -> dict:
    name = f"#{uid}{slug}"
    return {"name": name, "display-name": name, "type": "card", "card-id": uid}


def _extract_with_cards(
    core: MockDbtMetabase,
    monkeypatch: pytest.MonkeyPatch,
    card: dict,
    cards: dict,
    model: str = "card",
) -> tuple[_Exposure, list[str]]:
    """Extracts card with other cards available in Metabase, returns requested IDs."""
    requested: list[str] = []

    def find_card(uid: str):
        requested.append(uid)
        return cards.get(int(uid))

    monkeypatch.setattr(core.metabase, "find_card", find_card)
    exposure = _Exposure(model=model, uid="", label="")
    core._extract_exposure_card(
        ctx=_Context(
            model_refs={
                "database.public.orders": "ref('orders')",
                "database.public.customers": "ref('customers')",
                "database.public.payments": "ref('payments')",
            },
            database_names={1: "database"},
            table_names={},
        ),
        exposure=exposure,
        card=card,
    )
    return exposure, requested


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
@pytest.mark.parametrize("as_list", [False, True])
@pytest.mark.parametrize(
    ("query", "slug"),
    [
        ("select sum(amount) from {{#101-paid}} p", "-paid"),
        ("select sum(amount) from {{ #101 }} p", ""),
        ("with p as {{#101-paid}} select sum(amount) from p", "-paid"),
    ],
)
def test_extract_exposures_native_card_reference(
    core: MockDbtMetabase,
    monkeypatch: pytest.MonkeyPatch,
    prefix: str,
    as_list: bool,
    query: str,
    slug: str,
):
    tag = _card_tag(101, slug)
    exposure, _ = _extract_with_cards(
        core,
        monkeypatch,
        card=_native_card(prefix, query, [tag] if as_list else {tag["name"]: tag}),
        cards={101: _native_card(prefix, "select * from orders")},
    )
    assert exposure.depends == {"database.public.orders"}
    assert exposure.native_query == query


def test_extract_exposures_native_card_reference_multiple(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch
):
    query = "select * from {{#1}} a join {{#2}} b on true join {{#3}} c on true"
    exposure, requested = _extract_with_cards(
        core,
        monkeypatch,
        card=_native_card("mbql5", query, [_card_tag(1), _card_tag(2), _card_tag(3)]),
        cards={
            1: _native_card("mbql5", "select * from orders"),
            2: {**_native_card("mbql5", "select * from customers"), "type": "model"},
            # Shares a source with the outer query, only followed once
            3: _native_card("mbql5", "select * from {{#1}}", [_card_tag(1)]),
        },
    )
    assert exposure.depends == {"database.public.orders", "database.public.customers"}
    assert exposure.native_query == query
    assert requested == ["1", "2", "3"]


@pytest.mark.parametrize("model", ["card", "dashboard"])
def test_extract_exposures_native_card_reference_nested(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, model: str
):
    query = "select * from {{#1}} join payments on true"
    exposure, _ = _extract_with_cards(
        core,
        monkeypatch,
        card=_native_card("mbql5", query, [_card_tag(1)]),
        cards={
            1: _native_card(
                "mbql5", "select * from {{#2}} join customers on true", [_card_tag(2)]
            ),
            2: _gui_card(source_card=3),
            3: _native_card("mbql4", "select * from orders"),
        },
        model=model,
    )
    assert exposure.depends == {
        "database.public.orders",
        "database.public.customers",
        "database.public.payments",
    }
    assert exposure.native_query == (query if model == "card" else None)


@pytest.mark.parametrize(
    "cards",
    [
        {
            1: _native_card(
                "mbql5", "select * from orders join {{#1}} on true", [_card_tag(1)]
            )
        },
        {
            1: _native_card("mbql5", "select * from {{#2}}", [_card_tag(2)]),
            2: _native_card(
                "mbql5", "select * from orders join {{#1}} on true", [_card_tag(1)]
            ),
        },
        {
            1: _native_card(
                "mbql5", "select * from orders join {{#2}} on true", [_card_tag(2)]
            ),
            2: _gui_card(source_card=1),
        },
    ],
    ids=["self", "pair", "through_gui"],
)
def test_extract_exposures_native_card_reference_cycle(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, cards: dict
):
    exposure, _ = _extract_with_cards(core, monkeypatch, card=cards[1], cards=cards)
    assert exposure.depends == {"database.public.orders"}


@pytest.mark.parametrize(
    ("tag", "expected_requested"),
    [
        # Deleted or not accessible
        (_card_tag(404), ["404"]),
        # Not runnable in Metabase without `card-id`
        ({"name": "#1", "type": "card"}, []),
        ({"name": "snippet: x", "type": "snippet", "snippet-id": 1}, []),
        ({"name": "status", "type": "text"}, []),
        ({"name": "created", "type": "dimension"}, []),
    ],
)
def test_extract_exposures_native_card_reference_skipped(
    core: MockDbtMetabase,
    monkeypatch: pytest.MonkeyPatch,
    tag: dict,
    expected_requested: list[str],
):
    query = f"select * from orders where {{{{{tag['name']}}}}}"
    exposure, requested = _extract_with_cards(
        core,
        monkeypatch,
        card=_native_card("mbql5", query, [tag]),
        cards={1: _native_card("mbql5", "select * from customers")},
    )
    assert exposure.depends == {"database.public.orders"}
    assert exposure.native_query == query
    assert requested == expected_requested


def _clause(prefix: str, name: str, *args: object, **options: object) -> list:
    """Clause in the format of the API version, options are second in MBQL 5 and last otherwise."""
    opts = {k.replace("_", "-"): v for k, v in options.items()}
    if prefix == "mbql5":
        opts["lib/uuid"] = "03f8cbb5-8474-40dc-b245-f0f50455b892"
        return [name, opts, *args]
    return [name, *args, opts or None] if name == "field" else [name, *args]


def _query_card(prefix: str, query: dict) -> dict:
    """GUI question in the format of the API version, `query` is its only stage."""
    if prefix == "mbql5":
        dataset_query = {
            "lib/type": "mbql/query",
            "database": 2,
            "stages": [{"lib/type": "mbql.stage/mbql", **query}],
        }
    else:
        dataset_query = {"type": "query", "database": 2, "query": query}
    return {
        "name": "Question",
        "created_at": "2026-01-01T00:00:00Z",
        "dataset_query": dataset_query,
    }


def _first_name(prefix: str, **options: object) -> list:
    """customers.first_name through orders.customer_id"""
    return _clause(prefix, "field", 91, source_field=79, **options)


def _extract_questions(
    core: MockDbtMetabase,
    monkeypatch: pytest.MonkeyPatch,
    prefix: str,
    cards: dict,
    questions: tuple[int, ...] = (1,),
) -> tuple[list[list[str]], int]:
    """Extracts questions, returns dependencies of each and number of metadata requests."""
    metabase = cast(MockMetabase, core.metabase)
    metabase.prefix = prefix
    monkeypatch.setattr(
        metabase, "get_collections", lambda **_: [{"id": 1, "name": "A"}]
    )
    monkeypatch.setattr(
        metabase,
        "get_collection_items",
        lambda **_: [{"id": uid, "model": "card"} for uid in questions],
    )
    monkeypatch.setattr(metabase, "find_card", lambda uid: cards[int(uid)])

    exposures = core.extract_exposures(output_path=str(TMP_PATH / "foreign_key"))

    paths = [call["path"] for call in metabase.api_calls]
    return (
        [e["body"]["depends_on"] for e in exposures],
        paths.count("/api/database/2/metadata"),
    )


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
@pytest.mark.parametrize(
    "place",
    ["breakout", "fields", "filter", "aggregation", "expression", "order-by", "name"],
)
def test_exposures_foreign_key(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, prefix: str, place: str
):
    first_name = _first_name(prefix)
    equals = _clause(prefix, "=", first_name, "Ann")
    count = _clause(prefix, "count")
    upper = _clause(prefix, "upper", first_name)
    query = {
        "breakout": {"aggregation": [count], "breakout": [first_name]},
        "fields": {"fields": [first_name]},
        "filter": {"filters": [equals]} if prefix == "mbql5" else {"filter": equals},
        "aggregation": {"aggregation": [_clause(prefix, "distinct", first_name)]},
        "expression": {
            "expressions": [upper] if prefix == "mbql5" else {"Upper": upper}
        },
        "order-by": {"order-by": [_clause(prefix, "asc", first_name)]},
        "name": {
            "breakout": [
                _clause(
                    prefix,
                    "field",
                    "first_name",
                    source_field=79,
                    base_type="type/Text",
                )
            ]
        },
    }[place]

    card = _query_card(prefix, {"source-table": 10, **query})
    depends, requests_count = _extract_questions(core, monkeypatch, prefix, {1: card})

    assert depends == [["ref('customers')", "ref('orders')"]]
    assert requests_count == 1


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_foreign_key_of_join(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, prefix: str
):
    join: dict = {"alias": "Orders", "fields": "none"}
    condition = _clause(
        prefix,
        "=",
        _clause(prefix, "field", 112),
        _clause(prefix, "field", 84, join_alias="Orders"),
    )
    if prefix == "mbql5":
        join["conditions"] = [condition]
        join["stages"] = [{"lib/type": "mbql.stage/mbql", "source-table": 10}]
    else:
        join["condition"] = condition
        join["source-table"] = 10
    query = {
        "source-table": 18,
        "joins": [join],
        "breakout": [_first_name(prefix, source_field_join_alias="Orders")],
    }

    depends, _ = _extract_questions(
        core, monkeypatch, prefix, {1: _query_card(prefix, query)}
    )

    assert depends == [["ref('customers')", "ref('orders')", "ref('payments')"]]


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_foreign_key_requested_once(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, prefix: str
):
    on_card = {"source-card": 1} if prefix == "mbql5" else {"source-table": "card__1"}
    breakout = {"breakout": [_first_name(prefix)]}
    cards = {
        1: _query_card(prefix, {"source-table": 10}),
        2: _query_card(prefix, {**on_card, **breakout}),
        3: _query_card(prefix, {"source-table": 10, **breakout}),
    }

    depends, requests_count = _extract_questions(
        core, monkeypatch, prefix, cards, questions=(1, 2, 3)
    )

    both = ["ref('customers')", "ref('orders')"]
    assert depends == [["ref('orders')"], both, both]
    assert requests_count == 1


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_foreign_key_not_requested(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, prefix: str
):
    # Recorded questions: explicit join, question on that question, native query
    cast(MockMetabase, core.metabase).prefix = prefix
    recorded = {uid: core.metabase.find_card(str(uid)) for uid in (27, 28, 32)}
    cards = {
        **recorded,
        # Same table, column of an explicit join and metadata of unused columns
        1: _query_card(
            prefix,
            {
                "source-table": 10,
                "breakout": [
                    _clause(prefix, "field", 78),
                    _first_name(prefix, join_alias="Customers"),
                ],
                "lib/stage-metadata": {"columns": [{"field_ref": _first_name(prefix)}]},
                "source-metadata": [{"field_ref": _first_name(prefix)}],
            },
        ),
    }

    depends, requests_count = _extract_questions(
        core, monkeypatch, prefix, cards, questions=(27, 28, 32, 1)
    )

    both = ["ref('customers')", "ref('orders')"]
    assert depends == [both, both, ["ref('orders')"], ["ref('orders')"]]
    assert requests_count == 0


@pytest.mark.parametrize("prefix", ["mbql4", "mbql5"])
def test_exposures_foreign_key_unresolved(
    core: MockDbtMetabase, monkeypatch: pytest.MonkeyPatch, prefix: str
):
    models = [m for m in core.manifest.read_models() if m.name != "customers"]
    monkeypatch.setattr(core.manifest, "read_models", lambda: models)
    cards = {
        # Table is not a dbt model
        1: _query_card(prefix, {"source-table": 10, "fields": [_first_name(prefix)]}),
        # Not a foreign key anymore and deleted field
        2: _query_card(
            prefix,
            {
                "source-table": 10,
                "fields": [
                    _clause(prefix, "field", 91, source_field=78),
                    _clause(prefix, "field", 91, source_field=404),
                ],
            },
        ),
    }

    depends, _ = _extract_questions(core, monkeypatch, prefix, cards, questions=(1, 2))

    assert depends == [["ref('orders')"], ["ref('orders')"]]


@pytest.mark.parametrize(
    "error",
    [
        requests.exceptions.HTTPError("403 Client Error"),
        requests.exceptions.ReadTimeout("Read timed out"),
        None,
    ],
    ids=["refused", "timeout", "empty"],
)
def test_exposures_foreign_key_metadata_not_available(
    core: MockDbtMetabase,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error: Exception | None,
):
    requested: list[str] = []

    def get_database_metadata(uid: str) -> dict:
        requested.append(uid)
        if error:
            raise error
        return {}

    monkeypatch.setattr(core.metabase, "get_database_metadata", get_database_metadata)
    card = _query_card(
        "mbql5", {"source-table": 10, "breakout": [_first_name("mbql5")]}
    )

    depends, _ = _extract_questions(
        core, monkeypatch, "mbql5", {1: card, 2: card}, questions=(1, 2)
    )

    assert depends == [["ref('orders')"], ["ref('orders')"]]
    assert requested == ["2"]
    assert ("Metadata of database '2' not available" in caplog.text) == bool(error)


class _NullDatabaseMetabase:
    def __init__(self):
        self._database = {
            "id": 1,
            "name": "Athena connection",
            "details": {
                "dbname": None,
                "db": None,
                "catalog": None,
            },
        }

    def get_databases(self):
        return [self._database]

    def get_tables(self):
        return [
            {
                "id": 42,
                "name": "orders",
                "schema": "analytics",
                "db": self._database,
            }
        ]

    def get_collections(self, exclude_personal: bool):
        return [{"id": 7, "name": "Analytics", "slug": "analytics"}]

    def get_collection_items(self, uid: str, models: tuple[str, ...]):
        return [{"id": 99, "model": "card", "name": "Orders"}]

    def find_card(self, uid: int):
        return {
            "id": uid,
            "name": "Orders",
            "description": "Question over orders",
            "display": "table",
            "created_at": "2026-01-01T00:00:00Z",
            "dataset_query": {
                "type": "query",
                "query": {"source-table": 42},
            },
        }

    def find_dashboard(self, uid: int):
        return None

    def find_user(self, uid: int):
        return None

    def format_card_url(self, uid: str):
        return f"https://metabase.example.com/card/{uid}"

    def format_dashboard_url(self, uid: str):
        return f"https://metabase.example.com/dashboard/{uid}"


class _NullDatabaseCore(MockDbtMetabase):
    def __init__(self):
        self._manifest = type(
            "ManifestStub",
            (),
            {
                "read_models": lambda self: [
                    Model(
                        database="warehouse",
                        schema="analytics",
                        group=Group.nodes,
                        name="orders",
                        alias="orders",
                    )
                ]
            },
        )()
        self._metabase = _NullDatabaseMetabase()


def test_extract_exposures_handles_null_database_details(tmp_path: Path):
    core = _NullDatabaseCore()

    exposures = list(core.extract_exposures(output_path=str(tmp_path)))

    assert exposures[0]["body"]["depends_on"] == ["ref('orders')"]


class _UnsafeCollectionMetabase(_NullDatabaseMetabase):
    def get_collections(self, exclude_personal: bool):
        return [
            {
                "id": 7,
                "name": "Cash £ Reconciliation",
                "slug": "cash_%25C2%25A3_reconciliation",
            },
            {
                "id": 8,
                "name": "Cash £ Reconciliation",
                "slug": "cash_%C2%A3_reconciliation",
            },
            {"id": 9, "name": "分析", "slug": "%E5%88%86%E6%9E%90"},
        ]

    def get_collection_items(self, uid: str, models: tuple[str, ...]):
        return [{"id": uid, "model": "card", "name": f"Orders {uid}"}]

    def find_card(self, uid: int):
        return {
            "id": uid,
            "name": "Finance €",
            "description": "Question over orders",
            "display": "table",
            "created_at": "2026-01-01T00:00:00Z",
            "dataset_query": {
                "type": "query",
                "query": {"source-table": 42},
            },
        }


class _UnsafeCollectionCore(_NullDatabaseCore):
    def __init__(self):
        super().__init__()
        self._metabase = _UnsafeCollectionMetabase()


def test_extract_exposures_collection_grouping_uses_safe_identifiers(tmp_path: Path):
    core = _UnsafeCollectionCore()

    exposures = list(
        core.extract_exposures(
            output_path=str(tmp_path),
            output_grouping="collection",
        )
    )

    assert [exposure["body"]["name"] for exposure in exposures] == [
        "finance_euro_sign",
        "finance_euro_sign_1",
        "finance_euro_sign_2",
    ]

    assert (tmp_path / "cash_pound_sign_reconciliation.yml").exists()
    assert (tmp_path / "cash_pound_sign_reconciliation_8.yml").exists()
    assert (tmp_path / f"{safe_identifier('分析')}.yml").exists()


class _JinjaNativeQueryMetabase:
    def get_databases(self):
        return [
            {
                "id": 1,
                "name": "Warehouse",
                "details": {"dbname": "warehouse"},
            }
        ]

    def get_tables(self):
        return []

    def get_collections(self, exclude_personal: bool):
        return [{"id": 7, "name": "Analytics", "slug": "analytics"}]

    def get_collection_items(self, uid: str, models: tuple[str, ...]):
        return [{"id": 99, "model": "card", "name": "Native question"}]

    def find_card(self, uid: int):
        return {
            "id": uid,
            "name": "Native question",
            "description": "Contains {% condition %} and {{ variable }}",
            "display": "table",
            "created_at": "2026-01-01T00:00:00Z",
            "dataset_query": {
                "type": "native",
                "database": 1,
                "native": {
                    "query": (
                        "select *\n"
                        "from analytics.orders\n"
                        "where source = '{{#161}}'\n"
                        "and pattern like '{%foo%}'"
                    )
                },
            },
            "creator": {
                "email": "dbtmetabase@example.com",
                "common_name": "dbtmetabase",
            },
        }

    def find_dashboard(self, uid: int):
        return None

    def find_user(self, uid: int):
        return None

    def format_card_url(self, uid: str):
        return f"https://metabase.example.com/card/{uid}"

    def format_dashboard_url(self, uid: str):
        return f"https://metabase.example.com/dashboard/{uid}"


class _JinjaNativeQueryCore(MockDbtMetabase):
    def __init__(self):
        self._manifest = type(
            "ManifestStub",
            (),
            {
                "read_models": lambda self: [
                    Model(
                        database="warehouse",
                        schema="analytics",
                        group=Group.nodes,
                        name="orders",
                        alias="orders",
                    )
                ]
            },
        )()
        self._metabase = _JinjaNativeQueryMetabase()


def test_extract_exposures_wraps_jinja_like_native_sql_in_raw_blocks(tmp_path: Path):
    core = _JinjaNativeQueryCore()

    exposures = list(core.extract_exposures(output_path=str(tmp_path)))
    description = exposures[0]["body"]["description"]

    assert exposures[0]["body"]["depends_on"] == ["ref('orders')"]
    assert "Contains ( condition ) and ( variable )" in description
    assert "{% raw %}" in description
    assert "{% endraw %}" in description
    assert "where source = '{{#161}}'" in description
    assert "and pattern like '{%foo%}'" in description


def test_format_native_query_wraps_literal_jinja_opening_delimiter_in_raw_blocks():
    description = _format_native_query("select * from orders where foo like '{%}'")

    assert "{% raw %}" in description
    assert "{% endraw %}" in description
    assert "where foo like '{%}'" in description


def test_extract_exposures_native_card_reference_output(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    outer = "select * from {{#1}} a join {{#2}} b on true"
    cards = {
        1: _native_card("mbql5", "select id from analytics.orders"),
        2: _native_card("mbql5", "select amount from analytics.orders"),
        3: _native_card("mbql5", outer, [_card_tag(1), _card_tag(2)]),
    }
    core = _JinjaNativeQueryCore()
    monkeypatch.setattr(
        core.metabase,
        "get_collection_items",
        lambda **_: [{"id": 3, "model": "card", "name": outer}],
    )
    monkeypatch.setattr(core.metabase, "find_card", lambda uid: cards[int(uid)])

    exposures = list(core.extract_exposures(output_path=str(tmp_path)))

    assert exposures[0]["body"]["depends_on"] == ["ref('orders')"]
    assert outer in exposures[0]["body"]["description"]
    assert "select id from analytics.orders" not in exposures[0]["body"]["description"]
