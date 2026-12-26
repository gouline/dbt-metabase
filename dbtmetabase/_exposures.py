from __future__ import annotations

import dataclasses as dc
import logging
import re
from abc import ABCMeta, abstractmethod
from collections.abc import Iterable, Mapping, MutableMapping, MutableSequence, Sequence
from operator import itemgetter
from pathlib import Path
from typing import (
    Any,
)

import requests

from dbtmetabase.metabase import Metabase

from .errors import ArgumentError
from .format import Filter, dump_yaml, safe_description, safe_identifier
from .manifest import DEFAULT_SCHEMA, Manifest, Model

_RESOURCE_VERSION = 2

# Extract table references in FROM/JOIN clauses.
# Won't recognize some valid SQL, e.g. `from "table with spaces"`.
_EXPOSURE_PARSER = re.compile(
    r"\b(?:from|join)\s+(?P<table>(?:[\w.\"`]|-(?!-))+)",
    re.IGNORECASE,
)

# Extract CTE names from `WITH ... AS (...)` and subsequent `), ... AS (...)`.
_CTE_PARSER = re.compile(
    r"(?:\bwith|\)\s*,)\s*(?P<cte>\w+)\s+as",
    re.IGNORECASE,
)

_JINJA_PARSER = re.compile(r"({{|{%|{#)")

_logger = logging.getLogger(__name__)


class ExposuresMixin(metaclass=ABCMeta):
    """Abstraction for extracting exposures."""

    DEFAULT_EXPOSURES_OUTPUT_PATH = "."

    @property
    @abstractmethod
    def manifest(self) -> Manifest:
        pass

    @property
    @abstractmethod
    def metabase(self) -> Metabase:
        pass

    def extract_exposures(
        self,
        output_path: str = DEFAULT_EXPOSURES_OUTPUT_PATH,
        output_grouping: str | None = None,
        collection_filter: Filter | None = None,
        allow_personal_collections: bool = False,
        exclude_unverified: bool = False,
        tags: Sequence[str] | None = None,
    ) -> Iterable[Mapping]:
        """Extract dbt exposures from Metabase.

        Args:
            output_path (str, optional): Path for output files. Defaults to ".".
            output_grouping (Optional[str], optional): Grouping for output YAML files, supported values: "collection" (by collection slug) or "type" (by entity type). Defaults to None.
            collection_filter (Optional[Filter], optional): Filter Metabase collections. Defaults to None.
            allow_personal_collections (bool, optional): Allow personal Metabase collections. Defaults to False.
            exclude_unverified (bool, optional): Exclude items that have not been verified. Only applies to entity types that support verification. Defaults to False.
            tags (Sequence[str], optional): Optional tags for exported dbt exposures. Defaults to None.

        Returns:
            Iterable[Mapping]: List of parsed exposures.
        """

        if output_grouping not in (None, "collection", "type"):
            raise ArgumentError(f"Unsupported grouping: {output_grouping}")

        collection_filter = collection_filter or Filter()

        models = self.manifest.read_models()

        ctx = _Context(
            model_refs=_build_model_refs(models),
            database_names={
                d["id"]: _database_name(d) for d in self.metabase.get_databases()
            },
            table_names={t["id"]: _table_name(t) for t in self.metabase.get_tables()},
        )

        exposures = []
        exposure_names: set[str] = set()
        collection_groups: set[str] = set()

        for collection in self.metabase.get_collections(
            exclude_personal=not allow_personal_collections
        ):
            collection_name = collection["name"]

            if "slug" in collection:
                collection_group = safe_identifier(
                    collection["slug"],
                    fallback=f"collection_{collection['id']}",
                    decode_url=True,
                )
            else:
                collection_group = safe_identifier(
                    collection["name"],
                    fallback=f"collection_{collection['id']}",
                )
            collection_group = _unique_group_name(
                collection_group,
                collection["id"],
                collection_groups,
            )

            if not collection_filter.match(collection_name):
                _logger.debug("Skipping collection '%s'", collection["name"])
                continue

            _logger.info("Exploring collection '%s'", collection["name"])
            for item in self.metabase.get_collection_items(
                uid=collection["id"],
                models=("card", "dashboard"),
            ):
                exposure = _Exposure(
                    model=item["model"],
                    uid=item["id"],
                    label="Exposure [Unresolved Name]",
                )

                if (
                    exclude_unverified
                    and exposure.model == "card"
                    and item.get("moderated_status") != "verified"
                ):
                    _logger.debug("Skipping unverified card '%s'", item["name"])
                    continue

                entity: Mapping
                if exposure.model == "card":
                    card_entity = self.metabase.find_card(uid=item["id"])
                    if card_entity is None:
                        _logger.info("Card '%s' not found, skipping", item["id"])
                        continue

                    entity = card_entity
                    exposure.header = (
                        f"Visualization: {entity.get('display', 'Unknown').title()}"
                    )

                    self._extract_exposure_card(ctx, exposure, entity)

                    if average_query_time_ms := entity.get("average_query_time"):
                        average_query_time_s = average_query_time_ms / 1000
                        exposure.average_query_time = f"{(average_query_time_s // 60):.0f}:{(average_query_time_s % 60):06.3f}"

                    exposure.last_used_at = entity.get("last_used_at")

                elif exposure.model == "dashboard":
                    dashboard_entity = self.metabase.find_dashboard(uid=item["id"])
                    if dashboard_entity is None:
                        _logger.info("Dashboard '%s' not found, skipping", item["id"])
                        continue

                    entity = dashboard_entity
                    cards = entity.get("dashcards", entity.get("ordered_cards", []))
                    if not cards:
                        continue

                    exposure.header = f"Dashboard Cards: {len(cards)}"
                    for card_ref in cards:
                        for card in (
                            card_ref.get("card", {}),
                            *card_ref.get("series", []),
                        ):
                            if "id" not in card:
                                continue

                            if card := self.metabase.find_card(uid=card["id"]):
                                self._extract_exposure_card(ctx, exposure, card)
                else:
                    _logger.warning("Unexpected collection item '%s'", item["model"])
                    continue

                exposure.label = entity.get("name") or exposure.label
                exposure.description = entity.get("description") or exposure.description
                exposure.created_at = entity["created_at"]
                _logger.info("Processing %s '%s'", exposure.model, exposure.label)

                if "creator" in entity:
                    exposure.creator_email = entity["creator"]["email"]
                    exposure.creator_name = entity["creator"]["common_name"]
                elif "creator_id" in entity:
                    if creator := self.metabase.find_user(uid=entity["creator_id"]):
                        exposure.creator_name = creator.get("common_name", "")
                        exposure.creator_email = creator.get("email", "")

                base_name = safe_identifier(
                    exposure.label,
                    fallback=f"{exposure.model}_{exposure.uid}",
                )
                exposure.name = base_name
                suffix = 0
                while exposure.name in exposure_names:
                    suffix += 1
                    exposure.name = f"{base_name}_{suffix}"
                exposure_names.add(exposure.name)

                depends = []
                for depend in exposure.depends:
                    if resolved_depend := ctx.model_refs.get(depend.lower()):
                        depends.append(resolved_depend)
                    else:
                        _logger.warning(
                            "Exposure '%s' depends on unknown model: '%s'",
                            exposure.name,
                            depend,
                        )

                exposures.append(
                    {
                        "id": item["id"],
                        "type": item["model"],
                        "collection": collection_group,
                        "body": self._format_exposure(
                            model=exposure.model,
                            uid=exposure.uid,
                            name=exposure.name,
                            label=exposure.label,
                            header=exposure.header,
                            description=exposure.description,
                            created_at=exposure.created_at,
                            creator_name=exposure.creator_name,
                            creator_email=exposure.creator_email,
                            last_used_at=exposure.last_used_at,
                            average_query_time=exposure.average_query_time,
                            native_query=exposure.native_query,
                            depends_on=sorted(depends),
                            tags=tags,
                        ),
                    }
                )

        _write_exposures(exposures, output_path, output_grouping)

        return exposures

    def _extract_exposure_card(self, ctx: _Context, exposure: _Exposure, card: Mapping):
        """Extracts exposures from Metabase questions."""

        dataset_query = card.get("dataset_query", {})
        if dataset_query.get("lib/type") == "mbql/query":
            # MBQL 5 format
            for stage in dataset_query.get("stages", []):
                self._extract_exposure_mbql5_stage(ctx, exposure, card, stage)
        else:
            # Legacy (MBQL 4) format
            card_type = dataset_query.get("type")
            if card_type == "query":
                self._extract_exposure_legacy_query(ctx, exposure, card)
            elif card_type == "native":
                self._extract_exposure_legacy_native(ctx, exposure, card)
            else:
                _logger.warning("Unsupported card type '%s'", card_type)

    def _extract_exposure_mbql5_stage(
        self, ctx: _Context, exposure: _Exposure, card: Mapping, stage: Mapping
    ):
        """MBQL 5 queries use a stages-based format with lib/type props for each stage:
        - "mbql/query" for the top-level query
        - "mbql.stage/mbql" for GUI/structured query stages
        - "mbql.stage/native" for native SQL query stages
        """

        stage_type = stage.get("lib/type")
        if stage_type == "mbql.stage/mbql":
            self._extract_exposure_mbql5_query(ctx, exposure, card, stage)
        elif stage_type == "mbql.stage/native":
            self._extract_exposure_mbql5_native(ctx, exposure, card, stage)
        else:
            _logger.debug("Unknown MBQL 5 stage type '%s'", stage_type)

    def _extract_exposure_mbql5_query(
        self, ctx: _Context, exposure: _Exposure, card: Mapping, stage: Mapping
    ):
        """Extracts exposures from an MBQL 5 GUI stage."""

        # Extract source-table or source-card
        source_table: int | None = stage.get("source-table")
        source_card: int | None = stage.get("source-card")

        if source_card is not None:
            # Stage based on another card/question
            if found_card := self.metabase.find_card(uid=str(source_card)):
                self._extract_exposure_card(ctx, exposure, found_card)

        elif source_table is not None and source_table in ctx.table_names:
            # Stage based on a table
            table_name = ctx.table_names[source_table].lower()
            exposure.depends.add(table_name)
            _logger.info("Extracted model '%s' from MBQL 5 stage", table_name)

        # Process joins within the stage
        # MBQL 5 joins have their own nested stages array with the same structure as top-level stages
        for join in stage.get("joins", []):
            for join_stage in join.get("stages", []):
                self._extract_exposure_mbql5_stage(ctx, exposure, card, join_stage)

        self._extract_exposure_implicit_joins(ctx, exposure, card, stage)

    def _extract_exposure_mbql5_native(
        self, ctx: _Context, exposure: _Exposure, card: Mapping, stage: Mapping
    ):
        """Extracts exposures from an MBQL 5 native stage."""

        dataset_query = card.get("dataset_query", {})
        database = dataset_query.get("database")
        native_query = stage.get("native")

        if not native_query or not database:
            return

        self._extract_exposure_native_cards(ctx, exposure, stage.get("template-tags"))
        self._extract_exposure_native_query(ctx, exposure, database, native_query)

    def _extract_exposure_legacy_query(
        self, ctx: _Context, exposure: _Exposure, card: Mapping
    ):
        """Extracts exposures from Metabase GUI queries."""

        dataset_query = card.get("dataset_query", {})
        query = dataset_query.get("query", {})

        query_source: str | int = query.get("source-table", card.get("table_id"))
        if isinstance(query_source, str) and query_source.startswith("card__"):
            # Question based on another question
            source_card_uid = query_source.split("__")[-1]
            if source_card := self.metabase.find_card(uid=source_card_uid):
                self._extract_exposure_card(ctx, exposure, source_card)

        elif isinstance(query_source, int) and query_source in ctx.table_names:
            # Question based on table
            source_table = ctx.table_names[query_source].lower()
            exposure.depends.add(source_table)
            _logger.info("Extracted model '%s' from card", source_table)

        # Find models in joins
        for join in query.get("joins", []):
            join_source: str | int = join.get("source-table")
            if isinstance(join_source, str) and join_source.startswith("card__"):
                # Question based on another question
                source_card_uid = join_source.split("__")[-1]
                if source_card := self.metabase.find_card(uid=source_card_uid):
                    self._extract_exposure_card(ctx, exposure, source_card)

                continue

            elif isinstance(join_source, int) and join_source in ctx.table_names:
                # Joined model parsed
                joined_table = ctx.table_names[join_source].lower()
                exposure.depends.add(joined_table)
                _logger.info("Extracted model '%s' from join", joined_table)

        self._extract_exposure_implicit_joins(ctx, exposure, card, query)

    def _extract_exposure_implicit_joins(
        self, ctx: _Context, exposure: _Exposure, card: Mapping, query: Mapping
    ):
        """Extracts exposures from tables reached through foreign keys, which are not listed in `joins`."""

        foreign_keys = _implicit_join_keys(query)
        database: int | None = card.get("dataset_query", {}).get("database")
        if not foreign_keys or not database:
            return

        # Only requested when needed and once per database, large response
        if database not in ctx.foreign_key_tables:
            ctx.foreign_key_tables[database] = self._find_foreign_key_tables(database)

        for foreign_key in foreign_keys:
            table_id = ctx.foreign_key_tables[database].get(foreign_key)
            if table_id is not None and table_id in ctx.table_names:
                table_name = ctx.table_names[table_id].lower()
                exposure.depends.add(table_name)
                _logger.info("Extracted model '%s' from foreign key", table_name)

    def _find_foreign_key_tables(self, database: int) -> Mapping[int, int]:
        """Finds target table IDs by foreign key field ID."""

        try:
            metadata = self.metabase.get_database_metadata(str(database))
        except requests.exceptions.RequestException as error:
            _logger.warning(
                "Metadata of database '%s' not available, skipping tables reached through foreign keys: %s",
                database,
                error,
            )
            return {}

        targets: MutableMapping[int, int] = {}
        field_tables: MutableMapping[int, int] = {}
        for table in metadata.get("tables", []):
            for field in table.get("fields", []):
                field_tables[field["id"]] = table["id"]
                if target := field.get("fk_target_field_id"):
                    targets[field["id"]] = target

        return {
            foreign_key: field_tables[target]
            for foreign_key, target in targets.items()
            if target in field_tables
        }

    def _extract_exposure_legacy_native(
        self, ctx: _Context, exposure: _Exposure, card: Mapping
    ):
        """Extracts exposures from Metabase native queries."""

        dataset_query = card.get("dataset_query", {})
        database = dataset_query.get("database")
        native_query = dataset_query["native"]["query"]
        template_tags = dataset_query["native"].get("template-tags")

        if not native_query or not database:
            return

        self._extract_exposure_native_cards(ctx, exposure, template_tags)
        self._extract_exposure_native_query(ctx, exposure, database, native_query)

    def _extract_exposure_native_cards(
        self,
        ctx: _Context,
        exposure: _Exposure,
        template_tags: Mapping[str, Mapping] | Sequence[Mapping] | None,
    ):
        """Extracts exposures from questions and models referenced in native queries, e.g. `{{#123-name}}`."""

        if isinstance(template_tags, Mapping):
            # Metabase 62 and below: mapping by tag name, list otherwise
            template_tags = list(template_tags.values())

        for tag in template_tags or []:
            card_id: int | None = tag.get("card-id")
            if tag.get("type") != "card" or card_id is None:
                continue

            # Each card only needs to be followed once, also prevents infinite recursion
            if card_id in exposure.native_cards:
                continue
            exposure.native_cards.add(card_id)

            if found_card := self.metabase.find_card(uid=str(card_id)):
                self._extract_exposure_card(ctx, exposure, found_card)

    def _extract_exposure_native_query(
        self, ctx: _Context, exposure: _Exposure, database: int, native_query: str
    ):
        # Parse common table expressions for exclusion
        ctes: MutableSequence[str] = [
            matched_cte.group("cte").lower()
            for matched_cte in _CTE_PARSER.finditer(native_query)
        ]

        # Parse SQL for exposures through FROM or JOIN clauses
        for matched_sql_ref in _EXPOSURE_PARSER.finditer(native_query):
            sql_ref = matched_sql_ref.group("table").replace("`", "")
            # BigQuery uses backticks `dataset.table`

            # DATABASE.schema.table -> [database, schema, table]
            parsed_model_path = [s.strip('"').lower() for s in sql_ref.split(".")]

            # Scrub CTEs (qualified sql_refs can not reference CTEs)
            if parsed_model_path[-1] in ctes and "." not in sql_ref:
                continue

            # Missing schema -> use default schema
            if len(parsed_model_path) < 2:
                parsed_model_path.insert(0, DEFAULT_SCHEMA.lower())
            # Missing database -> use query's database
            if len(parsed_model_path) < 3:
                if database_name := ctx.database_names.get(database, ""):
                    parsed_model_path.insert(0, database_name.lower())

            # Fully-qualified database.schema.table
            parsed_model = ".".join(parsed_model_path)

            # Verify this is one of our parsed refable models so exposures dont break the DAG
            if not ctx.model_refs.get(parsed_model):
                continue

            if parsed_model:
                exposure.depends.add(parsed_model)
                _logger.info("Extracted model '%s' from native query", parsed_model)

        if exposure.model != "dashboard":
            # Only include SQL for query exposures
            exposure.native_query = native_query

    def _format_exposure(
        self,
        model: str,
        uid: str,
        name: str,
        label: str,
        header: str,
        description: str,
        created_at: str,
        creator_name: str,
        creator_email: str,
        last_used_at: str | None,
        average_query_time: str | None,
        native_query: str | None,
        depends_on: Iterable[str],
        tags: Sequence[str] | None,
    ) -> Mapping:
        """Builds dbt exposure representation (see https://docs.getdbt.com/reference/exposure-properties)."""

        dbt_type: str
        url: str
        if model == "card":
            dbt_type = "analysis"
            url = self.metabase.format_card_url(uid=uid)
        elif model == "dashboard":
            dbt_type = "dashboard"
            url = self.metabase.format_dashboard_url(uid=uid)
        else:
            raise ValueError("Unexpected exposure type")

        if header:
            header = f"### {header}\n\n"

        if description:
            description = safe_description(description.strip())
        else:
            description = "No description provided in Metabase"

        if native_query:
            native_query = _format_native_query(native_query)
        else:
            native_query = ""

        metadata = (
            "#### Metadata\n\n"
            + f"Metabase ID: __{uid}__\n\n"
            + f"Created On: __{created_at}__"
        )

        exposure: dict[str, Any] = {
            "name": name,
            "label": label,
            "description": f"{header}{description}\n\n{native_query}{metadata}",
            "type": dbt_type,
            "url": url,
            "maturity": "medium",
            "owner": {
                "name": creator_name,
                "email": creator_email,
            },
            "depends_on": list(depends_on),
        }

        meta = {}
        if average_query_time:
            meta["average_query_time"] = average_query_time
        if last_used_at:
            meta["last_used_at"] = last_used_at
        if meta:
            exposure.setdefault("config", {})["meta"] = meta

        if tags:
            exposure["tags"] = list(tags)

        return exposure


@dc.dataclass
class _Context:
    model_refs: Mapping[str, str]
    database_names: Mapping[int, str]
    table_names: Mapping[int, str]
    foreign_key_tables: MutableMapping[int, Mapping[int, int]] = dc.field(
        default_factory=dict
    )


@dc.dataclass
class _Exposure:
    model: str
    uid: str
    label: str
    name: str = ""
    description: str = ""
    created_at: str = ""
    header: str = ""
    creator_name: str = ""
    creator_email: str = ""
    average_query_time: str | None = None
    last_used_at: str | None = None
    native_query: str | None = None
    depends: set[str] = dc.field(default_factory=set)
    native_cards: set[int] = dc.field(default_factory=set)


def _implicit_join_keys(clause: Any) -> set[int]:
    """Collects foreign key field IDs from field options, e.g. `["field", 91, {"source-field": 79}]`."""
    keys: set[int] = set()
    if isinstance(clause, Mapping):
        # Joined explicitly when there is an alias, `source-field` is only informational
        foreign_key: int | None = clause.get("source-field")
        if foreign_key is not None and not clause.get("join-alias"):
            keys.add(foreign_key)
        for key, value in clause.items():
            # Metadata describes available columns, not the ones used
            if key not in ("lib/stage-metadata", "source-metadata"):
                keys |= _implicit_join_keys(value)
    elif isinstance(clause, list):
        for value in clause:
            keys |= _implicit_join_keys(value)
    return keys


def _format_native_query(native_query: str) -> str:
    """Formats native SQL for the exposure description.

    Wrap SQL containing Jinja-like delimiters in raw blocks so dbt does not
    attempt to parse Metabase variables or literal template-looking text.
    """

    native_query = "\n".join(line for line in native_query.split("\n") if line.strip())
    query_block = f"#### Query\n\n```\n{native_query}\n```\n\n"
    if _JINJA_PARSER.search(native_query):
        return (
            f"#### Query\n\n{{% raw %}}\n```\n{native_query}\n```\n{{% endraw %}}\n\n"
        )
    return query_block


def _database_name(db: Mapping) -> str:
    """Parse a database identifier from Metabase database details."""
    details = db.get("details", {})
    for key in ("dbname", "db", "project-id", "project-id-from-credentials", "catalog"):
        if value := details.get(key):
            return str(value)
    return ""


def _build_model_refs(models: Sequence[Model]) -> Mapping[str, str]:
    """Build ref lookup by fully-qualified path and unique schema.table fallback."""
    refs = {m.alias_path.lower(): m.ref for m in models if m.ref}

    short_refs: MutableMapping[str, str | None] = {}
    for model in models:
        if not model.ref:
            continue

        key = ".".join(
            [
                (model.schema or DEFAULT_SCHEMA).lower(),
                model.alias.lower(),
            ]
        )
        existing = short_refs.get(key)
        if existing is None and key not in short_refs:
            short_refs[key] = model.ref
        elif existing != model.ref:
            short_refs[key] = None

    refs.update({key: ref for key, ref in short_refs.items() if ref})
    return refs


def _table_name(table: Mapping) -> str:
    """Build table path matching available dbt ref keys."""
    path = [
        _database_name(table["db"]),
        str(table.get("schema") or DEFAULT_SCHEMA),
        str(table["name"]),
    ]
    return ".".join(part for part in path if part).lower()


def _write_exposures(
    exposures: Iterable[Mapping],
    output_path: str,
    output_grouping: str | None,
):
    """Write exposures to output files."""

    grouped: MutableMapping[tuple[str, ...], MutableSequence[Mapping]] = {}
    for exposure in exposures:
        group: tuple[str, ...] = ("exposures",)
        if output_grouping == "collection":
            group = (exposure["collection"],)
        elif output_grouping == "type":
            group = (exposure["type"], exposure["id"])

        exps = grouped.get(group, [])
        exps.append(exposure)
        if group not in grouped:
            grouped[group] = exps

    for group, exps in grouped.items():
        path = Path(output_path).expanduser()
        path = path.joinpath(*group[:-1]) / f"{group[-1]}.yml"
        path.parent.mkdir(parents=True, exist_ok=True)

        exps_unwrapped = (x["body"] for x in exps)
        exps_sorted = sorted(exps_unwrapped, key=itemgetter("name"))

        with open(path, "w", encoding="utf-8") as f:
            dump_yaml(
                data={
                    "version": _RESOURCE_VERSION,
                    "exposures": exps_sorted,
                },
                stream=f,
            )


def _unique_group_name(base: str, suffix: object, used: set[str]) -> str:
    if base not in used:
        used.add(base)
        return base

    candidate = f"{base}_{suffix}"
    if candidate not in used:
        used.add(candidate)
        return candidate

    counter = 1
    while True:
        candidate = f"{base}_{suffix}_{counter}"
        if candidate not in used:
            used.add(candidate)
            return candidate
        counter += 1
