"""SQL Server patterns from a Data Vault 2.0 project (dbt-sqlserver).

Covers three shapes that broke or lost lineage:
  * a ghost-record ``UNION ALL`` inside a CTE, read back with ``select *``;
  * ``OUTER APPLY (subquery)``, which sqlglot parses as a Lateral;
  * transient helper tables (hash builders) that a post-hook drops, so they
    have compiled SQL but no catalog entry.
"""

import json

from dbt_colibri.lineage_extractor.extractor import DbtColumnLineageExtractor


DB, SCH = "DV", "stg"


def _node(unique_id, compiled_code, depends_on=(), schema=SCH):
    name = unique_id.split(".")[-1]
    return {
        "unique_id": unique_id,
        "resource_type": "model",
        "database": DB,
        "schema": schema,
        "name": name,
        "alias": name,
        "relation_name": f'"{DB}"."{schema}"."{name}"',
        "columns": {},
        "config": {"materialized": "table"},
        "depends_on": {"nodes": list(depends_on)},
        "compiled_code": compiled_code,
        "raw_code": compiled_code,
        "path": f"{name}.sql",
    }


def _cat(unique_id, columns, schema=SCH):
    name = unique_id.split(".")[-1]
    return {
        "unique_id": unique_id,
        "metadata": {"database": DB, "schema": schema, "name": name, "type": "BASE TABLE"},
        "columns": {c: {"type": "varchar", "name": c, "index": i + 1} for i, c in enumerate(columns)},
    }


def _run(tmp_path, nodes, catalog_nodes):
    parent_map = {nid: n["depends_on"]["nodes"] for nid, n in nodes.items()}
    child_map = {nid: [c for c, ps in parent_map.items() if nid in ps] for nid in nodes}
    manifest = {
        "metadata": {"adapter_type": "sqlserver", "dbt_version": "1.8.10"},
        "nodes": nodes,
        "sources": {},
        "parent_map": parent_map,
        "child_map": child_map,
    }
    mp, cp = tmp_path / "manifest.json", tmp_path / "catalog.json"
    mp.write_text(json.dumps(manifest))
    cp.write_text(json.dumps({"nodes": catalog_nodes, "sources": {}}))
    extractor = DbtColumnLineageExtractor(str(mp), str(cp))
    return extractor, extractor.extract_project_lineage()


def _parents(result, node_id, column):
    return {(p["dbt_node"], p["column"]) for p in result["lineage"]["parents"][node_id][column]}


def test_ghost_record_union_in_cte_traces_to_source(tmp_path):
    stg = "model.vault.stg_career"
    hub = "model.vault.HubCareer"
    hub_sql = (
        "with SOURCE as (\n"
        "  select CAST('0000' as char(64)) as [Career_HK]\n"
        "       , CAST('(unknown)' as varchar(128)) as [ACAD_CAREER]\n"
        "  union all\n"
        "  select distinct [Career_HK], [ACAD_CAREER]\n"
        '    from "DV"."stg"."stg_career"\n'
        "), NEW_RECORDS as (\n"
        "  select s.* from SOURCE s\n"
        '  left outer join "DV"."stg"."HubCareer" h on (s.Career_HK = h.Career_HK)\n'
        "  where (h.Career_HK is null)\n"
        ")\n"
        "select * from NEW_RECORDS"
    )
    nodes = {
        stg: _node(stg, "select 'x' as Career_HK, 'y' as ACAD_CAREER"),
        hub: _node(hub, hub_sql, depends_on=[stg]),
    }
    catalog = {
        stg: _cat(stg, ["Career_HK", "ACAD_CAREER"]),
        hub: _cat(hub, ["Career_HK", "ACAD_CAREER"]),
    }
    _, result = _run(tmp_path, nodes, catalog)

    assert result["errors"] == []
    assert _parents(result, hub, "career_hk") == {(stg, "career_hk")}
    assert _parents(result, hub, "acad_career") == {(stg, "acad_career")}


def test_outer_apply_subquery_traces_into_apply(tmp_path):
    land = "model.vault.landing_career"
    stats = "model.vault.load_stats"
    stg = "model.vault.stg_career"
    stg_sql = (
        "select [ACAD_CAREER]\n"
        "     , loadstats.[LOAD_DATE] [LoadDate]\n"
        '  from "DV"."stg"."landing_career" t\n'
        "  outer apply ( select * from \"DV\".\"stg\".\"load_stats\"\n"
        "                where [TABLE_NAME] = 'PS_ACAD_CAR_TBL' ) as loadstats"
    )
    nodes = {
        land: _node(land, "select 1 as ACAD_CAREER"),
        stats: _node(stats, "select 1 as TABLE_NAME, 2 as LOAD_DATE"),
        stg: _node(stg, stg_sql, depends_on=[land, stats]),
    }
    catalog = {
        land: _cat(land, ["ACAD_CAREER"]),
        stats: _cat(stats, ["TABLE_NAME", "LOAD_DATE"]),
        stg: _cat(stg, ["ACAD_CAREER", "LoadDate"]),
    }
    _, result = _run(tmp_path, nodes, catalog)

    assert _parents(result, stg, "loaddate") == {(stats, "load_date")}
    assert _parents(result, stg, "acad_career") == {(land, "acad_career")}


def test_long_union_all_chain_does_not_overflow_the_stack(tmp_path):
    # dbt_utils.date_spine on SQL Server compiles to one SELECT per day.
    spine = " union all\n".join(
        f"select '2000-01-{(i % 28) + 1:02d}' as date_day" for i in range(3000)
    )
    land = "model.vault.landing_term"
    cal = "model.vault.Calendar"
    cal_sql = (
        f"with raw_spine as (\n{spine}\n)\n"
        "select cast(r.date_day as datetime2(7)) as snapshot_date, t.[TERM]\n"
        "  from raw_spine r\n"
        '  cross join "DV"."stg"."landing_term" t'
    )
    nodes = {land: _node(land, "select 1 as TERM"), cal: _node(cal, cal_sql, depends_on=[land])}
    catalog = {land: _cat(land, ["TERM"]), cal: _cat(cal, ["snapshot_date", "TERM"])}
    _, result = _run(tmp_path, nodes, catalog)

    assert result["errors"] == []
    assert result["lineage"]["parents"][cal]["snapshot_date"] == []
    assert _parents(result, cal, "term") == {(land, "term")}


def test_trailing_semicolon_and_comment_still_parse(tmp_path):
    land = "model.vault.landing_term"
    t1 = "model.vault.Term_T1"
    t1_sql = (
        "select s.[TERM] from \"DV\".\"stg\".\"landing_term\" s where s.[SEQ] = 1;\n\n"
        "/*\nHistory:\n2026-07-08  someone  Notes after the statement.\n*/"
    )
    nodes = {land: _node(land, "select 1 as TERM"), t1: _node(t1, t1_sql, depends_on=[land])}
    catalog = {land: _cat(land, ["TERM", "SEQ"]), t1: _cat(t1, ["TERM"])}
    _, result = _run(tmp_path, nodes, catalog)

    assert result["errors"] == []
    assert _parents(result, t1, "term") == {(land, "term")}


def test_model_missing_from_catalog_gets_columns_from_compiled_sql(tmp_path):
    land = "model.vault.landing_career"
    hb = "model.vault.stg_career_HashDiff"
    stg = "model.vault.stg_career"
    hb_sql = (
        "SELECT [_dv_row]\n"
        "     , CONVERT(CHAR(64), HASHBYTES('SHA2_256', CONCAT(\n"
        "         ISNULL(NULLIF(TRIM([ACAD_CAREER]), ''), '^^'), ';',\n"
        "         ISNULL(NULLIF(TRIM([DESCR]), ''), '^^'))), 2) as HashDiff\n"
        '  FROM "DV"."stg"."landing_career" t'
    )
    stg_sql = (
        "SELECT [ACAD_CAREER], [DESCR], hb1.[HashDiff]\n"
        '  FROM "DV"."stg"."landing_career" t\n'
        '  INNER JOIN "DV"."tmp"."stg_career_HashDiff" AS hb1 ON hb1.[_dv_row] = t.[_dv_row]'
    )
    nodes = {
        land: _node(land, "select 1 as _dv_row"),
        hb: _node(hb, hb_sql, depends_on=[land], schema="tmp"),
        stg: _node(stg, stg_sql, depends_on=[land, hb]),
    }
    # The hash builder was dropped by a post-hook, so docs generate never saw it.
    catalog = {
        land: _cat(land, ["_dv_row", "ACAD_CAREER", "DESCR"]),
        stg: _cat(stg, ["ACAD_CAREER", "DESCR", "HashDiff"]),
    }
    extractor, result = _run(tmp_path, nodes, catalog)

    assert hb in extractor.catalog_missing_models
    assert result["errors"] == []
    assert _parents(result, hb, "hashdiff") == {(land, "acad_career"), (land, "descr")}
    assert _parents(result, stg, "hashdiff") == {(hb, "hashdiff")}
    assert _parents(result, stg, "descr") == {(land, "descr")}
