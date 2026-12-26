from pathlib import Path
import json

ROOT_DIR = Path(__file__).resolve().parent.parent
BASE_DIR = ROOT_DIR / "dashboard"
REPORT_DIR = BASE_DIR / "tiki_market_analytics.Report"
SEMANTIC_DIR = BASE_DIR / "tiki_market_analytics.SemanticModel"


def _tmdl_name(declaration):
    """Name in "'Total Volume Sold' = ..." or "Strategy =": Power BI quotes a name only when it has to."""
    return declaration.split(" =")[0].strip().strip("'")


def test_pbip_files_exist():
    assert (BASE_DIR / "tiki_market_analytics.pbip").exists()
    assert REPORT_DIR.exists()
    assert SEMANTIC_DIR.exists()


def test_pages_metadata_integrity():
    pages_json_path = REPORT_DIR / "definition" / "pages" / "pages.json"
    assert pages_json_path.exists()

    with open(pages_json_path, "r", encoding="utf-8") as f:
        meta = json.load(f)

    assert "pageOrder" in meta
    assert len(meta["pageOrder"]) == 7
    assert meta["activePageName"] == meta["pageOrder"][0]


def test_all_pages_and_visuals():
    pages_dir = REPORT_DIR / "definition" / "pages"
    with open(pages_dir / "pages.json", "r", encoding="utf-8") as f:
        meta = json.load(f)

    total_visuals = 0
    for page_id in meta["pageOrder"]:
        p_dir = pages_dir / page_id
        assert p_dir.exists(), f"Page folder {page_id} missing"

        page_file = p_dir / "page.json"
        assert page_file.exists(), f"page.json in {page_id} missing"
        with open(page_file, "r", encoding="utf-8") as pf:
            pdata = json.load(pf)
            assert pdata["width"] == 1920
            assert pdata["height"] == 1080
            assert len(pdata["displayName"]) > 0

        vis_dir = p_dir / "visuals"
        assert vis_dir.exists(), f"visuals dir in {page_id} missing"
        visual_dirs = list(vis_dir.iterdir())
        assert len(visual_dirs) >= 4, f"Page {page_id} should have at least 4 visuals"

        for vd in visual_dirs:
            vf = vd / "visual.json"
            assert vf.exists(), f"Missing visual.json in {vd}"
            with open(vf, "r", encoding="utf-8") as vfp:
                vdata = json.load(vfp)
                assert "visual" in vdata
                assert "position" in vdata
                assert vdata["position"]["width"] > 0
                assert vdata["position"]["height"] > 0
                assert "visualType" in vdata["visual"]
                total_visuals += 1

    assert total_visuals >= 40, f"Expected at least 40 visuals across 7 pages, found {total_visuals}"


def test_semantic_model_tmdl():
    tables_dir = SEMANTIC_DIR / "definition" / "tables"
    fact_tmdl = (tables_dir / "fact_product_snapshot.tmdl").read_text(encoding="utf-8")
    assert "measure 'Total Estimated Revenue'" in fact_tmdl
    assert "measure 'Total Volume Sold'" in fact_tmdl
    assert "measure 'Average Rating'" in fact_tmdl
    assert "measure 'CR5 Index %'" in fact_tmdl

    reviews_tmdl = (tables_dir / "fact_reviews.tmdl").read_text(encoding="utf-8")
    assert "measure 'Total Reviews'" in reviews_tmdl
    assert "measure 'Positive Review Ratio %'" in reviews_tmdl
    assert "measure 'AfterSales Complaint %'" in reviews_tmdl
    assert "measure 'Hardware Defect %'" in reviews_tmdl


def test_relationships_star_schema():
    rel_path = SEMANTIC_DIR / "definition" / "relationships.tmdl"
    content = rel_path.read_text(encoding="utf-8")
    assert "rel_fact_product_to_dim_product" in content
    assert "rel_fact_product_to_dim_brand" in content
    assert "rel_fact_product_to_dim_seller" in content
    assert "rel_fact_product_to_dim_subcategory" in content
    assert "rel_fact_product_to_dim_date" in content
    assert "rel_fact_reviews_to_dim_product" in content
    assert "rel_fact_reviews_to_dim_date" in content

    # dim_product is SCD Type 2: facts must join on the version key, never on product_id
    blocks = {b.split("\n")[0].split()[-1]: b for b in content.strip().split("\n\n")}
    for rel, fact in [("rel_fact_product_to_dim_product", "fact_product_snapshot"),
                      ("rel_fact_reviews_to_dim_product", "fact_reviews")]:
        assert f"fromColumn: {fact}.product_sk" in blocks[rel]
        assert "toColumn: dim_product.product_sk" in blocks[rel]
    assert "toColumn: dim_product.product_id" not in content
    assert "toColumn: fact_product_snapshot." not in content      # no fact-to-fact relationship


def test_snapshot_measures_use_latest_crawl_day():
    """fact_product_snapshot holds one row per product per day; totals must not add the days up."""
    tmdl = (SEMANTIC_DIR / "definition" / "tables" / "fact_product_snapshot.tmdl").read_text(encoding="utf-8")
    measures = [m for m in tmdl.split("\tmeasure ")[1:]]
    by_name = {_tmdl_name(m.split("\n")[0]): m.split("\n\tcolumn ")[0] for m in measures}
    for name in ["Total Estimated Revenue", "Total Volume Sold", "Average Rating", "Total Active SKUs",
                 "Average Discount Rate %", "Average Review Count"]:
        assert "fact_product_snapshot[date_key] = LatestDay" in by_name[name], name


def test_visual_data_roles_and_theme():
    theme_file = REPORT_DIR / "StaticResources" / "RegisteredResources" / "TikiMarket_Theme.json"
    assert theme_file.exists(), "TikiMarket_Theme.json must exist"

    report_json = json.loads((REPORT_DIR / "definition" / "report.json").read_text(encoding="utf-8"))
    assert "customTheme" in report_json["themeCollection"]
    assert report_json["themeCollection"]["customTheme"]["name"] == "TikiMarket_Theme"

    # Verify visual roles across all pages
    pages_dir = REPORT_DIR / "definition" / "pages"
    for page_folder in pages_dir.glob("*/visuals/*"):
        vis_json = page_folder / "visual.json"
        if not vis_json.exists():
            continue
        vdata = json.loads(vis_json.read_text(encoding="utf-8"))
        vtype = vdata["visual"]["visualType"]
        qs = vdata["visual"].get("query", {}).get("queryState", {})

        if vtype == "treemap":
            assert "Group" in qs, f"Treemap {page_folder.name} must use 'Group' data role"
            assert "Values" in qs
        elif vtype == "scatterChart":
            assert "Category" in qs, f"Scatter {page_folder.name} must use 'Category' data role"
            assert "X" in qs and "Y" in qs
        elif vtype == "tableEx":
            assert "Values" in qs, f"Table {page_folder.name} must use 'Values' data role, not 'Rows'"
        elif vtype == "card":
            assert "Values" in qs
            cat_labels = vdata["visual"].get("objects", {}).get("categoryLabels", [{}])[0]
            show_val = cat_labels.get("properties", {}).get("show", {}).get("expr", {}).get("Literal", {}).get("Value")
            assert show_val == "false", f"Card {page_folder.name} must have categoryLabels show=false"


def _visual(name):
    path = next((REPORT_DIR / "definition" / "pages").glob(f"*/visuals/{name}/visual.json"))
    return json.loads(path.read_text(encoding="utf-8"))


def _fields(node):
    """(kind, entity, property) of every field used by a visual, its sort order and its filters."""
    if isinstance(node, dict):
        for kind in ("Column", "Measure"):
            ref = node.get(kind, {})
            entity = ref.get("Expression", {}).get("SourceRef", {}).get("Entity") if isinstance(ref, dict) else None
            if entity:
                yield kind, entity, ref["Property"]
        for value in node.values():
            yield from _fields(value)
    elif isinstance(node, list):
        for value in node:
            yield from _fields(value)


def test_visuals_only_use_fields_that_exist_in_the_model():
    known = set()
    for tmdl in (SEMANTIC_DIR / "definition" / "tables").glob("*.tmdl"):
        for line in tmdl.read_text(encoding="utf-8").splitlines():
            for kind in ("column", "measure"):
                if line.startswith(f"\t{kind} "):
                    known.add((kind.capitalize(), tmdl.stem, _tmdl_name(line.split(" ", 1)[1])))
    for path in (REPORT_DIR / "definition" / "pages").glob("*/visuals/*/visual.json"):
        used = set(_fields(json.loads(path.read_text(encoding="utf-8"))))
        assert used <= known, f"{path.parent.name}: {used - known}"


def test_tables_do_not_mix_raw_fact_columns_with_several_dimensions():
    """Such a table is evaluated for every combination of values and never finishes loading."""
    for path in (REPORT_DIR / "definition" / "pages").glob("*/visuals/*/visual.json"):
        visual = json.loads(path.read_text(encoding="utf-8"))["visual"]
        if visual["visualType"] != "tableEx":
            continue
        columns = {(e, p) for kind, e, p in _fields(visual["query"]["queryState"]) if kind == "Column"}
        dims = {e for e, _ in columns if e.startswith("dim_")}
        facts = {e for e, _ in columns if e == "fact_product_snapshot"}
        assert not (facts and len(dims) > 1), path.parent.name


def test_action_tables_are_filtered_and_sorted():
    for name, flag in [("table_watch_04", "Is Quality Risk"), ("table_gap_05", "Is Assortment Gap"),
                       ("table_stars_06", "Is Star"), ("table_all_strat_06", "On Latest Day")]:
        visual = _visual(name)
        assert visual["filterConfig"]["filters"][0]["field"]["Measure"]["Property"] == flag
        assert visual["visual"]["query"]["sortDefinition"]["sort"], name
    alerts = _visual("table_alert_01")["visual"]["query"]
    assert ("Column", "alerts", "alert_type") in set(_fields(alerts["queryState"]))
    assert alerts["sortDefinition"]["sort"][0]["direction"] == "Descending"
    # is_official_seller is false for every seller in the crawl
    assert ("Column", "dim_seller", "seller_group") in set(_fields(_visual("donut_seller_03")))


def test_dashboard_keys_are_integers_with_an_unknown_member():
    """
    Power BI types brand/seller/subcategory keys as whole numbers. A text key such as
    'unknown' becomes a blank there and the refresh fails, so the export maps it to -1.
    """
    import pandas as pd
    from dashboard.export_dashboard_data import integer_keys

    dim = integer_keys(pd.DataFrame({
        "seller_id": ["1", "100773", "unknown"],
        "seller_name": ["Tiki Trading", "Smart Trading", "Unknown"],
    }))
    assert dim["seller_id"].tolist() == [1, 100773, -1] and str(dim["seller_id"].dtype) == "int64"

    sub = integer_keys(pd.DataFrame({"subcategory_id": ["1882", ""], "subcategory_name": ["Kitchen", ""]}))
    assert sub.set_index("subcategory_id")["subcategory_name"].to_dict() == {1882: "Kitchen", -1: "Unknown"}

    fact = integer_keys(pd.DataFrame({"seller_id": ["1", "unknown", None], "subcategory_id": ["1882", "", None],
                                      "brand_id": ["7", "8", "9"], "price": [1.0, 2.0, 3.0]}))
    assert fact["seller_id"].tolist() == [1, -1, -1] and fact["subcategory_id"].tolist() == [1882, -1, -1]
    assert len(fact) == 3  # fact rows are never dropped


def test_exported_dashboard_data_has_no_blank_or_orphan_keys():
    """The committed dashboard files must load into the model's many-to-one relationships."""
    import pandas as pd

    data = Path(__file__).resolve().parent.parent / "dashboard" / "data"
    fact = pd.read_csv(data / "fact_product_snapshot.csv")
    product = pd.read_csv(data / "dim_product.csv")
    for key, dim_file in (("brand_id", "dim_brand.csv"), ("seller_id", "dim_seller.csv"),
                          ("subcategory_id", "dim_subcategory.csv")):
        dim = pd.read_csv(data / dim_file)
        assert pd.api.types.is_integer_dtype(dim[key]), f"{dim_file}: {key} is not a whole number"
        assert dim[key].is_unique and dim[key].notna().all()
        assert fact[key].isin(dim[key]).all() and product[key].isin(dim[key]).all()
    assert product["product_sk"].is_unique
    assert fact["product_sk"].isin(product["product_sk"]).all()
