"""Move the identifier columns of KG tables built by an earlier release to the configured identifier base.

Release 2.0.0 keeps the content of release 1.0.0 and changes only the identifier base (config.ID). The KG tables store
the IRI of each node (column `iri`; `answer_iri` in qas) and the RDF export takes its subjects from those columns, so
tables of an earlier release cannot be exported as they are. This step rebases them without the processed corpus:

- every IRI column is computed again from the table's id column with the IRI builders of config.py, as the build does;
- the result must equal the stored value with the earlier base replaced by config.ID, row for row (else it stops);
- no other text column may carry the earlier base (else it stops);
- every table is written as the build writes it (kgbuild.write: Unicode NFC, parquet zstd), tables without an IRI
  column included, and the data dictionary is written by kgbuild.data_dictionary;
- a table that the earlier data dictionary lists but that is not on this machine (the local-only article text, which
  has no IRI column) keeps its entry in the data dictionary.

    python -m vlonto.cli rebase --from-kg <directory of the earlier tables> [--from-id https://tmquan.github.io/VLOnto/id/]

Nothing else changes: same rows, same order, same values in every other column.
"""
import json
import os
import time

import polars as pl

from . import config as C
from . import kgbuild

EARLIER_ID = "https://tmquan.github.io/VLOnto/id/"       # identifier base of releases 0.1.0 and 1.0.0

# table -> ((IRI column, id column, IRI builder of config.py), ...)
IRI_COLUMNS = {
    "documents": (("iri", "doc_id", C.iri_doc),),
    "articles": (("iri", "article_id", C.iri_article),),
    "structure": (("iri", "struct_id", C.iri_struct),),
    "provisions_ref": (("iri", "prov_id", C.iri_prov_ref),),
    "issuers": (("iri", "issuer_id", C.iri_issuer),),
    "areas": (("iri", "area_id", C.iri_area),),
    "changes": (("iri", "change_id", C.iri_change),),
    "courts": (("iri", "court_id", C.iri_court),),
    "decisions": (("iri", "decision_id", C.iri_decision),),
    "qas": (("iri", "qa_id", C.iri_qa), ("answer_iri", "qa_id", C.iri_answer)),
    "terms": (("iri", "term_id", C.iri_term),),
    "news": (("iri", "news_id", C.iri_news),),
    "news_categories": (("iri", "category", C.iri_news_category),),
    "sources": (("iri", "dataset", C.iri_source),),
}


def rebase_table(df, name, from_id):
    """df with its IRI columns under config.ID; raises SystemExit when a value is not what the build would write."""
    spec = IRI_COLUMNS.get(name, ())
    known = {col for col, _, _ in spec}
    unknown = [c for c in df.columns if (c == "iri" or c.endswith("_iri")) and c not in known]
    if unknown:
        raise SystemExit(f"rebase: {name} has IRI column(s) {unknown} without a rule in rebase.IRI_COLUMNS")
    done = {}
    for col, idcol, builder in spec:
        if col not in df.columns:
            raise SystemExit(f"rebase: {name} has no column {col}")
        if df[col].null_count() or df[idcol].null_count():
            raise SystemExit(f"rebase: {name}.{col} or {name}.{idcol} has null values")
        outside = df.height - int(df[col].str.starts_with(from_id).sum())
        if outside:
            raise SystemExit(f"rebase: {outside:,} values of {name}.{col} do not start with {from_id}")
        built = df[idcol].map_elements(builder, return_dtype=pl.Utf8)
        moved = pl.Series([C.ID + v[len(from_id):] for v in df[col].to_list()], dtype=pl.Utf8)
        differ = int((built != moved).sum())
        if differ:
            raise SystemExit(f"rebase: {differ:,} values of {name}.{col} are not config.{builder.__name__}({idcol})")
        df = df.with_columns(built.alias(col))
        done[col] = df.height
    earlier_root = from_id[:-len("id/")] if from_id.endswith("id/") else from_id
    if earlier_root != C.ID[:-len("id/")]:
        for c, t in df.schema.items():
            if t == pl.Utf8:
                n = int(df[c].str.contains(earlier_root, literal=True).fill_null(False).sum())
                if n:
                    raise SystemExit(f"rebase: {n:,} values of {name}.{c} still carry {earlier_root}")
    return df, done


def rebase_all(from_kg, from_id=EARLIER_ID):
    """Rebase the tables of `from_kg` (a directory with *.parquet and data_dictionary.json of an earlier release) into
    config.KG and write the data dictionary and reports/rebase_report.json."""
    t0 = time.time()
    from_kg = os.path.abspath(from_kg)
    if from_kg == os.path.abspath(C.KG):
        raise SystemExit("rebase: --from-kg must not be the output directory " + C.rel(C.KG))
    if not from_id.endswith("/"):
        raise SystemExit("rebase: --from-id must end with '/'")
    with open(os.path.join(from_kg, "data_dictionary.json"), encoding="utf-8") as fh:
        earlier = json.load(fh)
    rep = {"version": C.VERSION, "release": C.RELEASE, "build_date": C.BUILD_DATE, "courts_included": C.INCLUDE_COURTS,
           "sources": list(C.SOURCES), "deferred_sources": list(C.DEFERRED_SOURCES),
           "rebased": {"from_id": from_id, "to_id": C.ID, "iri_values": {}, "carried_tables": []}, "files": {}}
    os.makedirs(C.KG, exist_ok=True)
    for name, meta in earlier.items():                  # the order of the earlier build
        local = os.path.dirname(meta["path"]) == C.rel(C.KG_LOCAL)
        src = os.path.join(from_kg, name + ".parquet")
        if not os.path.exists(src):
            if not local or any(c["name"] == "iri" or c["name"].endswith("_iri") for c in meta["columns"]):
                raise SystemExit(f"rebase: {name}.parquet is missing in {from_kg}")
            rep["files"][name] = {"rows": meta["rows"], "bytes": meta["bytes"], "path": os.path.join(C.KG_LOCAL, name + ".parquet"),
                                  "columns": [c["name"] for c in meta["columns"]], "carried": meta}
            rep["rebased"]["carried_tables"].append(name)
            print(f"  kept the entry of {name} (local only, not on this machine)", flush=True)
            continue
        df = pl.read_parquet(src)
        if df.height != meta["rows"] or df.columns != [c["name"] for c in meta["columns"]]:
            raise SystemExit(f"rebase: {name}.parquet does not match its entry in the earlier data dictionary")
        df, done = rebase_table(df, name, from_id)
        for col, n in done.items():
            rep["rebased"]["iri_values"][f"{name}.{col}"] = n
        kgbuild.write(df, name, rep, local=local)
    kgbuild.data_dictionary(rep)
    rep["rebased"]["iri_values_total"] = sum(rep["rebased"]["iri_values"].values())
    rep["wall_total_s"] = round(time.time() - t0, 1)
    os.makedirs(C.REPORTS, exist_ok=True)
    with open(os.path.join(C.REPORTS, "rebase_report.json"), "w", encoding="utf-8") as fh:
        json.dump(rep, fh, ensure_ascii=False, indent=1, default=str)
    print(f"rebase done in {rep['wall_total_s']} s", flush=True)
    return rep
