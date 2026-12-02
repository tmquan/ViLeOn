"""rebase.py: IRI columns of earlier tables move to config.ID and nothing else changes."""
import polars as pl
import pytest

from vlonto import config as C
from vlonto import rebase

OLD = "https://example.org/Old/id/"


def test_rebase_table_moves_iri_columns_only():
    df = pl.DataFrame({"qa_id": ["7", "8"], "iri": [OLD + "qa/7", OLD + "qa/8"], "answer_iri": [OLD + "qa/7/answer", OLD + "qa/8/answer"],
                       "url": ["https://thuvienphapluat.vn/a", "https://thuvienphapluat.vn/b"], "n": [1, 2]})
    out, done = rebase.rebase_table(df, "qas", OLD)
    assert out["iri"].to_list() == [C.iri_qa("7"), C.iri_qa("8")] and out["answer_iri"].to_list() == [C.iri_answer("7"), C.iri_answer("8")]
    assert out.columns == df.columns and out.drop("iri", "answer_iri").equals(df.drop("iri", "answer_iri"))
    assert done == {"iri": 2, "answer_iri": 2}
    edges = pl.DataFrame({"src_doc_id": ["1"], "dst_doc_id": ["2"]})
    same, none = rebase.rebase_table(edges, "edges_legal_basis", OLD)
    assert same.equals(edges) and none == {}


def test_rebase_table_stops_on_unexpected_values():
    with pytest.raises(SystemExit):          # an IRI that the build would not write for this id
        rebase.rebase_table(pl.DataFrame({"term_id": ["5"], "iri": [OLD + "term/6"]}), "terms", OLD)
    with pytest.raises(SystemExit):          # an IRI outside the earlier base
        rebase.rebase_table(pl.DataFrame({"term_id": ["5"], "iri": ["https://elsewhere.org/term/5"]}), "terms", OLD)
    with pytest.raises(SystemExit):          # the earlier base in another column
        rebase.rebase_table(pl.DataFrame({"term_id": ["5"], "iri": [OLD + "term/5"], "label_vi": ["see https://example.org/Old/x"]}), "terms", OLD)
    with pytest.raises(SystemExit):          # an IRI column without a rule
        rebase.rebase_table(pl.DataFrame({"x_id": ["5"], "iri": [OLD + "x/5"]}), "edges_change", OLD)
