"""Static checks on the dbt documentation and the exposure (step 17).

`dbt docs generate` happily builds a site full of empty descriptions, and
a typo in doc('...') only shows up when dbt parses the project. These
checks read the files and keep the docs complete as models are added.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests.test_dbt_staging import sql_without_comments

yaml = pytest.importorskip("yaml")

DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"
MODELS_DIR = DBT_DIR / "models"
DOCS_MD = MODELS_DIR / "docs.md"
EXPOSURES_YML = MODELS_DIR / "exposures.yml"
ANALYSES_DIR = DBT_DIR / "analyses"

_DOCS_BLOCK = re.compile(r"\{%\s*docs\s+(\w+)\s*%\}")
_DOC_CALL = re.compile(r"doc\('(\w+)'\)")
_REF = re.compile(r"ref\('(\w+)'\)")


def load(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def property_files() -> list[Path]:
    return sorted([*MODELS_DIR.rglob("*.yml"), *(DBT_DIR / "seeds").glob("*.yml")])


def model_names() -> set[str]:
    return {path.stem for path in MODELS_DIR.rglob("*.sql")}


def documented_nodes() -> list[tuple[str, dict]]:
    """(label, node) for every model, seed and source table in the YAML files."""
    nodes = []
    for path in property_files():
        spec = load(path)
        for kind in ("models", "seeds"):
            nodes += [(f"{kind}:{node['name']}", node) for node in spec.get(kind, [])]
        for source in spec.get("sources", []):
            nodes.append((f"source:{source['name']}", source))
            nodes += [(f"source:{source['name']}.{t['name']}", t) for t in source["tables"]]
    return nodes


def test_doc_patterns():
    assert _DOCS_BLOCK.findall("{% docs a_b %}x{% enddocs %}{%docs c%}") == ["a_b", "c"]
    assert _DOC_CALL.findall("\"{{ doc('loaded_at') }}\"") == ["loaded_at"]


def test_every_model_is_documented():
    documented = {label.split(":")[1] for label, _ in documented_nodes() if label.startswith("models:")}
    assert model_names() == documented


@pytest.mark.parametrize("label,node", documented_nodes(), ids=lambda v: v if isinstance(v, str) else "")
def test_every_node_and_column_has_a_description(label, node):
    assert str(node.get("description", "")).strip(), f"{label} has no description"
    for column in node.get("columns", []):
        assert str(column.get("description", "")).strip(), f"{label}.{column['name']} has no description"


def test_every_doc_reference_has_a_docs_block():
    blocks = _DOCS_BLOCK.findall(DOCS_MD.read_text(encoding="utf-8"))
    assert len(blocks) == len(set(blocks)), "duplicate docs block names"
    used = {name for path in property_files() for name in _DOC_CALL.findall(path.read_text(encoding="utf-8"))}
    assert used, "expected the YAML files to reuse docs blocks"
    assert used <= set(blocks), f"missing docs blocks: {sorted(used - set(blocks))}"
    # __overview__ is used by dbt itself, every other block should be used.
    assert set(blocks) - used == {"__overview__"}


def test_exposure_depends_on_existing_models():
    (exposure,) = load(EXPOSURES_YML)["exposures"]
    refs = [_REF.fullmatch(dep).group(1) for dep in exposure["depends_on"]]
    assert refs and set(refs) <= model_names()
    assert exposure["type"] in {"dashboard", "notebook", "analysis", "ml", "application"}
    assert exposure["maturity"] in {"low", "medium", "high"}
    # No contact details in the repo: the owner is a name only.
    assert set(exposure["owner"]) == {"name"}


def test_exposure_lists_every_model_its_analysis_uses():
    (exposure,) = load(EXPOSURES_YML)["exposures"]
    sql = sql_without_comments((ANALYSES_DIR / f"{exposure['name']}.sql").read_text(encoding="utf-8"))
    used = set(_REF.findall(sql))
    assert used == {_REF.fullmatch(dep).group(1) for dep in exposure["depends_on"]}


def test_project_persists_docs_and_knows_the_analyses_folder():
    project = load(DBT_DIR / "dbt_project.yml")
    assert project["analysis-paths"] == ["analyses"]
    assert project["models"]["weather_elt"]["+persist_docs"] == {"relation": True, "columns": True}
