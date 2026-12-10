"""QA L1-6: write REAL engine results documents (run_scenario(...).to_dict()) for the web's engine-document tests.

Synthetic fixtures only (tests/fixtures/synthetic_data.py); no real NREL data. Run from the repo root:

    uv run --extra dev python web/e2e/l1-6-gen-engine-docs.py /tmp/l1-6-docs
    QA_ENGINE_DOCS=/tmp/l1-6-docs npm --prefix web exec -- vitest run src/qa/l1-6-engine-doc.test.tsx

Documents named ``derived_*`` are a real engine document with one documented edit (to reach a shape the engine
writes in another situation, e.g. no 15-minute data, or the planned ``converged: null`` for fixed runs).
"""

from __future__ import annotations

import copy
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from microgrid.community_load.synthetic import run  # noqa: E402
from tests.fixtures.synthetic_data import build_synthetic_dataset  # noqa: E402
from tests.test_run_facade import build_tiny_config  # noqa: E402


def mixed(ds):
    cfg = build_tiny_config(ds)
    cfg["data"].update(temperature_source="timeseries_column", temperature_column="temp_c", temperature_units="C")
    cfg["composition"] = {
        "total_buildings": 4,
        "method": "dirichlet",
        "categories": {
            "mf_small": {"min_fraction": 0.25, "max_fraction": 0.75, "source": "resstock"},
            "office": {"min_fraction": 0.25, "max_fraction": 0.75, "source": "comstock"},
        },
    }
    cfg["archetype_filters"]["comstock"] = {"office": {"building_types": ["SmallOffice", "MediumOffice"]}}
    cfg["archetype_filters"]["resstock"].pop("mf_mid")
    cfg["perturbation"] = {"enabled": True, "max_temporal_shift_hours": 3}
    return cfg


def main(out: Path) -> None:
    out.mkdir(parents=True, exist_ok=True)
    ds = build_synthetic_dataset(out / "_dataset", temperature_column="temp_c")
    docs: dict[str, dict] = {}

    def engine(name, cfg):
        docs[name] = run.run_scenario(cfg).to_dict()

    engine("fixed_mixed", mixed(ds))
    engine("residential_only_no_temperature", build_tiny_config(ds))
    c = mixed(ds)
    c["composition"] = {
        "total_buildings": 2,
        "method": "dirichlet",
        "categories": {"office": {"min_fraction": 1, "max_fraction": 1, "source": "comstock"}},
    }
    c["archetype_filters"]["resstock"] = {}
    engine("commercial_only", c)
    c = mixed(ds)
    c["ensemble"] = {"mode": "fixed", "max_runs": 1}
    engine("single_variation", c)
    c = mixed(ds)
    c["ensemble"] = {"mode": "adaptive", "max_runs": 12, "min_runs": 2, "check_every": 2}
    c["convergence"] = {"lookback_window": 1, "min_stable_window": 1, "epsilon": 10.0}
    engine("adaptive_converged", c)
    c = mixed(ds)
    c["ensemble"] = {"mode": "adaptive", "max_runs": 6, "min_runs": 2, "check_every": 2}
    c["convergence"] = {"lookback_window": 1, "min_stable_window": 1, "epsilon": 1e-12}
    engine("adaptive_not_converged", c)
    c = mixed(ds)
    # adaptive, but no check ever falls due (4 feasible runs, check every 3): converged=false, checks=[]
    c["ensemble"] = {"mode": "adaptive", "max_runs": 4, "min_runs": 4, "check_every": 3}
    engine("adaptive_no_checks", c)

    d = copy.deepcopy(docs["fixed_mixed"])  # what the engine writes when no run carries 15-minute data
    d["results"]["time"]["15min"] = None
    d["results"]["envelopes"]["15min"] = None
    docs["derived_no_15min"] = d
    d = copy.deepcopy(docs["fixed_mixed"])  # the planned engine change for fixed runs
    d["converged"] = None
    d["convergence"]["converged"] = None
    docs["derived_fixed_converged_null"] = d
    d = copy.deepcopy(docs["fixed_mixed"])
    for k in ("scalars", "load_duration", "seasonal_daily", "by_building_type"):
        d["results"].pop(k)
    docs["derived_missing_optional_blocks"] = d
    d = copy.deepcopy(docs["fixed_mixed"])
    bt = d["results"]["by_building_type"]
    d["results"]["by_building_type"] = {("zz_not_in_catalogue" if k == "office" else k): v for k, v in bt.items()}
    docs["derived_unknown_type"] = d

    for name, doc in docs.items():
        (out / f"{name}.json").write_text(json.dumps(doc, allow_nan=False))
    print(f"wrote {len(docs)} documents to {out}")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
