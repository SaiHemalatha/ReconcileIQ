"""
ReconcileIQ — Phase 9 Anomaly Injection
Piece 1: Scenario configuration loader + STATIC validation.

Scope of THIS module (deliberately narrow):
  * Load a scenario YAML (e.g. config/scenarios/scenario_a.yaml).
  * Resolve + load the baseline config it references
    (baseline_reference.config_path, e.g. config/baseline_config.yaml).
  * Parse monetary / tolerance values as Decimal (never binary float).
  * Run purely static, offline validations.

Two validation layers:
  * GENERIC checks apply to every scenario (structure, seed, dates, type/order
    uniqueness, integer non-negative counts, boolean typing, band ordering /
    non-overlap / capacity, Decimal tolerance ordering, SLA-hour bounds,
    baseline-owned settings, declared-totals internal consistency).
  * PROFILE checks apply only when scenario.id matches a known profile
    (e.g. "scenario_a"): locked existing/synthetic/total counts, the exact
    anomaly set + assignment order, per-anomaly category XOR, and explicit
    synthetic-namespace capacity (including logical-anchor namespaces).
    Scenario B (and others) get their own profiles later without touching the
    generic layer.

Explicitly OUT OF SCOPE here (belongs to the later read-only DB preflight):
  * Actual working-population row counts.
  * Synthetic ID / txn-ref collisions against real baseline data.
  * Orphan txn refs being globally nonexistent.
  * Pristine healthy-template rows actually existing.

No database connection is opened. No rows are materialized. Nothing is written.
Path resolution is working-directory independent.
"""

from __future__ import annotations

import sys
from dataclasses import dataclass, field
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from itertools import combinations
from pathlib import Path
from typing import Any


import yaml


# --------------------------------------------------------------------------- #
# YAML loading with Decimal-typed floats (no binary float for money/tolerance)
# --------------------------------------------------------------------------- #
class DecimalSafeLoader(yaml.SafeLoader):
    """SafeLoader that constructs YAML floats as Decimal from their raw text.

    Building Decimal from the node's original string avoids the binary-float
    round-trip entirely (0.01 -> Decimal('0.01'), never Decimal(0.01)).
    """


def _construct_decimal(loader: yaml.SafeLoader, node: yaml.nodes.ScalarNode) -> Decimal:
    raw = loader.construct_scalar(node)
    text = str(raw).strip().lower()
    if text in (".inf", "+.inf"):
        return Decimal("Infinity")
    if text == "-.inf":
        return Decimal("-Infinity")
    if text == ".nan":
        return Decimal("NaN")
    try:
        return Decimal(str(raw))
    except InvalidOperation as exc:  # pragma: no cover - defensive
        raise yaml.constructor.ConstructorError(
            None, None, f"cannot parse float as Decimal: {raw!r}", node.start_mark
        ) from exc


DecimalSafeLoader.add_constructor("tag:yaml.org,2002:float", _construct_decimal)


# --------------------------------------------------------------------------- #
# Generic (scenario-agnostic) constants
# --------------------------------------------------------------------------- #
REQUIRED_TOP_LEVEL_SECTIONS = (
    "scenario",
    "baseline_reference",
    "determinism",
    "scope",
    "reconciliation_assumptions",
    "synthetic_namespaces",
    "synthetic_row_template",
    "anomalies",
    "controls",
    "totals",
    "guards",
    "ground_truth_identity",
)

# The three reserved NUMERIC bands whose integer ranges must not overlap.
RESERVED_NUMERIC_BANDS = (
    "orphan_settlement_ids",
    "invalid_reference_settlement_ids",
    "orphan_txn_refs",
)

# Baseline-owned settings, accessed EXPLICITLY at the top level of
# baseline_config.yaml (no deep search: a same-named key elsewhere must not
# silently satisfy the contract). These are the REAL baseline key names.
BASELINE_REQUIRED_KEYS = (
    "settlement_sla_hours",
    "settlement_currency",
    "eligible_transaction_types",
)


# --------------------------------------------------------------------------- #
# Per-scenario profiles (locked, scenario-specific expectations)
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class ScenarioProfile:
    scenario_id: str
    existing_case_claims: int
    synthetic_events: int
    total_gt_events: int
    # order (int) -> anomaly type (str), the exact locked assignment order
    expected_order: dict[int, str]
    require_category_xor: bool
    # anomaly type -> namespaces it consumes (capacity must cover its count)
    namespace_consumption: dict[str, tuple[str, ...]]


SCENARIO_PROFILES: dict[str, ScenarioProfile] = {
    "scenario_a": ScenarioProfile(
        scenario_id="scenario_a",
        existing_case_claims=7000,
        synthetic_events=1000,
        total_gt_events=8000,
        expected_order={
            1: "DUPLICATE_TRANSACTION",
            2: "DUPLICATE_SETTLEMENT",
            3: "AMOUNT_MISMATCH",
            4: "LATE_SETTLEMENT",
            5: "SETTLEMENT_FAILED",
            6: "PENDING_BEYOND_SLA",
            7: "MISSING_SETTLEMENT",
            8: "INVALID_REFERENCE",
            9: "ORPHAN_SETTLEMENT",
        },
        require_category_xor=True,
        namespace_consumption={
            "ORPHAN_SETTLEMENT": (
                "orphan_settlement_ids",
                "orphan_txn_refs",
                "orphan_logical_anchors",
            ),
            "INVALID_REFERENCE": (
                "invalid_reference_settlement_ids",
                "invalid_reference_malformed_refs",
            ),
        },
    )
}


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class Band:
    name: str
    prefix: str | None
    start: int
    end: int

    @property
    def capacity(self) -> int:
        return self.end - self.start + 1


@dataclass
class AnomalySpec:
    type: str
    order: int
    count: int
    consumes_transaction_claim: bool
    synthetic: bool
    raw: dict[str, Any]


@dataclass
class ScenarioConfig:
    scenario_id: str
    scenario_path: Path
    baseline_path: Path
    data: dict[str, Any]
    baseline_data: dict[str, Any]
    anomalies: list[AnomalySpec]
    bands: dict[str, Band]
    amount_tolerance_assumed: Decimal
    effective_seed: int
    scope_start: date
    scope_end: date
    baseline_settings: dict[str, Any]
    profile: ScenarioProfile | None
    report: list[str] = field(default_factory=list)


class ScenarioConfigError(ValueError):
    """Raised when static validation fails; carries all accumulated errors."""

    def __init__(self, errors: list[str], report: list[str] | None = None) -> None:
        self.errors = list(errors)
        self.report = list(report or [])
        body = "\n".join(f"  - {e}" for e in self.errors)
        super().__init__(f"scenario config failed static validation:\n{body}")


# --------------------------------------------------------------------------- #
# Small helpers
# --------------------------------------------------------------------------- #
def _is_int(x: Any) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def _as_decimal(x: Any) -> Decimal:
    if isinstance(x, Decimal):
        return x
    if isinstance(x, bool):
        raise TypeError("bool is not a valid monetary value")
    return Decimal(str(x))


def _load_yaml(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.load(fh, Loader=DecimalSafeLoader)
    if not isinstance(data, dict):
        raise ScenarioConfigError([f"{path}: top-level YAML is not a mapping"])
    return data


def _resolve_baseline_path(
    scenario_file: Path, config_path: str, override: str | Path | None
) -> Path:
    """Resolve baseline_reference.config_path independently of the CWD.

    First match wins:
      1. explicit override argument;
      2. absolute config_path as-is;
      3. the first ancestor of the scenario file under which config_path
         resolves to an existing file (handles arbitrary repo depth);
      4. fall back to the nearest ancestor containing a .git dir, so a
         'not found' error points at a sensible location.
    """
    if override is not None:
        return Path(override).expanduser().resolve()
    p = Path(config_path)
    if p.is_absolute():
        return p.resolve()
    for ancestor in [scenario_file.parent, *scenario_file.parents]:
        candidate = ancestor / p
        if candidate.is_file():
            return candidate.resolve()
    for ancestor in scenario_file.parents:
        if (ancestor / ".git").exists():
            return (ancestor / p).resolve()
    return (scenario_file.parent / p).resolve()


def _parse_date(value: Any, field_name: str, errors: list[str]) -> date | None:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return datetime.strptime(value.strip(), "%Y-%m-%d").date()
        except ValueError:
            errors.append(f"scope.{field_name} is not a valid YYYY-MM-DD date: {value!r}")
            return None
    errors.append(f"scope.{field_name} has unexpected type: {type(value).__name__}")
    return None


# --------------------------------------------------------------------------- #
# Builders
# --------------------------------------------------------------------------- #
def _build_bands(ns: Any, errors: list[str]) -> dict[str, Band]:
    bands: dict[str, Band] = {}
    if not isinstance(ns, dict):
        errors.append("synthetic_namespaces is not a mapping")
        return bands
    for name, spec in ns.items():
        if not isinstance(spec, dict):
            errors.append(f"synthetic_namespaces.{name} is not a mapping")
            continue
        start, end, prefix = spec.get("start"), spec.get("end"), spec.get("prefix")
        if not _is_int(start) or not _is_int(end):
            errors.append(
                f"band '{name}': start/end must be integers (got start={start!r}, end={end!r})"
            )
            continue
        bands[name] = Band(name=name, prefix=prefix, start=start, end=end)
    return bands


def _build_anomalies(items: Any, errors: list[str]) -> list[AnomalySpec]:
    """Build anomaly specs with STRICT boolean typing (no bool() coercion)."""
    specs: list[AnomalySpec] = []
    if not isinstance(items, list):
        errors.append("anomalies is not a list")
        return specs
    for i, item in enumerate(items):
        if not isinstance(item, dict):
            errors.append(f"anomalies[{i}] is not a mapping")
            continue

        atype = item.get("type")
        order = item.get("order")
        count = item.get("count")
        if not isinstance(atype, str) or not atype:
            errors.append(f"anomalies[{i}] missing valid 'type'")
            atype = f"<anomalies[{i}]>"
        if not _is_int(order):
            errors.append(f"anomaly {atype}: 'order' must be an integer (got {order!r})")
            order = -1
        if not _is_int(count):
            errors.append(f"anomaly {atype}: 'count' must be an integer (got {count!r})")
            count = -1

        # STRICT booleans: if present, must be a genuine YAML bool. Absence -> False.
        consumes = False
        if "consumes_transaction_claim" in item:
            v = item["consumes_transaction_claim"]
            if isinstance(v, bool):
                consumes = v
            else:
                errors.append(
                    f"anomaly {atype}: consumes_transaction_claim must be a boolean "
                    f"(got {type(v).__name__} {v!r})"
                )
        synthetic = False
        if "synthetic" in item:
            v = item["synthetic"]
            if isinstance(v, bool):
                synthetic = v
            else:
                errors.append(
                    f"anomaly {atype}: synthetic must be a boolean "
                    f"(got {type(v).__name__} {v!r})"
                )

        specs.append(AnomalySpec(atype, order, count, consumes, synthetic, item))
    return specs


# --------------------------------------------------------------------------- #
# GENERIC validators (every scenario)
# --------------------------------------------------------------------------- #
def _v_anomaly_identity(anoms: list[AnomalySpec], errors: list[str], report: list[str]) -> None:
    types = [a.type for a in anoms]
    dupe_types = sorted({t for t in types if types.count(t) > 1})
    if dupe_types:
        errors.append(f"duplicate anomaly type(s): {', '.join(dupe_types)}")
    else:
        report.append(f"anomaly types unique ({len(types)} types)")

    orders = [a.order for a in anoms if _is_int(a.order) and a.order >= 0]
    if len(orders) != len(set(orders)):
        seen: set[int] = set()
        dups: set[int] = set()
        for o in orders:
            dups.add(o) if o in seen else seen.add(o)
        errors.append(f"duplicate anomaly order value(s): {sorted(dups)}")
    else:
        report.append(f"anomaly order values unique + deterministic ({sorted(orders)})")

    for a in anoms:
        if _is_int(a.count) and a.count < 0:
            errors.append(f"anomaly {a.type}: count must be non-negative (got {a.count})")


def _v_declared_totals_consistency(
    anoms: list[AnomalySpec], totals_block: Any, errors: list[str]
) -> None:
    """Any scenario declaring a totals: block must be internally consistent."""
    if not isinstance(totals_block, dict):
        return

    def _valid(a: AnomalySpec) -> bool:
        return _is_int(a.count) and a.count >= 0

    computed = {
        "existing_case_claims": sum(
            a.count for a in anoms if a.consumes_transaction_claim and _valid(a)
        ),
        "synthetic_events": sum(a.count for a in anoms if a.synthetic and _valid(a)),
        "positive_ground_truth_events": sum(a.count for a in anoms if _valid(a)),
    }
    for key, value in computed.items():
        stated = totals_block.get(key)
        if stated is not None and _is_int(stated) and stated != value:
            errors.append(f"totals.{key} declares {stated} but computed sum is {value}")


def _v_bands(bands: dict[str, Band], errors: list[str], report: list[str]) -> None:
    for name, b in bands.items():
        if b.start < 1:
            errors.append(f"band '{name}': start must be >= 1 (got {b.start})")
        if b.end < b.start:
            errors.append(f"band '{name}': end < start ({b.end} < {b.start})")
        else:
            report.append(f"band '{name}': [{b.start}..{b.end}] capacity={b.capacity}")

    present = [(n, bands[n]) for n in RESERVED_NUMERIC_BANDS if n in bands]
    missing = [n for n in RESERVED_NUMERIC_BANDS if n not in bands]
    if missing:
        errors.append(f"reserved numeric band(s) missing: {', '.join(missing)}")
    for (na, a), (nb, b) in combinations(present, 2):
        if a.start <= b.end and b.start <= a.end:
            errors.append(
                f"reserved numeric bands overlap: '{na}' [{a.start}..{a.end}] "
                f"and '{nb}' [{b.start}..{b.end}]"
            )
    if len(present) == len(RESERVED_NUMERIC_BANDS) and not missing:
        report.append("reserved numeric bands do not overlap")


def _v_band_capacity_generic(
    anoms: list[AnomalySpec], bands: dict[str, Band], errors: list[str], report: list[str]
) -> None:
    """Validate *_band references + capacity for all synthetic anomalies."""
    for a in anoms:
        if not a.synthetic:
            continue
        for key, val in a.raw.items():
            if key.endswith("_band") and isinstance(val, str):
                band = bands.get(val)
                if band is None:
                    errors.append(f"anomaly {a.type}: references unknown band '{val}'")
                elif _is_int(a.count) and a.count > band.capacity:
                    errors.append(
                        f"anomaly {a.type}: count {a.count} exceeds band '{val}' "
                        f"capacity {band.capacity}"
                    )


def _v_tolerance_ordering(
    anoms: list[AnomalySpec], recon_block: Any, errors: list[str], report: list[str]
) -> None:
    tol_raw = recon_block.get("amount_tolerance_assumed") if isinstance(recon_block, dict) else None
    if tol_raw is None:
        errors.append("reconciliation_assumptions.amount_tolerance_assumed is missing")
        return
    try:
        tol = _as_decimal(tol_raw)
    except (TypeError, InvalidOperation):
        errors.append(f"amount_tolerance_assumed is not numeric: {tol_raw!r}")
        return

    mismatch = next((a for a in anoms if a.type == "AMOUNT_MISMATCH"), None)
    if mismatch is None:
        return  # exact-set check (profile) handles a missing AMOUNT_MISMATCH
    delta_raw = mismatch.raw.get("min_abs_delta")
    if delta_raw is None:
        errors.append("AMOUNT_MISMATCH.min_abs_delta is missing")
        return
    try:
        delta = _as_decimal(delta_raw)
    except (TypeError, InvalidOperation):
        errors.append(f"AMOUNT_MISMATCH.min_abs_delta is not numeric: {delta_raw!r}")
        return
    if not (delta > tol):
        errors.append(f"min_abs_delta ({delta}) must be > amount_tolerance_assumed ({tol})")
    else:
        report.append(f"min_abs_delta ({delta}) > amount_tolerance_assumed ({tol})  [Decimal]")


def _v_sla_hours(anoms: list[AnomalySpec], errors: list[str], report: list[str]) -> None:
    checked = 0
    for a in anoms:
        lo = a.raw.get("min_hours_past_sla")
        hi = a.raw.get("max_hours_past_sla")
        if lo is None and hi is None:
            continue
        if not _is_int(lo) or not _is_int(hi):
            errors.append(
                f"anomaly {a.type}: min/max_hours_past_sla must be integers (got {lo!r}, {hi!r})"
            )
            continue
        ok = True
        if lo < 1:
            errors.append(f"anomaly {a.type}: min_hours_past_sla must be >= 1 (got {lo})")
            ok = False
        if hi < lo:
            errors.append(
                f"anomaly {a.type}: max_hours_past_sla ({hi}) < min_hours_past_sla ({lo})"
            )
            ok = False
        if ok:
            checked += 1
    if checked:
        report.append(f"SLA-hour bounds valid (>=1, min<=max) for {checked} anomalies")


def _v_baseline_settings(
    baseline_data: dict[str, Any], errors: list[str], report: list[str]
) -> dict[str, Any]:
    """Explicit top-level access to the real baseline contract keys."""
    found: dict[str, Any] = {}
    for key in BASELINE_REQUIRED_KEYS:
        if key not in baseline_data:
            errors.append(
                f"baseline config missing required top-level setting: '{key}'"
            )
            continue
        found[key] = baseline_data[key]
        report.append(f"baseline supplies '{key}': {baseline_data[key]!r}")

    sla = found.get("settlement_sla_hours")
    if sla is not None and not (
        isinstance(sla, (int, float, Decimal)) and not isinstance(sla, bool) and sla > 0
    ):
        errors.append(f"baseline settlement_sla_hours must be a positive number (got {sla!r})")
    cur = found.get("settlement_currency")
    if cur is not None and not (isinstance(cur, str) and cur.strip()):
        errors.append(f"baseline settlement_currency must be a non-empty string (got {cur!r})")
    types = found.get("eligible_transaction_types")
    if types is not None and not (isinstance(types, list) and len(types) > 0):
        errors.append(
            f"baseline eligible_transaction_types must be a non-empty list (got {types!r})"
        )
    return found


# --------------------------------------------------------------------------- #
# PROFILE validators (scenario-specific; only when scenario.id has a profile)
# --------------------------------------------------------------------------- #
def _v_profile_synthetic_bindings(
    profile: ScenarioProfile, anoms: list[AnomalySpec], errors: list[str], report: list[str]
) -> None:
    """Validate exact synthetic-anomaly field bindings for a profiled scenario.
    
    For Scenario A: INVALID_REFERENCE and ORPHAN_SETTLEMENT have hardcoded expected
    band references and case anchors. Any deviation is an error.
    """
    by_type = {a.type: a for a in anoms}

    # INVALID_REFERENCE: exact band bindings
    invref = by_type.get("INVALID_REFERENCE")
    if invref is not None:
        expected = {
            "settlement_id_band": "invalid_reference_settlement_ids",
            "reference_band": "invalid_reference_malformed_refs",
            "case_anchor": "malformed_ref",
        }
        for field, expected_val in expected.items():
            actual = invref.raw.get(field)
            if actual != expected_val:
                errors.append(
                    f"[{profile.scenario_id}] INVALID_REFERENCE.{field} = {actual!r}, "
                    f"expected {expected_val!r}"
                )
            else:
                report.append(
                    f"[{profile.scenario_id}] INVALID_REFERENCE.{field} = {actual!r} (locked)"
                )

    # ORPHAN_SETTLEMENT: exact band bindings
    orphan = by_type.get("ORPHAN_SETTLEMENT")
    if orphan is not None:
        expected = {
            "settlement_id_band": "orphan_settlement_ids",
            "txn_ref_band": "orphan_txn_refs",
            "case_anchor": "orphan_logical_anchor",
        }
        for field, expected_val in expected.items():
            actual = orphan.raw.get(field)
            if actual != expected_val:
                errors.append(
                    f"[{profile.scenario_id}] ORPHAN_SETTLEMENT.{field} = {actual!r}, "
                    f"expected {expected_val!r}"
                )
            else:
                report.append(
                    f"[{profile.scenario_id}] ORPHAN_SETTLEMENT.{field} = {actual!r} (locked)"
                )


def _v_profile_ground_truth_identity(
    profile: ScenarioProfile, data: dict[str, Any], errors: list[str], report: list[str]
) -> None:
    """Validate locked ground-truth identity format and flags for a profiled scenario."""
    gti = data.get("ground_truth_identity", {})
    if not isinstance(gti, dict):
        errors.append(
            f"[{profile.scenario_id}] ground_truth_identity must be a mapping"
        )
        return

    # business_case_id_format
    expected_format = "GT1|<ANOMALY_TYPE>|<CASE_ANCHOR>|<EFFECTIVE_SEED>"
    actual_format = gti.get("business_case_id_format")
    if actual_format != expected_format:
        errors.append(
            f"[{profile.scenario_id}] ground_truth_identity.business_case_id_format = "
            f"{actual_format!r}, expected {expected_format!r}"
        )
    else:
        report.append(f"[{profile.scenario_id}] business_case_id_format = {expected_format!r} (locked)")

    # run_id_concatenated must be False
    actual_concat = gti.get("run_id_concatenated")
    if actual_concat is not False:
        errors.append(
            f"[{profile.scenario_id}] ground_truth_identity.run_id_concatenated = "
            f"{actual_concat!r}, expected False"
        )
    else:
        report.append(f"[{profile.scenario_id}] run_id_concatenated = False (locked)")


def _v_profile(
    profile: ScenarioProfile,
    anoms: list[AnomalySpec],
    bands: dict[str, Band],
    errors: list[str],
    report: list[str],
) -> None:
    def _valid(a: AnomalySpec) -> bool:
        return _is_int(a.count) and a.count >= 0

    # locked sums
    existing_sum = sum(a.count for a in anoms if a.consumes_transaction_claim and _valid(a))
    synthetic_sum = sum(a.count for a in anoms if a.synthetic and _valid(a))
    total_sum = sum(a.count for a in anoms if _valid(a))
    for label, got, want in (
        ("existing-case claims", existing_sum, profile.existing_case_claims),
        ("synthetic events", synthetic_sum, profile.synthetic_events),
        ("total ground-truth events", total_sum, profile.total_gt_events),
    ):
        if got != want:
            errors.append(f"[{profile.scenario_id}] {label} sum = {got}, expected {want}")
        else:
            report.append(f"[{profile.scenario_id}] {label} sum = {got}")

    # exact anomaly set
    actual_types = {a.type for a in anoms}
    expected_types = set(profile.expected_order.values())
    unexpected = sorted(actual_types - expected_types)
    absent = sorted(expected_types - actual_types)
    if unexpected:
        errors.append(f"[{profile.scenario_id}] unexpected anomaly type(s): {', '.join(unexpected)}")
    if absent:
        errors.append(f"[{profile.scenario_id}] missing anomaly type(s): {', '.join(absent)}")
    if not unexpected and not absent:
        report.append(f"[{profile.scenario_id}] anomaly set matches locked suite ({len(expected_types)})")

    # locked assignment order (per-type)
    order_by_type = {a.type: a.order for a in anoms}
    order_ok = True
    for order, typ in profile.expected_order.items():
        actual = order_by_type.get(typ)
        if actual is not None and actual != order:
            errors.append(
                f"[{profile.scenario_id}] {typ}: order {actual}, expected {order}"
            )
            order_ok = False
    if order_ok and not absent and not unexpected:
        report.append(f"[{profile.scenario_id}] assignment order matches locked sequence")

    # category XOR: exactly one of consumes / synthetic per anomaly
    if profile.require_category_xor:
        xor_ok = True
        for a in anoms:
            n = int(a.consumes_transaction_claim) + int(a.synthetic)
            if n != 1:
                errors.append(
                    f"[{profile.scenario_id}] {a.type}: must be exactly one category "
                    f"(consumes={a.consumes_transaction_claim}, synthetic={a.synthetic})"
                )
                xor_ok = False
        if xor_ok:
            report.append(f"[{profile.scenario_id}] every anomaly is exactly one category (XOR)")

    # explicit synthetic-namespace capacity (incl. logical-anchor namespaces)
    count_by_type = {a.type: a.count for a in anoms}
    for typ, namespaces in profile.namespace_consumption.items():
        cnt = count_by_type.get(typ)
        if cnt is None or not _is_int(cnt):
            continue
        for ns in namespaces:
            band = bands.get(ns)
            if band is None:
                errors.append(f"[{profile.scenario_id}] {typ}: unknown namespace '{ns}'")
            elif cnt > band.capacity:
                errors.append(
                    f"[{profile.scenario_id}] {typ}: count {cnt} exceeds namespace "
                    f"'{ns}' capacity {band.capacity}"
                )
            else:
                report.append(
                    f"[{profile.scenario_id}] {typ}: count {cnt} fits '{ns}' "
                    f"(capacity {band.capacity})"
                )


# --------------------------------------------------------------------------- #
# Public entry point
# --------------------------------------------------------------------------- #
def load_scenario(
    scenario_path: str | Path, baseline_path: str | Path | None = None
) -> ScenarioConfig:
    """Load + statically validate a scenario config and its baseline reference.

    Raises ScenarioConfigError (with all accumulated errors) on failure.
    Returns a ScenarioConfig on success. No database access occurs.
    """
    scenario_file = Path(scenario_path).expanduser().resolve()
    errors: list[str] = []
    report: list[str] = []

    if not scenario_file.is_file():
        raise ScenarioConfigError([f"scenario file not found: {scenario_file}"])

    data = _load_yaml(scenario_file)
    report.append(f"loaded scenario: {scenario_file}")

    missing_sections = [s for s in REQUIRED_TOP_LEVEL_SECTIONS if s not in data]
    if missing_sections:
        errors.append(f"missing top-level section(s): {', '.join(missing_sections)}")
    else:
        report.append(f"top-level sections present ({len(REQUIRED_TOP_LEVEL_SECTIONS)})")

    # scenario id + profile
    scenario_block = data.get("scenario", {})
    scenario_id = scenario_block.get("id") if isinstance(scenario_block, dict) else None
    if not isinstance(scenario_id, str) or not scenario_id:
        errors.append("scenario.id is missing or not a string")
        scenario_id = "<unknown>"
    profile = SCENARIO_PROFILES.get(scenario_id)
    if profile is not None:
        report.append(f"scenario.id = '{scenario_id}' (profile: applied)")
    else:
        report.append(f"scenario.id = '{scenario_id}' (profile: none; generic checks only)")

    # effective_seed: present and integer
    determinism = data.get("determinism", {})
    effective_seed = determinism.get("effective_seed") if isinstance(determinism, dict) else None
    if not _is_int(effective_seed):
        errors.append(f"determinism.effective_seed must be an integer (got {effective_seed!r})")
    else:
        report.append(f"effective_seed = {effective_seed} (int)")

    # scope dates
    scope = data.get("scope", {})
    scope_start = scope_end = None
    if not isinstance(scope, dict):
        errors.append("scope is not a mapping")
    else:
        scope_start = _parse_date(scope.get("start_date"), "start_date", errors)
        scope_end = _parse_date(scope.get("end_date"), "end_date", errors)
        if scope_start and scope_end:
            if scope_start > scope_end:
                errors.append(
                    f"scope.start_date ({scope_start}) is after scope.end_date ({scope_end})"
                )
            else:
                report.append(f"scope {scope_start} .. {scope_end} (start <= end)")

    # anomalies + bands
    anoms = _build_anomalies(data.get("anomalies"), errors)
    bands = _build_bands(data.get("synthetic_namespaces"), errors)

    if anoms:
        _v_anomaly_identity(anoms, errors, report)
        _v_declared_totals_consistency(anoms, data.get("totals"), errors)
        _v_tolerance_ordering(anoms, data.get("reconciliation_assumptions"), errors, report)
        _v_sla_hours(anoms, errors, report)
        # Generic *_band reference + capacity validation (all scenarios)
        _v_band_capacity_generic(anoms, bands, errors, report)
    if bands:
        _v_bands(bands, errors, report)

    if profile is not None:
        _v_profile(profile, anoms, bands, errors, report)
        _v_profile_synthetic_bindings(profile, anoms, errors, report)
        _v_profile_ground_truth_identity(profile, data, errors, report)
    else:
        # non-profiled scenarios: light not-both category check
        for a in anoms:
            if a.consumes_transaction_claim and a.synthetic:
                errors.append(
                    f"anomaly {a.type}: cannot be both consumes_transaction_claim and synthetic"
                )

    # baseline reference: resolve + load + validate owned settings
    baseline_settings: dict[str, Any] = {}
    baseline_file: Path | None = None
    baseline_data: dict[str, Any] = {}
    base_ref = data.get("baseline_reference", {})
    config_path = base_ref.get("config_path") if isinstance(base_ref, dict) else None
    if not isinstance(config_path, str) or not config_path:
        errors.append("baseline_reference.config_path is missing")
    else:
        baseline_file = _resolve_baseline_path(scenario_file, config_path, baseline_path)
        if not baseline_file.is_file():
            errors.append(f"baseline config not found: {baseline_file}")
        else:
            report.append(f"resolved baseline config: {baseline_file}")
            try:
                baseline_data = _load_yaml(baseline_file)
                baseline_settings = _v_baseline_settings(baseline_data, errors, report)
            except ScenarioConfigError as exc:
                errors.extend(exc.errors)

    tol_raw = None
    recon = data.get("reconciliation_assumptions")
    if isinstance(recon, dict):
        tol_raw = recon.get("amount_tolerance_assumed")

    if errors:
        raise ScenarioConfigError(errors, report)

    return ScenarioConfig(
        scenario_id=scenario_id,
        scenario_path=scenario_file,
        baseline_path=baseline_file,  # type: ignore[arg-type]
        data=data,
        baseline_data=baseline_data,
        anomalies=anoms,
        bands=bands,
        amount_tolerance_assumed=_as_decimal(tol_raw),
        effective_seed=effective_seed,  # type: ignore[arg-type]
        scope_start=scope_start,  # type: ignore[arg-type]
        scope_end=scope_end,  # type: ignore[arg-type]
        baseline_settings=baseline_settings,
        profile=profile,
        report=report,
    )


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    scenario = args[0] if args else "config/scenarios/scenario_a.yaml"
    baseline = args[1] if len(args) > 1 else None
    try:
        cfg = load_scenario(scenario, baseline)
    except ScenarioConfigError as exc:
        print("STATIC VALIDATION: FAILED\n")
        for line in exc.report:
            print(f"  . {line}")
        print()
        for err in exc.errors:
            print(f"  x {err}")
        return 1
    print("STATIC VALIDATION: PASSED\n")
    for line in cfg.report:
        print(f"  - {line}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
