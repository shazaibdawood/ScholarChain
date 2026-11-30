"""Offline, fail-closed evaluation primitives for ScholarChain Phase 16."""
from __future__ import annotations

import hashlib
import json
import math
import random
import re
from pathlib import Path
from typing import Iterable

HEX64 = re.compile(r"^[0-9a-f]{64}$")


def safe_factory_path(path):
    normalized = path.replace("\\", "/").lower()
    return (not any(x in normalized for x in ("private", "session", "history", "audit-chat", "conversation"))
            and not normalized.startswith("/") and not re.match(r"^[a-z]:", normalized)
            and ".." not in normalized.split("/"))


def _finite_number(x):
    if isinstance(x, bool) or not isinstance(x, (int, float)):
        return False
    try:
        return math.isfinite(x)
    except (OverflowError, TypeError, ValueError):
        return False


def _ratio(a, b):
    return a / b if b else None


def _mean(xs):
    vals = [x for x in xs if x is not None]
    if not vals: return None
    try:
        # Scale before summing so same-sign finite values need not overflow.
        result = math.fsum(x / len(vals) for x in vals)
    except (OverflowError, ValueError) as exc:
        raise ValueError("mean exceeds the finite arithmetic domain") from exc
    if not _finite_number(result): raise ValueError("mean exceeds the finite arithmetic domain")
    return result


def _counts(values):
    out = {}
    for v in values:
        if v is not None:
            out[v] = out.get(v, 0) + 1
    return dict(sorted(out.items()))


def score_entity_resolution(rows: Iterable[dict], eligible_ids: Iterable[str] | None = None) -> dict:
    rows = list(rows)
    ids = [r.get("id") for r in rows]
    if any(i is None for i in ids) or len(ids) != len(set(ids)):
        raise ValueError("ER records require unique IDs")
    by = {r["id"]: r for r in rows}
    eligible_list = list(eligible_ids) if eligible_ids is not None else list(by)
    if len(eligible_list) != len(set(eligible_list)):
        raise ValueError("eligible IDs must be unique")
    universe = set(eligible_list)
    if not set(by) <= universe:
        raise ValueError("records outside eligible universe")
    tp = fp = fn = tn = explicit_unresolved = conflict = abstain = missing_prediction = missing_label = 0
    binary_prediction_count = 0
    def blank():
        return {k: 0 for k in ("n", "eligible", "labeled", "tp", "fp", "fn", "tn",
                               "explicit_unresolved", "conflict", "abstain", "missing_prediction",
                               "missing_label", "gold_positive", "decided", "binary_prediction_count")}
    by_path = {}; by_category = {}
    for i in universe:
        row = by.get(i)
        path = row.get("path", "(unknown)") if row else "(missing record)"
        category = row.get("category", "(unknown)") if row else "(missing record)"
        pb = by_path.setdefault(path, blank()); cb = by_category.setdefault(category, blank())
        for bucket in (pb, cb):
            bucket["n"] += 1; bucket["eligible"] += 1
        if row is None:
            missing_prediction += 1
            missing_label += 1
            for bucket in (pb, cb):
                bucket["missing_prediction"] += 1; bucket["missing_label"] += 1
            continue
        label = row.get("label")
        pred = row.get("prediction")
        if label not in {"match", "nonmatch", None}:
            raise ValueError("invalid ER gold label")
        if label is None:
            missing_label += 1
            for bucket in (pb, cb): bucket["missing_label"] += 1
        else:
            for bucket in (pb, cb):
                bucket["labeled"] += 1
                bucket["gold_positive"] += int(label == "match")
        if pred is None:
            missing_prediction += 1
            for bucket in (pb, cb): bucket["missing_prediction"] += 1
        elif pred == "unresolved":
            explicit_unresolved += 1
            for bucket in (pb, cb): bucket["explicit_unresolved"] += 1
        elif pred == "conflict":
            conflict += 1
            for bucket in (pb, cb): bucket["conflict"] += 1
        elif pred == "abstain":
            abstain += 1
            for bucket in (pb, cb): bucket["abstain"] += 1
        elif pred not in {"match", "nonmatch"}:
            raise ValueError("invalid ER prediction")
        if pred in {"match", "nonmatch"}:
            binary_prediction_count += 1
            for bucket in (pb, cb): bucket["binary_prediction_count"] += 1
        if label not in {"match", "nonmatch"} or pred not in {"match", "nonmatch"}:
            continue
        for bucket in (pb, cb): bucket["decided"] += 1
        if label == pred == "match": tp += 1
        elif label == "nonmatch" and pred == "match": fp += 1
        elif label == "match" and pred == "nonmatch": fn += 1
        else: tn += 1
        for bucket in (pb, cb):
            bucket[{("match", "match"): "tp", ("nonmatch", "match"): "fp",
                    ("match", "nonmatch"): "fn", ("nonmatch", "nonmatch"): "tn"}[(label, pred)]] += 1
    decided = tp + fp + fn + tn
    gold_positive = sum(1 for i in universe if i in by and by[i].get("label") == "match")
    def finish_groups(groups):
        result = {}
        for name, c in sorted(groups.items()):
            c = dict(c)
            c.update(precision=_ratio(c["tp"], c["tp"] + c["fp"]),
                     selective_recall=_ratio(c["tp"], c["tp"] + c["fn"]),
                     f1=_ratio(2*c["tp"], 2*c["tp"]+c["fp"]+c["fn"]),
                     positive_capture=_ratio(c["tp"], c["gold_positive"]),
                     coverage=_ratio(c["decided"], c["n"]),
                     label_evaluable_decision_count=c["decided"],
                     label_evaluable_coverage=_ratio(c["decided"], c["n"]),
                     binary_prediction_coverage=_ratio(c["binary_prediction_count"], c["n"]),
                     coverage_definition="label-evaluable binary decisions / eligible rows")
            c["positive_capture_recall"] = c["positive_capture"]
            c["uncertain"] = c["explicit_unresolved"] + c["conflict"] + c["abstain"]
            c["unresolved_rate"] = _ratio(c["explicit_unresolved"], c["n"])
            result[name] = c
        return result
    paths = finish_groups(by_path)
    precision = _ratio(tp, tp + fp)
    recall = _ratio(tp, tp + fn)
    f1 = _ratio(2 * tp, 2 * tp + fp + fn)
    label_evaluable_coverage = _ratio(decided, len(universe))
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn, "eligible": len(universe),
            "labeled": sum(r.get("label") in {"match", "nonmatch"} for r in by.values()),
            "coverage": label_evaluable_coverage, "decided": decided,
            "coverage_definition": "label-evaluable binary decisions / eligible rows",
            "label_evaluable_decision_count": decided,
            "label_evaluable_coverage": label_evaluable_coverage,
            "binary_prediction_count": binary_prediction_count,
            "prediction_coverage": _ratio(binary_prediction_count, len(universe)),
            "explicit_unresolved": explicit_unresolved, "conflict": conflict, "abstain": abstain,
            "missing_predictions": missing_prediction, "missing_labels": missing_label,
            "precision": precision, "selective_recall": _ratio(tp, tp + fn),
            "f1": f1, "positive_capture_recall": _ratio(tp, gold_positive),
            "matching_paths": _counts(r.get("path") for r in rows if r.get("prediction") == "match"),
            "unresolved_rate": _ratio(explicit_unresolved, len(universe)),
            "conflict_rate": _ratio(conflict, len(universe)), "abstain_rate": _ratio(abstain, len(universe)),
            "missing_prediction_rate": _ratio(missing_prediction, len(universe)),
            "missing_label_rate": _ratio(missing_label, len(universe)),
            "by_path": paths, "by_category": finish_groups(by_category),
            "categories": finish_groups(by_category)}


def _dcg(values, mode):
    gain = (lambda x: x) if mode == "binary" else (lambda x: 2.0 ** x - 1.0)
    try:
        return sum(gain(v) / math.log2(i + 2) for i, v in enumerate(values))
    except OverflowError as exc:
        raise ValueError("graded relevance is too large to score safely") from exc


def score_retrieval(queries: Iterable[dict], k: int, bindings: dict | None = None) -> dict:
    if isinstance(k, bool) or not isinstance(k, int) or k < 1:
        raise ValueError("K must be a positive integer")
    rows = list(queries)
    qids = [q.get("id") for q in rows]
    if any(x is None for x in qids) or len(qids) != len(set(qids)):
        raise ValueError("unique query IDs required")
    per = {}
    for q in rows:
        candidates = q.get("candidates")
        rel = q.get("relevance")
        ranked = q.get("ranked")
        if not isinstance(candidates, list) or not isinstance(rel, dict) or not isinstance(ranked, list):
            raise ValueError("candidate, relevance, and ranked collections required")
        universe = set(candidates)
        if len(universe) != len(candidates) or not set(rel) <= universe:
            raise ValueError("duplicate candidate or relevance outside universe")
        if any(not _finite_number(v) or v < 0 for v in rel.values()):
            raise ValueError("invalid relevance grade")
        mode = q.get("relevance_mode", "graded" if any(v > 1 for v in rel.values()) else "binary")
        if mode not in {"binary", "graded"} or (mode == "binary" and any(v not in {0, 1} for v in rel.values())):
            raise ValueError("invalid relevance mode")
        invalid = sum(1 for ref in ranked if ref not in universe)
        seen = set(); duplicate = 0
        for ref in ranked:
            if ref in seen: duplicate += 1
            seen.add(ref)
        invalid_total = invalid + duplicate
        top = ranked[:k]
        unknown_top = sum(1 for ref in top if ref in universe and ref not in rel)
        complete = len(rel) == len(universe)
        bad = invalid_total > 0
        relevant = sum(v > 0 for v in rel.values())
        hits = sum(1 for ref in top if ref in rel and rel[ref] > 0)
        p = _ratio(hits, k) if unknown_top == 0 and not bad else None
        recall = _ratio(hits, relevant) if complete and not bad and unknown_top == 0 else None
        # MRR is unknown if any preceding result is unjudged, malformed, or duplicated.
        mrr = None
        if relevant > 0 and not bad:
            first = next((i for i, ref in enumerate(top) if ref in rel and rel[ref] > 0), None)
            if first is not None and all(ref in rel for ref in top[:first + 1]):
                mrr = 1 / (first + 1)
            elif first is None and complete:
                mrr = 0.0
        dcg = None
        if complete and not bad and unknown_top == 0:
            dcg = _dcg([rel[x] for x in top], mode)
        ideal = _dcg(sorted(rel.values(), reverse=True)[:k], mode) if complete else 0
        ndcg = _ratio(dcg, ideal) if dcg is not None else None
        if dcg == 0 and ideal == 0 and complete and not bad:
            ndcg = None
        per[q["id"]] = {"recall_at_k": recall, "precision_at_k": p, "mrr": mrr, "ndcg": ndcg,
                         "relevant": relevant, "candidate_universe": sorted(universe),
                         "relevance": dict(sorted(rel.items())), "relevance_mode": mode,
                         "returned_judged": sum(ref in rel for ref in top),
                         "invalid_references": invalid_total, "duplicate_references": duplicate,
                         "unknown_unjudged": unknown_top, "candidate_count": len(universe),
                         "judged_count": len(rel), "judgments_complete": complete}
    fields = ("recall_at_k", "precision_at_k", "mrr", "ndcg")
    macro = {f: _mean(v[f] for v in per.values()) for f in fields}
    eligible_recall = [v for v in per.values() if v["recall_at_k"] is not None]
    eligible_precision = [v for v in per.values() if v["precision_at_k"] is not None]
    relevant_total = sum(v["relevant"] for v in eligible_recall)
    hit_total = sum(v["recall_at_k"] * v["relevant"] for v in eligible_recall)
    return {"k": k, "per_query": per, "macro": macro,
            "micro": {"recall_at_k": _ratio(hit_total, relevant_total),
                      "precision_at_k": _ratio(sum(v["precision_at_k"] * k for v in eligible_precision), k * len(eligible_precision)),
                      "mrr": None, "ndcg": None},
            "denominators": {f: sum(v[f] is not None for v in per.values()) for f in fields},
            "bindings": dict(bindings) if bindings is not None else None}


def paired_retrieval(a: dict, b: dict) -> dict:
    if a.get("k") != b.get("k") or set(a.get("per_query", {})) != set(b.get("per_query", {})):
        raise ValueError("paired modes require same K and query IDs")
    bindings_a, bindings_b = a.get("bindings"), b.get("bindings")
    required_bindings = {"source", "policy", "dataset", "model", "label"}
    if not isinstance(bindings_a, dict) or not required_bindings <= set(bindings_a) or bindings_a != bindings_b:
        raise ValueError("paired evaluation requires identical explicit source/policy/dataset/model/label bindings")
    for q in a["per_query"]:
        x, y = a["per_query"][q], b["per_query"][q]
        if (x["candidate_universe"], x["relevance"], x["relevance_mode"]) != (y["candidate_universe"], y["relevance"], y["relevance_mode"]):
            raise ValueError("paired modes require identical candidate and relevance contracts")
    result = {m: {"mean_delta": _mean([b["per_query"][q][m] - a["per_query"][q][m]
              for q in a["per_query"] if a["per_query"][q][m] is not None and b["per_query"][q][m] is not None]),
              "paired_n": sum(a["per_query"][q][m] is not None and b["per_query"][q][m] is not None for q in a["per_query"]),
              "excluded_missing": sum(a["per_query"][q][m] is None or b["per_query"][q][m] is None for q in a["per_query"])}
              for m in ("recall_at_k", "precision_at_k", "mrr", "ndcg")}
    return {"k": a["k"], "bindings": bindings_a, "metrics": result, **result}


def _quantile_type7(values, p):
    if not values: return None
    ordered = sorted(values); h = (len(ordered) - 1) * p; lo = math.floor(h); hi = math.ceil(h)
    lower, upper, fraction = ordered[lo], ordered[hi], h - lo
    try:
        result = lower + (upper - lower) * fraction
    except OverflowError:
        # Preserve Type 7 arithmetic except when the endpoint difference overflows.
        result = lower * (1 - fraction) + upper * fraction
    if not _finite_number(result): raise ValueError("quantile exceeds the finite arithmetic domain")
    return result


def score_performance(attempts: Iterable[dict], window_seconds: float) -> dict:
    if not _finite_number(window_seconds) or window_seconds <= 0: raise ValueError("positive finite measured window required")
    all_rows = list(attempts); rows = [r for r in all_rows if not r.get("warmup", False)]
    ids = [r.get("attempt_id") for r in rows]
    if any(not i for i in ids) or len(ids) != len(set(ids)): raise ValueError("unique attempt IDs required")
    latencies = []
    for r in rows:
        if r.get("success") is True:
            v = r.get("latency_ms")
            if not _finite_number(v) or v < 0: raise ValueError("successful attempts require finite nonnegative latency")
            latencies.append(v)
    succeeded = sum(r.get("success") is True for r in rows); errors = sum(r.get("success") is False for r in rows)
    unknown = len(rows) - succeeded - errors
    throughput = succeeded / window_seconds
    if not _finite_number(throughput): raise ValueError("success throughput exceeds the finite arithmetic domain")
    quantiles = {f"p{p}": _quantile_type7(latencies, p / 100) for p in (50, 95, 99)}
    return {"attempts": len(rows), "successes": succeeded, "errors": errors,
            "unknown_outcomes": unknown, "evaluated_outcomes": succeeded + errors,
            "retries": sum(bool(r.get("retry", False)) for r in rows), "success_rate": _ratio(succeeded, succeeded + errors),
            "throughput_success_per_second": throughput,
            "latency_success_ms": quantiles,
            "latency_denominator": len(latencies), "window_seconds": window_seconds,
            "warmups_excluded": len(all_rows) - len(rows)}


def validate_metric_contract(metric: dict) -> dict:
    required = {"name", "population", "unit", "definition", "bindings", "status"}
    if not required <= set(metric) or not all(metric[k] for k in ("name", "population", "unit", "definition", "bindings")):
        raise ValueError("benchmark metric contract incomplete")
    aliases = {"observed": "measured", "synthetic": "synthetic test only", "unknown": "unsupported"}
    allowed = {"measured", "reused", "synthetic test only", "pending", "unsupported", *aliases}
    raw_status = metric["status"]
    if raw_status not in allowed: raise ValueError("invalid evidence status")
    return {"valid": True, "status": aliases.get(raw_status, raw_status),
            "normalized_status": aliases.get(raw_status, raw_status),
            "raw_status": raw_status, "name": metric["name"]}


def score_graph(nodes: Iterable[dict], edges: Iterable[dict], publications: Iterable[dict]) -> dict:
    nodes, edges, pubs = list(nodes), list(edges), list(publications)
    ids = [n.get("id") for n in nodes]; pubids = [p.get("id") for p in pubs]
    if None in ids or len(ids) != len(set(ids)) or len(pubids) != len(set(pubids)): raise ValueError("graph identities must be unique")
    node_ids, pub_map = set(ids), {p["id"]: p for p in pubs}
    seen = set(); duplicates = orphan = unsupported = self_loops = 0; weighted = []
    for e in edges:
        src, dst, pub, relation = e.get("source"), e.get("target"), e.get("publication"), e.get("relation")
        if src == dst: self_loops += 1; raise ValueError("self-loop graph edge")
        pair = tuple(sorted((src, dst))) if relation == "coauthor" else (src, dst)
        key = (pair, pub, relation)
        if key in seen: duplicates += 1
        seen.add(key)
        if src not in node_ids or dst not in node_ids or pub not in pub_map: orphan += 1
        if relation == "coauthor" and pub in pub_map:
            authors = pub_map[pub].get("authors", [])
            if src not in authors or dst not in authors: unsupported += 1
        elif relation == "coauthor":
            unsupported += 1
        if "weight" in e:
            if not _finite_number(e["weight"]) or e["weight"] < 0: raise ValueError("invalid edge weight")
            if not e.get("weight_semantics") or not isinstance(e.get("temporal"), (str, dict)): raise ValueError("weighted edge requires temporal and weight semantics")
            weighted.append({"weight": e["weight"], "temporal": e["temporal"], "semantics": e["weight_semantics"]})
    return {"identities": len(node_ids), "publications": len(pub_map), "edges": len(edges),
            "duplicate_edges": duplicates, "orphan_edges": orphan, "unsupported_coauthor_edges": unsupported,
            "weighted_edges": weighted, "algorithm_scale_claim": False}


def validate_factory_events(events: Iterable[dict], required: Iterable[str], verified_sources: dict | None = None) -> dict:
    events = list(events); required = set(required)
    if not isinstance(events, list) or not events: raise ValueError("nonempty source event list required")
    by = {}
    for e in events:
        eid = e.get("event_id")
        if not eid: raise ValueError("factory event missing event_id")
        if eid in by and by[eid] != e: raise ValueError("conflicting duplicate factory event")
        by.setdefault(eid, e)
    for e in by.values():
        ev = e.get("evidence")
        if ev is not None and (not isinstance(ev, dict) or not isinstance(ev.get("source_path"), str) or not ev.get("source_path") or not ev.get("record_id") or not isinstance(ev.get("sha256"), str) or not HEX64.fullmatch(ev["sha256"])):
            raise ValueError("malformed content-bound factory evidence")
        if isinstance(ev, dict) and not safe_factory_path(ev["source_path"]):
            raise ValueError("unsafe factory evidence path")
    def bound(e):
        ev = e.get("evidence")
        if not isinstance(ev, dict) or not isinstance(ev.get("source_path"), str) or not ev.get("source_path") or not ev.get("record_id") or not isinstance(ev.get("sha256"), str) or not HEX64.fullmatch(ev["sha256"]): return False
        path = ev["source_path"]
        expected = verified_sources.get((path, ev["record_id"])) if isinstance(verified_sources, dict) else None
        return expected == ev["sha256"]
    attempts = [e for e in by.values() if e.get("event") in required]
    evidenced = [e for e in attempts if bound(e)]
    return {"unique_events": len(by), "attempted": len(attempts), "evidenced": len(evidenced) if verified_sources is not None else None,
            "unknown_count": len(attempts) - len(evidenced) if verified_sources is not None else len(attempts),
            "evidence_status": "verified_registry" if verified_sources is not None else "unknown",
            "missing_required": sorted(required - {e.get("event") for e in attempts}),
            "coverage": _ratio(len(evidenced), len(attempts)) if verified_sources is not None else None}


def summarize(values: Iterable[float], unit_ids: Iterable[str], seed: int = 0, draws: int = 2000) -> dict:
    units, vals = list(unit_ids), list(values)
    if len(units) != len(vals) or len(units) != len(set(units)): raise ValueError("unique independent units with one value each required")
    if any(not _finite_number(v) for v in vals): raise ValueError("finite numeric values required")
    if isinstance(draws, bool) or not isinstance(draws, int) or draws < 1: raise ValueError("positive integer draw count required")
    if isinstance(seed, bool) or not isinstance(seed, int): raise ValueError("integer seed required")
    pairs = sorted(zip(units, vals))
    if len(pairs) < 2: return {"n_units": len(pairs), "mean": _mean(vals), "ci95": None}
    sorted_vals = [v for _, v in pairs]; rng = random.Random(seed)
    boot = sorted(_mean([rng.choice(sorted_vals) for _ in sorted_vals]) for _ in range(draws))
    return {"n_units": len(pairs), "mean": _mean(sorted_vals),
            "ci95": [boot[int(.025 * (draws - 1))], boot[int(.975 * (draws - 1))]], "seed": seed, "draws": draws}


def verify_receipt(receipt: dict, root: str | Path) -> dict:
    if not isinstance(receipt, dict) or not isinstance(receipt.get("sources"), list) or not receipt["sources"]:
        raise ValueError("receipt requires nonempty sources")
    base = Path(root).resolve(); checked = []
    for item in receipt["sources"]:
        if not isinstance(item, dict) or not isinstance(item.get("path"), str) or not HEX64.fullmatch(str(item.get("sha256", ""))): raise ValueError("invalid receipt source")
        if not item.get("policy") or not item.get("label_binding"): raise ValueError("policy and label bindings required")
        candidate = Path(item["path"])
        if candidate.is_absolute() or ".." in candidate.parts: raise ValueError("unsafe receipt path")
        path = (base / candidate).resolve()
        if base not in path.parents: raise ValueError("source path escapes frozen root")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        if digest != item["sha256"]: raise ValueError("frozen source hash mismatch")
        checked.append({"path": item["path"], "sha256": digest, "policy": item["policy"], "label_binding": item["label_binding"]})
    return {"verified": True, "sources": checked}


def validate_human_export(doc: dict, packet: dict | None = None) -> dict:
    required = {"source", "rubric_version", "labeler_id", "labels", "timestamp"}
    if not isinstance(doc, dict) or not required <= set(doc): raise ValueError("human export fields missing")
    if doc.get("generated_by_model") or doc.get("signature"): raise ValueError("human labels must remain human-authored and unsigned")
    if not isinstance(doc["labels"], list): raise ValueError("labels must be a list")
    ids = [x.get("id") for x in doc["labels"] if isinstance(x, dict)]
    if len(ids) != len(doc["labels"]) or any(not x for x in ids) or len(ids) != len(set(ids)): raise ValueError("unique label item IDs required")
    allowed = {"same", "different", "insufficient"}
    if packet is not None:
        if doc["source"] != packet.get("source") or doc["rubric_version"] != packet.get("rubric_version"): raise ValueError("packet version mismatch")
        expected = set(packet.get("items", []))
        if set(ids) != expected: raise ValueError("ratings must match packet items exactly")
    if any(x.get("value") not in allowed or not x.get("rationale") for x in doc["labels"]): raise ValueError("invalid rating or missing rationale")
    return {"valid_structure": True, "label_count": len(doc["labels"]), "approved": False, "human_attribution_unverified": True}


def score_answer_separation(records: Iterable[dict]) -> dict:
    rows = list(records)
    for r in rows:
        if r.get("machine_validity", "unknown") not in {"valid", "invalid", "unknown"}: raise ValueError("invalid machine validity")
        if r.get("claim_support", "unknown") not in {"supported", "unsupported", "unknown"}: raise ValueError("invalid claim support")
        if r.get("human_rating") not in (None, "acceptable", "unacceptable", "unknown"): raise ValueError("invalid human rating")
        for axis in ("human_usefulness", "human_clarity"):
            score = r.get(axis)
            if score is not None and score != "unknown" and (isinstance(score, bool) or score not in (1, 2, 3, 4, 5)):
                raise ValueError(f"invalid {axis}")
    fields = ("machine_validity", "claim_support", "human_rating", "human_usefulness", "human_clarity")
    axes = {f: _counts((r.get(f) or "unknown") for r in rows) for f in fields}
    denominators = {f: sum(r.get(f) not in (None, "unknown") for r in rows) for f in fields}
    return {"n": len(rows), **axes, "denominators": denominators,
            "unevaluated": {f: len(rows)-denominators[f] for f in fields},
            "missing": {f: sum(f not in r or r.get(f) is None for r in rows) for f in fields},
            "scripted_outputs": sum(bool(r.get("scripted")) for r in rows), "axes_inferred": False}


def validate_artifact_provenance(meta: dict) -> dict:
    required = {"receipt_hash", "source_hashes", "raw_hashes", "scorer_hash", "config_hash", "run_id",
                "synthetic", "reducer_version", "table_or_plot"}
    if not required <= set(meta) or not HEX64.fullmatch(str(meta["receipt_hash"])) or not meta["reducer_version"]: raise ValueError("artifact provenance incomplete")
    hashes = meta["source_hashes"]
    if not isinstance(hashes, dict) or not hashes or any(not isinstance(v, str) or not HEX64.fullmatch(v) for v in hashes.values()): raise ValueError("source hashes must be SHA-256 values")
    raw_hashes = meta["raw_hashes"]
    if not isinstance(raw_hashes, dict) or not raw_hashes or any(not isinstance(v, str) or not HEX64.fullmatch(v) for v in raw_hashes.values()): raise ValueError("raw hashes must be SHA-256 values")
    if not HEX64.fullmatch(str(meta["scorer_hash"])) or not HEX64.fullmatch(str(meta["config_hash"])) or not isinstance(meta["run_id"], str) or not meta["run_id"]: raise ValueError("scorer/config/run provenance invalid")
    if meta["table_or_plot"] not in {"table", "plot"} or not isinstance(meta["synthetic"], bool): raise ValueError("invalid artifact provenance type")
    return {"valid": True, "synthetic_label": "SYNTHETIC TEST DATA" if meta["synthetic"] else None,
            "provenance": dict(meta)}


def write_immutable(path: str | Path, payload: bytes, provenance: dict) -> str:
    validated = validate_artifact_provenance(provenance)["provenance"]
    target = Path(path)
    receipt = target.with_name(target.name + ".provenance.json")
    if target.exists() or receipt.exists(): raise FileExistsError(str(target if target.exists() else receipt))
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("xb") as f: f.write(payload)
    payload_hash = hashlib.sha256(payload).hexdigest()
    document = {"payload_sha256": payload_hash, "payload_bytes": len(payload), "provenance": validated}
    encoded = (json.dumps(document, sort_keys=True, separators=(",", ":")) + "\n").encode("utf-8")
    with receipt.open("xb") as f: f.write(encoded)
    return payload_hash
