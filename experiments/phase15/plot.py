"""Deterministic, dependency-free SVG from a frozen Phase15 synthetic raw file."""
import hashlib, html, json
from pathlib import Path
from experiments.phase15.phase15 import ContractError, _exclusive, reduce_raw, strict_json, MAX_RAW

def render(raw_path, output_dir, expected_sha256=None):
    result=reduce_raw(raw_path, expected_sha256)
    obj,raw=strict_json(raw_path,MAX_RAW)
    second_hash=hashlib.sha256(raw).hexdigest()
    if second_hash!=result["rawSha256"]: raise ContractError("raw input changed between reduction and plot read")
    vals=[]
    # The legacy synthetic reducers intentionally return only summary fields;
    # live reductions return their explicitly censored HTTP samples. Plot the
    # validated source rows for legacy schemas and reducer samples for live.
    plot_samples = result.get("samples", obj.get("samples", []))
    live_schema = result.get("schema") == "phase15-live-reduction.v1"
    for row in plot_samples:
        within_window = row.get("completedWithinWindow", True) if live_schema else True
        if row["status"]=="success" and not row.get("warmup",False) and within_window: vals.append(float(row["durationMs"]))
    vals=sorted(vals)
    hist=[0]*10
    if vals:
        lo,hi=min(vals),max(vals)
        for x in vals: hist[min(9,int((x-lo)/(hi-lo)*10)) if hi>lo else 0]+=1
    maxn=max(hist) if hist and max(hist)>0 else 1
    bars="".join(f'<rect x="{70+i*58}" y="{270-(n/maxn)*170:.2f}" width="42" height="{(n/maxn)*170:.2f}" fill="#356a9a"/>' for i,n in enumerate(hist))
    lo= min(vals) if vals else None; hi=max(vals) if vals else None
    range_label=f"Latency range: {lo:g}–{hi:g} ms" if vals else "No successful measured observations; empty histogram"
    label=result.get("label","SYNTHETIC TEST DATA")
    metric_label="Async logical-query completion latency (ms)" if result.get("schema")=="phase15-live-reduction.v1" else "Successful latency (ms)"
    ticks="".join(f'<text x="{70+i*58}" y="292" font-size="11">{(lo+(hi-lo)*i/9):.3g}</text>' for i in range(10)) if vals else ""
    svg=(f'<svg xmlns="http://www.w3.org/2000/svg" width="1100" height="400" viewBox="0 0 1100 400"><title>{html.escape(label)} latency histogram</title><text x="24" y="28" font-size="18">{html.escape(label)}</text><text x="24" y="54">{html.escape(metric_label)}; n={len(vals)}; Type 7 quantiles</text><text x="24" y="78">{html.escape(range_label)} | warmup excluded: {result["warmupExcludedCount"]}; failures/timeouts excluded</text><text x="24" y="100" font-size="10">Raw SHA-256: {html.escape(result["rawSha256"])}</text><path d="M55 270H1050M55 115V270" stroke="black"/>{bars}{ticks}<text x="24" y="330">p50={result["p50SuccessfulMs"]} ms; p95={result["p95SuccessfulMs"]} ms; p99={result["p99SuccessfulMs"]} ms</text><text x="24" y="355">Histogram latency range (ms): {html.escape(range_label)}</text></svg>\n')
    out=Path(output_dir)
    table=json.dumps({"rawSha256":result["rawSha256"],"reduction":result},sort_keys=True,indent=2).encode()+b"\n"
    table_path=Path(str(out)+"/table.json"); svg_path=Path(str(out)+"/latency.svg")
    from experiments.phase15.phase15 import _guard_path
    table_path=_guard_path(table_path,suffixes={".json"}); svg_path=_guard_path(svg_path,suffixes={".svg"})
    # Validate both lexical destinations before directory creation or first write.
    for target in (table_path,svg_path):
        if target.exists(): raise ContractError("output exists; refusing overwrite")
    out.mkdir(parents=True,exist_ok=True)
    _exclusive(table_path,table); _exclusive(svg_path,svg.encode())
    return {"rawSha256":result["rawSha256"],"tableSha256":hashlib.sha256(table).hexdigest(),"plotSha256":hashlib.sha256(svg.encode()).hexdigest()}


