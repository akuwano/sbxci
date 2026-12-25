"""results/<dir>/*_r<N>.json から、条件ごとの中央値・最小・最大を results/summary.tsv に書く。

  python3 bench/summarize.py results/bench_20261224 > results/summary.tsv

列:
  total      全体の秒数（手元で固める〜全ジョブの片付けまで）
  acquire    箱の用意（作る／止めた箱を起こす）。複数ジョブなら最も遅いジョブの値
  upload     コードをそろえる（git fetch と差分の転送）。同上
  deps       依存の導入のステップ。同上
  test       pytest のステップ。同上
  release    片付け（消す／止める）。同上
  tests      通ったテストの件数の合計
"""
import json, re, statistics, sys
from collections import defaultdict
from pathlib import Path

d = Path(sys.argv[1])
rows = defaultdict(list)
for f in sorted(d.glob("*_r*.json")):
    tag = re.sub(r"_r\d+\.json$", "", f.name)
    r = json.loads(f.read_text())
    jobs = r["jobs"]
    def mx(fn):
        return max(fn(j) for j in jobs)
    step = lambda j, name: next((s["sec"] for s in j.get("steps", []) if s["name"] == name), 0.0)
    passed = 0
    for j in jobs:
        for s in j.get("steps", []):
            m = re.search(r"(\d+) passed", s.get("log_tail", ""))
            if s["name"] == "pytest" and m:
                passed += int(m.group(1))
    rows[tag].append({
        "ok": r["ok"], "total": r["total_sec"],
        "acquire": mx(lambda j: j.get("phases", {}).get("acquire", 0)),
        "upload": mx(lambda j: j.get("phases", {}).get("upload", 0)),
        "deps": mx(lambda j: step(j, "deps")),
        "test": mx(lambda j: step(j, "pytest")),
        "release": mx(lambda j: j.get("phases", {}).get("release", 0)),
        "tests": passed,
        "how": ",".join(sorted({j.get("acquire", "-") for j in jobs})),
    })

cols = ["total", "acquire", "upload", "deps", "test", "release"]
print("\t".join(["condition", "n", "all_ok", "acquire_kind", "tests_passed"]
                + [f"{c}_{k}" for c in cols for k in ("median", "min", "max")]))
for tag, rs in rows.items():
    out = [tag, str(len(rs)), str(all(x["ok"] for x in rs)), "/".join(sorted({x["how"] for x in rs})),
           "/".join(sorted({str(x["tests"]) for x in rs}))]
    for c in cols:
        v = [x[c] for x in rs]
        out += [f"{statistics.median(v):.2f}", f"{min(v):.2f}", f"{max(v):.2f}"]
    print("\t".join(out))
