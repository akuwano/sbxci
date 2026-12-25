#!/usr/bin/env bash
# psf/black のテストで、箱の数・大きさ・温めた箱の有無を変えて 3 回ずつ測る。
#   bench/run_bench.sh <black の作業ツリー> <結果のフォルダ> [cold|warm|all]
# 冷えた箱（c1〜c3）と温めた箱（c4・c5）は別々に流せる。同じ結果のフォルダに 2 本を同時に流さない（pool の箱を取り合う）
# c1〜c5 は --token full（起動した人の権限のトークンを置く）で測った。c6 はトークンを置かない既定の箱で c1 と同じ条件
# 2026-12-24 の計測のあと、cross-review の指摘で、失敗したら止める・pool を待つ上限・終わったら pool を消すを足した（計測の条件は同じ）
set -uo pipefail
REPO=${1:?black の作業ツリー}; OUT=${2:?結果のフォルダ}; WHAT=${3:-all}; REPS=${REPS:-3}
HERE=$(cd "$(dirname "$0")/.." && pwd); R="uv run -q --script $HERE/sbxci.py"; WF=$HERE/examples/black.yml
mkdir -p "$OUT"
DEPS='export UV_EXCLUDE_NEWER=2026-12-24T12:30:00Z SETUPTOOLS_SCM_PRETEND_VERSION=24.0.0; [ -x ~/venv/bin/python ] || uv venv -q ~/venv --python 3.12; VIRTUAL_ENV=~/venv uv pip install -q -e ".[d,jupyter]" "pytest>=7.4.3" "pytest-xdist>=3.6.1"'
# pool の箱が want 台あり、全部 STOPPED になるまで待つ（最長 300 秒）。台数が違う・止まらないなら止める
settle() {
  local name=$1 want=$2 t0=$SECONDS out
  while :; do
    out=$($R pool list "$name") || { echo "pool list に失敗" >&2; exit 1; }
    [ "$(grep -c . <<<"$out")" = "$want" ] || { echo "pool ${name} の箱が ${want} 台でない" >&2; exit 1; }
    grep -qv SANDBOX_STATE_STOPPED <<<"$out" || return 0
    [ $((SECONDS - t0)) -lt 300 ] || { echo "pool ${name} が止まりきらない" >&2; exit 1; }
    sleep 2
  done
}
# 1 回でも落ちたら止める（落ちた回の JSON が中央値から抜けるのを防ぐ）。前の回の JSON は上書きする
# one はパイプの中で呼ばない（パイプの中の exit はサブシェルを抜けるだけで、スクリプトは止まらない）
one() { local label=$1 out=$2 line; shift 2; rm -f "$out"
        line=$($R run "$WF" --repo "$REPO" --source git --out "$out" "$@" 2>>"$OUT/stderr.log" | tail -1; exit "${PIPESTATUS[0]}") \
          || { echo "$label: 失敗（${line}）" >&2; exit 1; }
        echo "${label}: ${line}"; }
run()  { local tag=$1; shift; for i in $(seq "$REPS"); do one "$tag r$i" "$OUT/${tag}_r$i.json" "$@"; done; }
runp() { local tag=$1 pool=$2 want=$3; shift 3; for i in $(seq "$REPS"); do settle "$pool" "$want"; one "$tag r$i" "$OUT/${tag}_r$i.json" --pool "$pool" "$@"; done; }
if [ "$WHAT" != warm ]; then
  run c1_cold_1x2cpu --token full
  run c2_cold_1x8cpu --token full --size large
  run c3_cold_4x2cpu --token full --matrix test.shard=1,2,3,4 --env SHARDS=4
fi
if [ "$WHAT" != cold ]; then
  # 温めた箱: 依存とリポジトリを入れて止めておき、起こして使う。終わったら（途中で止まっても）pool を消す
  trap '$R pool drop sbxci-p4 >/dev/null 2>&1; $R pool drop sbxci-p1l >/dev/null 2>&1' EXIT
  $R pool warm sbxci-p4 --count 4 --token full --source git --repo "$REPO" --setup "$DEPS" 2>>"$OUT/stderr.log" || exit 1
  $R pool warm sbxci-p1l --count 1 --size large --token full --source git --repo "$REPO" --setup "$DEPS" 2>>"$OUT/stderr.log" || exit 1
  runp c4_warm_4x2cpu sbxci-p4 4 --token full --matrix test.shard=1,2,3,4 --env SHARDS=4
  runp c5_warm_1x8cpu sbxci-p1l 1 --token full --size large
  run c6_cold_1x2cpu_notoken
fi
