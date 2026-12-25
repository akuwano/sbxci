# sbxci

A small CLI that reads a subset of a GitHub Actions workflow and runs each job in its own [Databricks Sandbox](https://docs.databricks.com/aws/en/compute/serverless/sandbox) (a serverless microVM), in parallel. You run it from your laptop or from an AI agent against your working tree: no commit and no push needed.

> **Experimental.** This is a personal prototype, not a Databricks product and not supported by Databricks. Databricks Sandbox is in **Beta**, so its API, limits and pricing may change.

---

GitHub Actions の workflow の一部を読み、ジョブを Databricks Sandbox に 1 台ずつ割り当てて並列に流す試作の CLI です。手元やエージェントから、作業ツリーの変更をそのまま流せます（commit も push も要りません）。

## 結果の要約（2026-12-24〜25）

psf/black のテスト 929 件（各条件 3 回の中央値、手元の macOS から REST で呼んだ値）:

| 条件 | 全体（秒） |
|---|---|
| 2 vCPU の箱 1 台 | 39.0 |
| 2 vCPU の箱 4 台に分ける | 20.4 |
| 8 vCPU の箱 1 台 | 18.3 |
| 依存を入れて止めておいた箱（2 vCPU × 4 / 8 vCPU × 1） | 20.3 / 18.8 |

- 箱の用意は約 1.3 秒、コードをそろえるのは約 2 秒、依存の導入（uv）は約 2.5 秒でした。速さはほぼテストの時間で決まります
- Go（spf13/cobra）は 3 回とも通り、全体 20.6 秒（Go の導入 3.0 秒を含む）。Rust（BurntSushi/memchr）は rustup の stable で 3 回とも通り、全体 42.5 秒（導入 12.4 秒を含む）。箱に入っている cargo 1.75 では、依存が edition 2024 を要るため通りませんでした
- 数字は `results/summary.tsv`。GitHub Actions のランナーとは比べていません。費用も見積もっていません（ドキュメントに単価がありません）

## 使い方

前提: [uv](https://docs.astral.sh/uv/)、git、Databricks Sandbox を Previews で有効にしたワークスペースの Databricks CLI のプロファイル。

```bash
export SBXCI_PROFILE=<your-profile>      # 既定は DEFAULT

uv run --script sbxci.py run examples/smoke.yml --repo .                        # 作業ツリーを全部送る（tar）
uv run --script sbxci.py run examples/black.yml --repo <black> --source git     # 箱が GitHub から commit を取り、手元の差分だけ送る
uv run --script sbxci.py run <wf> --matrix test.shard=1,2,3,4 --env SHARDS=4    # matrix を差し替えて 4 台に分ける
uv run --script sbxci.py run <wf> --size large                                 # 8 vCPU / 32 GiB の箱
uv run --script sbxci.py run <wf> --token full                                 # 箱に自分の権限のトークンを置く（既定は置かない）

uv run --script sbxci.py pool warm <name> --count 4 --setup "<依存を入れるコマンド>" --source git --repo <dir>
uv run --script sbxci.py run <wf> --pool <name>                                # 止めておいた箱を起こして使う
uv run --script sbxci.py pool drop <name>                                      # pool の箱を消す
```

全ジョブが通れば終了コード 0、どれかが落ちれば 1。`--out` で結果の JSON（ジョブごとの段階の秒数、ステップの終了コードとログの末尾）を書きます。

`examples/smoke.yml` には、わざと落ちるジョブが 1 つ入っています（終了コード 1 になれば正しい動き）。

## 読む workflow のキー

| キー | 扱い |
|---|---|
| `jobs.<id>.steps[].run` | 箱の中で `bash --noprofile --norc -eo pipefail` で流す（GitHub Actions の `shell: bash` と同じ）。55 秒を超えてもよい |
| `jobs.<id>.needs` | 前のジョブが全部通ってから流す。落ちたら後ろは流さない |
| `jobs.<id>.strategy.matrix` | 直積に展開し、組ごとに箱を 1 台使う。`include` / `exclude` は読まない |
| `env`（ジョブ・ステップ） | 環境変数にする。`${{ matrix.x }}` は置き換える。ほかの式は空になる |
| `steps[].uses` | `actions/checkout` と `actions/setup-*` だけ読み飛ばす。ほかは失敗にする |
| `timeout-minutes` | ステップの終わりを待つ打ち切りの目安（既定 60 分） |
| `runs-on`、`on` | 読まない |

箱に入っていないツール（Go など）や古いツール（Rust）は、最初のステップで入れてください（`examples/go.yml`、`examples/rust.yml`）。

## 作り

- 箱との通信は REST だけです（作る・起こす・止める・消す、exec-sync、ファイルの PUT / GET）。SSH は使いません
- 55 秒を超えるステップは、スクリプトを置いて背景で起動し、終わるのを exec-sync の長めの問い合わせで待ちます
- `--source git`: origin が https の公開リポジトリなら、箱が `git fetch --depth 1 origin <HEAD>` で取り、手元の `git diff --binary HEAD` と未追跡のファイルだけを送ります。鍵・認証の形のファイル（`.env`、`*.pem` など）は送りません

## トークンについて

既定の Sandbox には、起動した人の権限の Databricks のトークンが入ります。CI で PR のコードを流すと、そのコードがあなたの権限でワークスペースを触れます。

- sbxci の既定は `--token none`（`spec.identity.databricks_access_token_included: false`）で、箱にトークンを置きません
- トークンの設定は箱を作るときに決まります。`--pool` の箱の設定が `--token` と違えば、実行しません

## 作っていないもの

- GitHub のイベント（push・PR）からの起動、commit status / check run への書き戻し
- `uses:` のアクションの実行、`services:`、`container:`、`if:`、artifacts、キャッシュ
- 同時に流す箱の数の制御、失敗した箱の作り直し、別のマシンから同じ pool を使うときの排他

## ベンチを流し直す

```bash
git clone https://github.com/psf/black.git /tmp/black && git -C /tmp/black checkout 4f532033590f2d116c921e9572df98036193ff19
printf 'def test_local_change_reaches_sandbox():\n    assert True\n' > /tmp/black/tests/test_sbxci_local.py   # 計測では未追跡のテストを 1 件足した（929 件）
bench/run_bench.sh /tmp/black results/bench_$(date +%Y%m%d) cold
bench/run_bench.sh /tmp/black results/bench_$(date +%Y%m%d) warm
python3 bench/summarize.py results/bench_$(date +%Y%m%d) > results/summary.tsv
```

2 本の `run_bench.sh` を同時に流さないでください（pool の箱を取り合います）。
