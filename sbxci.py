#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.10"
# dependencies = ["databricks-sdk==0.180.0", "pyyaml==6.0.5"]
# ///
"""sbxci: GitHub Actions の workflow の一部を読み、ジョブを Databricks Sandbox に 1 台ずつ割り当てて並列に流す試作。

  sbxci.py run  <workflow.yml> [--repo DIR] [--pool NAME] [--size S] [--out FILE] [--keep]
  sbxci.py pool warm <NAME> --count N [--size S] [--setup "cmd"] [--repo DIR]
  sbxci.py pool list|drop <NAME>

- 箱との通信は REST（exec-sync とファイル API）だけ。SSH は使わない（初回の接続で CLI の実行ファイルを送る待ちがあるため）
- 手元の作業ツリー（git の追跡と、無視されていない未追跡のファイル）をそのまま送る。commit も push も要らない
- 読む workflow のキー: jobs.<id>.{needs, strategy.matrix, env, steps[].{name, run, env, uses, working-directory}, timeout-minutes}
  uses は actions/checkout と actions/setup-* だけを読み飛ばす（コードは送ってあり、箱に Python・Node・uv が入っている）。ほかの uses は失敗にする
- 結果は JSON（--out）。ジョブごとに段階（箱の用意、転送、各ステップ、片付け）の秒数と終了コードを持つ
- 箱には既定で Databricks のトークンを置かない（--token none）。既定の箱は起動した人の権限のトークンを持つため
- プロファイルは環境変数 SBXCI_PROFILE（既定 DEFAULT）
"""
from __future__ import annotations

import argparse, concurrent.futures as cf, io, itertools, json, os, re, subprocess, sys, tarfile, threading, time, uuid
from pathlib import Path

import yaml
from databricks.sdk import WorkspaceClient

PROFILE = os.environ.get("SBXCI_PROFILE", "DEFAULT")
SIZES = {"small": (1, 4096), "default": (None, None), "large": (8, 32768)}  # 1 CPU / 4 GiB の刻み。既定は 2 vCPU / 8 GiB
HOME = "/home/sandbox-agent"
WORK = f"{HOME}/work"
POOL_TAG = "sbxci_pool"
_lock = threading.Lock()
# 送らないファイル（鍵・認証の形のもの）。tar でも git の未追跡のファイルでも外す
SECRET_RE = re.compile(r"(^|/)(\.env(\..*)?|.*\.pem|.*\.key|id_rsa.*|id_ed25519.*|\.netrc|credentials.*\.json)$")


def log(msg: str) -> None:
    with _lock:
        print(f"[{time.strftime('%H:%M:%S')}] {msg}", file=sys.stderr, flush=True)


class Box:
    """Sandbox 1 台。REST だけで操作する。"""

    def __init__(self, w: WorkspaceClient, sid: str):
        self.w, self.id = w, sid
        self.name = f"sandboxes/{sid}"

    # ---- 作る・起こす・止める ----
    @classmethod
    def create(cls, w, *, size="default", persist=False, tags=None, idle="900s", display=None, token="none") -> "Box":
        sid = f"sbxci-{uuid.uuid4().hex[:10]}"
        cpu, mem = SIZES[size]
        compute = {"inactivity_timeout": idle}
        if cpu:
            compute.update(cpu=cpu, memory_mib=mem)
        body = {"display_name": display or sid, "spec": {"compute": compute, "storage": {"persistence_enabled": persist}}}
        # 箱の中に Databricks のトークンを置くか。none（既定）: 置かない。full: 起動した人の権限のまま。
        # それ以外はカンマ区切りの API スコープ（例: sql）。PR のコードを流すなら none にする
        if token == "none":
            body["spec"]["identity"] = {"databricks_access_token_included": False}
        elif token != "full":
            body["spec"]["identity"] = {"api_scopes": token.split(",")}
        if tags:
            body["metadata"] = {"custom_tags": tags}
        w.api_client.do("POST", "/api/2.0/sandboxes", query={"sandbox_id": sid}, body=body)
        box = cls(w, sid)
        try:
            box.wait_state("SANDBOX_STATE_RUNNING")
        except Exception:
            try:   # 作った箱を残さない
                box.delete()
            except Exception as e:
                log(f"{sid}: RUNNING にならず、消すのにも失敗した。手で消す: {e}")
            raise
        return box

    def get(self) -> dict:
        return self.w.api_client.do("GET", f"/api/2.0/{self.name}")

    def wait_state(self, want: str, timeout=300):
        t0 = time.time()
        while time.time() - t0 < timeout:
            st = self.get().get("status", {}).get("state")
            if st == want:
                return
            time.sleep(0.25)
        raise TimeoutError(f"{self.id}: {want} にならない")

    def start(self):
        for i in range(120):
            try:
                self.w.api_client.do("POST", f"/api/2.0/{self.name}/start", body={})
                break
            except Exception as e:  # 止めている途中（stopping / terminating）は弾かれる
                msg = str(e).lower()
                if ("stopping" in msg or "terminating" in msg or "settle" in msg) and i < 119:
                    time.sleep(0.5)
                    continue
                raise
        self.wait_state("SANDBOX_STATE_RUNNING")

    def stop(self):
        self.w.api_client.do("POST", f"/api/2.0/{self.name}/stop", body={})

    def delete(self):
        self.w.api_client.do("DELETE", f"/api/2.0/{self.name}")

    # ---- 実行とファイル ----
    def exec(self, script: str, timeout="50s", env=None) -> dict:
        body = {"cmd": "/bin/bash", "args": ["-c", script], "execution_timeout": timeout}
        if env:
            body["envs"] = env
        for i in range(5):  # 起動直後は exec の口がまだ開いていないことがある
            try:
                return self.w.api_client.do("POST", f"/api/2.0/sandbox-exec/{self.name}/exec-sync", body=body)
            except Exception as e:
                if i == 4:
                    raise
                log(f"{self.id}: exec を再試行 ({e.__class__.__name__}: {str(e)[:80]})")
                time.sleep(1 + i)

    def put(self, path: str, data: bytes):
        self.w.api_client.do("PUT", f"/api/2.0/sandbox-files/{self.name}/content", query={"path": path},
                             data=data, headers={"Content-Type": "application/octet-stream"})

    def cat(self, path: str) -> bytes:
        r = self.w.api_client.do("GET", f"/api/2.0/sandbox-files/{self.name}/content", query={"path": path},
                                 raw=True)
        c = r["contents"]
        return c.read() if hasattr(c, "read") else c

    def run_long(self, script: str, tag: str, env=None, timeout_sec=3600) -> tuple[int, str]:
        """55 秒を超えうるコマンド。背景で起動し、終わるまで長めの問い合わせで待つ。"""
        # 回ごとに別のフォルダにする。温めた箱はホームが残るので、前の回の rc を読まないように
        d = f"{HOME}/.sbxci/runs/{uuid.uuid4().hex[:12]}-{tag}"
        self.put(f"{d}/step.sh", script.encode())
        envs = "".join(f"export {k}={json.dumps(str(v))}\n" for k, v in (env or {}).items())
        self.put(f"{d}/env.sh", envs.encode())
        launch = (f"cd {WORK} && setsid -f bash -c '. {d}/env.sh; bash --noprofile --norc -eo pipefail {d}/step.sh > {d}/log 2>&1; "
                  f"echo $? > {d}/rc.tmp && mv {d}/rc.tmp {d}/rc' < /dev/null > /dev/null 2>&1; echo ok")
        r = self.exec(launch)
        if r.get("exit_code") != 0:
            raise RuntimeError(f"起動に失敗: {r}")
        t0 = time.time()
        while time.time() - t0 < timeout_sec:
            # 長めの問い合わせ: 終了コードのファイルを 0.1 秒おきに見る。1 回の sleep は合計で最大 45 秒。処理・通信・再試行の時間は別にかかる
            r = self.exec(f"for i in $(seq 450); do [ -f {d}/rc ] && break; sleep 0.1; done; cat {d}/rc 2>/dev/null", timeout="50s")
            out = (r.get("stdout") or "").strip()
            if out:
                rc = int(out)
                break
        else:
            raise TimeoutError(f"{tag}: {timeout_sec} 秒で終わらない")
        text = self.cat(f"{d}/log").decode(errors="replace")
        return rc, text


# ---------- 作業ツリーを固める ----------
def pack(repo: Path) -> bytes:
    files = subprocess.run(["git", "-C", str(repo), "ls-files", "-z", "-co", "--exclude-standard"],
                           capture_output=True, check=True).stdout.split(b"\0")
    skip = SECRET_RE
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=1) as tf:
        for f in files:
            if not f:
                continue
            name = f.decode()
            p = repo / name
            if skip.search(name) or not p.is_file():
                continue
            tf.add(p, arcname=name, recursive=False)
    return buf.getvalue()


def pack_git(repo: Path) -> dict:
    """リモートにある commit は箱が自分で取り、手元の差分（追跡の変更と未追跡のファイル）だけを送る。"""
    g = lambda *a: subprocess.run(["git", "-C", str(repo), *a], capture_output=True, check=True).stdout
    url = g("remote", "get-url", "origin").decode().strip()
    if not url.startswith("https://"):
        raise SystemExit(f"--source git は https の公開リモートだけ: {url}")
    sha = g("rev-parse", "HEAD").decode().strip()
    diff = g("diff", "--binary", "HEAD")
    untracked = [f for f in g("ls-files", "-z", "-o", "--exclude-standard").split(b"\0")
                 if f and not SECRET_RE.search(f.decode())]
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz", compresslevel=1) as tf:
        for f in untracked:
            pth = repo / f.decode()
            if pth.is_file():
                tf.add(pth, arcname=f.decode(), recursive=False)
    return {"url": url, "sha": sha, "diff": diff, "untracked": buf.getvalue(), "n_untracked": len(untracked)}


def sync_git(box: "Box", src: dict) -> str:
    """箱の ~/work を origin の sha にそろえ、手元の差分を当てる。温めた箱なら fetch は差分だけになる。"""
    script = f"""set -e
if [ -d {WORK}/.git ]; then cd {WORK}; how=reuse; else rm -rf {WORK}; mkdir -p {WORK}; cd {WORK}; git init -q; git remote add origin {src['url']}; how=init; fi
git fetch -q --depth 1 origin {src['sha']}
git checkout -q -f FETCH_HEAD
git clean -q -fdx
echo $how"""
    r = box.exec(script)
    if r.get("exit_code") != 0:
        raise RuntimeError(f"git の取得に失敗: {r.get('stderr')}")
    how = (r.get("stdout") or "").strip()
    if src["diff"]:
        box.put(f"{HOME}/.sbxci/local.diff", src["diff"])
        r = box.exec(f"cd {WORK} && git apply --binary {HOME}/.sbxci/local.diff && echo ok")
        if r.get("exit_code") != 0:
            raise RuntimeError(f"差分を当てられない: {r.get('stderr')}")
    if src["n_untracked"]:
        box.put(f"{HOME}/.sbxci/untracked.tgz", src["untracked"])
        r = box.exec(f"tar -xzf {HOME}/.sbxci/untracked.tgz -C {WORK} && echo ok")
        if r.get("exit_code") != 0:
            raise RuntimeError(f"未追跡のファイルを展開できない: {r.get('stderr')}")
    return how


# ---------- workflow ----------
def subst(s, ctx):
    if not isinstance(s, str):
        return s
    def rep(m):
        expr = m.group(1).strip()
        cur = ctx
        for part in expr.split("."):
            cur = cur.get(part, "") if isinstance(cur, dict) else ""
        return str(cur)
    return re.sub(r"\$\{\{\s*([^}]+?)\s*\}\}", rep, s)


def expand(wf: dict) -> list[dict]:
    """matrix を展開し、needs を展開後のジョブの名前に直す。"""
    out, names = [], {}
    for jid, j in (wf.get("jobs") or {}).items():
        mx = ((j.get("strategy") or {}).get("matrix")) or {}
        keys = [k for k in mx if k not in ("include", "exclude")]
        combos = [dict(zip(keys, v)) for v in itertools.product(*[mx[k] for k in keys])] if keys else [{}]
        names[jid] = []
        for c in combos:
            name = jid if not c else f"{jid} ({', '.join(str(v) for v in c.values())})"
            names[jid].append(name)
            ctx = {"matrix": c}
            out.append({"id": jid, "name": name, "matrix": c, "needs": j.get("needs") or [],
                        "env": {k: subst(v, ctx) for k, v in (j.get("env") or {}).items()},
                        "timeout": int(j.get("timeout-minutes", 60)) * 60,
                        "steps": [{**s, "run": subst(s.get("run"), ctx), "name": subst(s.get("name"), ctx),
                                   "env": {k: subst(v, ctx) for k, v in (s.get("env") or {}).items()}}
                                  for s in j.get("steps") or []]})
    for job in out:
        needs = [job["needs"]] if isinstance(job["needs"], str) else job["needs"]
        job["needs"] = [n for jid in needs for n in names[jid]]
    return out


# ---------- 箱の用意 ----------
def token_kind(identity: dict | None) -> str:
    """箱の spec.identity から、--token と同じ書き方（none / full / スコープのカンマ区切り）を返す。"""
    identity = identity or {}
    if identity.get("databricks_access_token_included") is False:
        return "none"
    if identity.get("api_scopes"):
        return ",".join(identity["api_scopes"])
    return "full"


class Pool:
    def __init__(self, w, name: str | None, size: str, token: str = "none"):
        self.w, self.name, self.size, self.token = w, name, size, token
        self.free: list[Box] = []
        if name:
            for s in w.api_client.do("GET", "/api/2.0/sandboxes").get("sandboxes", []):
                tags = (s.get("metadata") or {}).get("custom_tags") or {}
                if tags.get(POOL_TAG) == name:
                    box = Box(w, s["name"].split("/")[-1])
                    # トークンの設定は作るときに決まり、あとから変えられない。pool の箱が --token と違えば使わない
                    have = token_kind((s.get("spec") or {}).get("identity") or box.get().get("spec", {}).get("identity"))
                    if have != token:
                        raise SystemExit(f"pool {name} の箱 {box.id} はトークンが {have}。--token {token} と違うので使わない"
                                         f"（pool を --token {token} で作り直す）")
                    self.free.append(box)
            log(f"pool {name}: {len(self.free)} 台（トークン {token}）")

    def acquire(self) -> tuple[Box, str]:
        with _lock:
            box = self.free.pop() if self.free else None
        if box:
            st = box.get().get("status", {}).get("state")
            if st != "SANDBOX_STATE_RUNNING":
                box.start()
                return box, "started"
            return box, "warm"
        return Box.create(self.w, size=self.size, token=self.token), "created"

    def release(self, box: Box, how: str, keep: bool):
        if keep:
            return
        if how == "created":
            box.delete()
        else:
            box.stop()  # pool の箱は止めて返す（ホームは残る）


def run_job(job, pool: Pool, tgz, keep: bool) -> dict:
    rec = {"name": job["name"], "phases": {}, "steps": [], "ok": False}
    t = time.time()
    box, how = None, None
    try:
        box, how = pool.acquire()
        rec.update(sandbox=box.id, acquire=how)
        rec["phases"]["acquire"] = round(time.time() - t, 2)
        t = time.time()
        if isinstance(tgz, dict):
            rec["git"] = sync_git(box, tgz)
        else:
            box.put(f"{HOME}/.sbxci/src.tgz", tgz)
            r = box.exec(f"rm -rf {WORK} && mkdir -p {WORK} && tar -xzf {HOME}/.sbxci/src.tgz -C {WORK} && echo ok")
            if r.get("exit_code") != 0:
                raise RuntimeError(f"展開に失敗: {r.get('stderr')}")
        rec["phases"]["upload"] = round(time.time() - t, 2)
        log(f"{job['name']}: 箱 {box.id}（{how}）{rec['phases']['acquire']}s、転送 {rec['phases']['upload']}s")
        ok = True
        for i, s in enumerate(job["steps"]):
            label = s.get("name") or s.get("uses") or (s.get("run") or "").splitlines()[0][:60]
            if s.get("uses"):
                u = s["uses"].split("@")[0]
                if u == "actions/checkout" or u.startswith("actions/setup-"):
                    rec["steps"].append({"name": label, "skipped": "uses を読み飛ばした", "sec": 0})
                    continue
                rec["steps"].append({"name": label, "rc": 1, "sec": 0, "log": f"未対応の uses: {s['uses']}"})
                ok = False
                break
            t = time.time()
            script = s["run"]
            if s.get("working-directory"):
                script = f"cd {json.dumps(s['working-directory'])}\n{script}"
            rc, text = box.run_long(script, f"step{i}", env={**job["env"], **s["env"], "CI": "true", "SBXCI": "1"},
                                    timeout_sec=job["timeout"])
            sec = round(time.time() - t, 2)
            rec["steps"].append({"name": label, "rc": rc, "sec": sec, "log_tail": text[-4000:]})
            log(f"{job['name']}: {label} → rc={rc} {sec}s")
            if rc != 0:
                ok = False
                break
        rec["ok"] = ok
    except Exception as e:
        rec["error"] = f"{e.__class__.__name__}: {e}"
        log(f"{job['name']}: エラー {rec['error']}")
    finally:
        t = time.time()
        if box is not None:
            try:
                pool.release(box, how, keep)
            except Exception as e:   # 片付けに失敗したら、テストが通っていても失敗にする（箱が残っている）
                rec["release_error"] = str(e)
                rec["ok"] = False
        rec["phases"]["release"] = round(time.time() - t, 2)
    return rec


def pool_lock(name: str):
    """同じ手元の中で、同じ pool を使う run を 1 本にする（別の手元からの取り合いは防げない）。"""
    import fcntl
    d = Path.home() / ".cache" / "sbxci"
    d.mkdir(parents=True, exist_ok=True)
    f = open(d / f"pool-{name}.lock", "w")
    try:
        fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        raise SystemExit(f"pool {name} はほかの run が使っている（{d}/pool-{name}.lock）")
    return f


def cmd_run(a):
    w = WorkspaceClient(profile=PROFILE)
    wf = yaml.safe_load(Path(a.workflow).read_text())
    for m in a.matrix:
        k, v = m.split("=", 1)
        jid, key = k.split(".", 1)
        wf["jobs"][jid].setdefault("strategy", {}).setdefault("matrix", {})[key] = [x for x in v.split(",")]
    jobs = expand(wf)
    extra = dict(e.split("=", 1) for e in a.env)
    for j in jobs:
        j["env"].update(extra)
    t0 = time.time()
    if a.source == "git":
        tgz = pack_git(Path(a.repo))
        nbytes = len(tgz["diff"]) + len(tgz["untracked"])
    else:
        tgz = pack(Path(a.repo))
        nbytes = len(tgz)
    t_pack = round(time.time() - t0, 2)
    log(f"{len(jobs)} ジョブ、送る量 {nbytes/1e6:.3f} MB（{a.source}、固めるのに {t_pack}s）")
    lock = pool_lock(a.pool) if a.pool else None   # 同じ手元で同じ pool を 2 本の run が取り合わないように
    pool = Pool(w, a.pool, a.size, a.token)
    done: dict[str, dict] = {}
    pending = {j["name"]: j for j in jobs}
    futs = {}
    with cf.ThreadPoolExecutor(max_workers=a.parallel) as ex:
        while pending or futs:
            for name, j in list(pending.items()):
                if all(n in done for n in j["needs"]):
                    if all(done[n]["ok"] for n in j["needs"]):
                        futs[ex.submit(run_job, j, pool, tgz, a.keep)] = name
                    else:
                        done[name] = {"name": name, "ok": False, "skipped": "needs が失敗"}
                    del pending[name]
            if not futs:
                continue
            fin, _ = cf.wait(futs, return_when=cf.FIRST_COMPLETED)
            for f in fin:
                name = futs.pop(f)
                try:
                    done[name] = f.result()
                except Exception as e:
                    done[name] = {"name": name, "ok": False, "phases": {}, "steps": [], "error": f"{e.__class__.__name__}: {e}"}
    total = round(time.time() - t0, 2)
    ok = all(r["ok"] for r in done.values())
    res = {"workflow": a.workflow, "pool": a.pool, "size": a.size, "jobs": [done[j["name"]] for j in jobs],
           "source": a.source, "pack_sec": t_pack, "bytes": nbytes, "extra_env": a.env, "total_sec": total, "ok": ok,
           "started": time.strftime("%Y-%m-%dT%H:%M:%S%z", time.localtime(t0))}
    if a.out:
        Path(a.out).parent.mkdir(parents=True, exist_ok=True)
        Path(a.out).write_text(json.dumps(res, ensure_ascii=False, indent=2))
    for r in res["jobs"]:
        mark = "ok  " if r["ok"] else "FAIL"
        print(f"{mark} {r['name']:<28} {r.get('acquire', '-'):>8} {r.get('phases', {})}")
    print(f"{'PASS' if ok else 'FAIL'}  全体 {total}s")
    sys.exit(0 if ok else 1)


def cmd_pool(a):
    w = WorkspaceClient(profile=PROFILE)
    if a.op == "warm":
        tgz = (pack_git(Path(a.repo)) if a.source == "git" else pack(Path(a.repo))) if a.setup else None
        have = [s for s in w.api_client.do("GET", "/api/2.0/sandboxes").get("sandboxes", [])
                if ((s.get("metadata") or {}).get("custom_tags") or {}).get(POOL_TAG) == a.name]
        if have:
            raise SystemExit(f"pool {a.name} はもう {len(have)} 台ある。先に pool drop {a.name}")
        def one(i):
            t = time.time()
            box = Box.create(w, size=a.size, persist=True, tags={POOL_TAG: a.name}, idle="600s",
                             display=f"{a.name}-{i}", token=a.token)
            try:
                if a.setup:
                    if isinstance(tgz, dict):
                        sync_git(box, tgz)
                    else:
                        box.put(f"{HOME}/.sbxci/src.tgz", tgz)
                        r = box.exec(f"rm -rf {WORK} && mkdir -p {WORK} && tar -xzf {HOME}/.sbxci/src.tgz -C {WORK} && echo ok")
                        if r.get("exit_code") != 0:
                            raise RuntimeError(f"展開に失敗: {r.get('stderr')}")
                    rc, text = box.run_long(a.setup, "warm")
                    if rc != 0:
                        raise RuntimeError(f"setup が失敗 rc={rc}\n{text[-2000:]}")
                box.stop()
                box.wait_state("SANDBOX_STATE_STOPPED")
            except Exception:   # 温めに失敗した箱は pool に残さない
                box.delete()
                raise
            log(f"{box.id}: 温めて止めた {time.time()-t:.1f}s")
        with cf.ThreadPoolExecutor(max_workers=a.count) as ex:
            list(ex.map(one, range(a.count)))
    elif a.op == "list":
        for s in w.api_client.do("GET", "/api/2.0/sandboxes").get("sandboxes", []):
            tags = (s.get("metadata") or {}).get("custom_tags") or {}
            if tags.get(POOL_TAG) == a.name:
                print(s["name"], s.get("status", {}).get("state"))
    elif a.op == "drop":
        for s in w.api_client.do("GET", "/api/2.0/sandboxes").get("sandboxes", []):
            tags = (s.get("metadata") or {}).get("custom_tags") or {}
            if tags.get(POOL_TAG) == a.name:
                Box(w, s["name"].split("/")[-1]).delete()
                print("deleted", s["name"])


def main():
    ap = argparse.ArgumentParser()
    sp = ap.add_subparsers(dest="cmd", required=True)
    r = sp.add_parser("run")
    r.add_argument("workflow")
    r.add_argument("--repo", default=".")
    r.add_argument("--pool")
    r.add_argument("--size", default="default", choices=list(SIZES))
    r.add_argument("--parallel", type=int, default=32)
    r.add_argument("--out")
    r.add_argument("--keep", action="store_true", help="箱を消さない・止めない（調べる用）")
    r.add_argument("--token", default="none", help="箱に置く Databricks のトークン: none（既定）/ full / API スコープ（例: sql）")
    r.add_argument("--source", default="tar", choices=["tar", "git"], help="tar: 作業ツリーを全部送る / git: 箱が origin から commit を取り、差分だけ送る")
    r.add_argument("--env", action="append", default=[], help="全ジョブに足す環境変数 K=V（workflow の env より強い）")
    r.add_argument("--matrix", action="append", default=[], help="matrix の値を差し替える job.key=v1,v2")
    r.set_defaults(fn=cmd_run)
    p = sp.add_parser("pool")
    p.add_argument("op", choices=["warm", "list", "drop"])
    p.add_argument("name")
    p.add_argument("--count", type=int, default=4)
    p.add_argument("--size", default="default", choices=list(SIZES))
    p.add_argument("--setup")
    p.add_argument("--repo", default=".")
    p.add_argument("--source", default="tar", choices=["tar", "git"])
    p.add_argument("--token", default="none")
    p.set_defaults(fn=cmd_pool)
    a = ap.parse_args()
    a.fn(a)


if __name__ == "__main__":
    main()
