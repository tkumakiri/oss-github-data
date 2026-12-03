"""GitHub API から OSS リポジトリのデータを取得し、data/raw に Parquet で追記する。

設計方針（docs/adr/0001 参照）
- raw は append-only。上書き・削除しない。重複（同一IDの複数バージョン）は raw に残り、dbt 側で扱う。
- 増分カーソルはリポジトリ単位で dlt の state に保存する。state は destination（data/raw）にも
  書かれるので、使い捨ての Actions ランナーでも前回の続きから取得できる。

環境変数
- GITHUB_TOKEN           : API トークン（Actions では自動付与。無しだと 60 req/h）
- RAW_BUCKET_URL         : 出力先（既定: <repo>/data/raw）。ローカル検証時は別ディレクトリを指定する
- ONLY_REPOS             : カンマ区切りで対象を絞る（検証用）
- INITIAL_LOOKBACK_DAYS  : 新規リポジトリの Issue/PR 初回取得期間（既定: 30）

エラー処理方針（docs/adr/0003 参照）
- 一時的な失敗（429・5xx・タイムアウト）: dlt の HTTP クライアントが指数バックオフで最大5回リトライする。
  レート制限の 403 はリセット時刻まで待って、そのリポジトリを1回だけやり直す。
- リポジトリ固有の失敗（404・410・451・権限不足の 403、リトライし尽くした一時的失敗）:
  そのリポジトリだけ飛ばし、カーソルは進めない。他のリポジトリは続ける。
- 全体的な失敗（リトライし尽くした一時的失敗が SYSTEMIC_THRESHOLD 件連続）: 以降のリポジトリを処理せず止める。
  それまでに取得したデータは保存する。
- 移管（301 でリダイレクトされ、full_name が変わった）: 取得は続け、repos.yml の修正を促す警告を出す。
- 失敗が1件でもあれば、データを保存したうえで終了コード 1 で終える（Actions の実行は失敗になる）。
"""

from __future__ import annotations

import os
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import dlt
import requests
import yaml
from dlt.sources.helpers.rest_client import RESTClient
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.paginators import HeaderLinkPaginator

ROOT = Path(__file__).resolve().parent.parent
API_BASE = "https://api.github.com"
PER_PAGE = 100
RELEASES_MAX_PAGES = 10
RATE_LIMIT_FLOOR = 20
SYSTEMIC_THRESHOLD = 3  # 一時的失敗がこの件数連続したら全体障害とみなして止める

# 容量削減のため除外する大きなテキスト列
DROP_FIELDS = {"body", "body_html", "body_text"}


def _now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def load_repos() -> list[str]:
    repos = yaml.safe_load((ROOT / "repos.yml").read_text())["repositories"]
    only = os.environ.get("ONLY_REPOS")
    if only:
        wanted = {r.strip() for r in only.split(",") if r.strip()}
        repos = [r for r in repos if r in wanted]
    return repos


def make_client() -> RESTClient:
    token = os.environ.get("GITHUB_TOKEN")
    return RESTClient(
        base_url=API_BASE,
        headers={
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
        },
        auth=BearerTokenAuth(token) if token else None,
        paginator=HeaderLinkPaginator(),
    )


def _respect_rate_limit(response: Any) -> None:
    """残りリクエスト数が少なくなったらリセット時刻まで待つ（初回の大量取得対策）。"""
    remaining = response.headers.get("X-RateLimit-Remaining")
    reset = response.headers.get("X-RateLimit-Reset")
    if remaining is None or reset is None or int(remaining) > RATE_LIMIT_FLOOR:
        return
    wait = max(0, int(reset) - int(time.time())) + 5
    print(f"rate limit nearly exhausted (remaining={remaining}); sleeping {wait}s")
    time.sleep(wait)


def _drop_fields(value: Any) -> Any:
    """ネストした dict / list の中も含めて DROP_FIELDS を除外する。"""
    if isinstance(value, dict):
        return {k: _drop_fields(v) for k, v in value.items() if k not in DROP_FIELDS}
    if isinstance(value, list):
        return [_drop_fields(v) for v in value]
    return value


def _clean(record: dict[str, Any], repo: str, extracted_at: str) -> dict[str, Any]:
    out = _drop_fields(record)
    out["_repo_full_name"] = repo
    out["_extracted_at"] = extracted_at
    return out


@dataclass
class RunReport:
    """実行中に起きた失敗と警告を集め、最後にまとめて報告する。"""

    failures: list[dict[str, str]] = field(default_factory=list)
    warnings: list[dict[str, str]] = field(default_factory=list)
    halted_reason: str | None = None
    _consecutive_transient: int = 0

    def ok(self) -> None:
        self._consecutive_transient = 0

    def fail(self, resource: str, repo: str, kind: str, detail: str) -> None:
        self.failures.append({"resource": resource, "repo": repo, "kind": kind, "detail": detail})
        print(f"[{kind}] {resource} {repo}: {detail}")
        if kind == "transient":
            self._consecutive_transient += 1
            if self._consecutive_transient >= SYSTEMIC_THRESHOLD and not self.halted_reason:
                self.halted_reason = (
                    f"一時的な失敗が {self._consecutive_transient} 件連続したため、"
                    "全体的な障害とみなして以降のリポジトリの処理を止めました"
                )
                print(f"[systemic] {self.halted_reason}")
        else:
            self.ok()

    def warn(self, repo: str, detail: str) -> None:
        self.warnings.append({"repo": repo, "detail": detail})
        print(f"[warning] {repo}: {detail}")


class RateLimited(Exception):
    def __init__(self, reset: int) -> None:
        super().__init__(f"rate limited until {reset}")
        self.reset = reset


def _classify(exc: Exception) -> tuple[str, str]:
    """例外を (分類, 説明) に変換する。分類は repo（そのリポジトリ固有）か transient（一時的）。"""
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        status = exc.response.status_code
        if status in (404, 410, 451):
            return "repo", f"HTTP {status}（存在しない・削除・非公開・法的理由）"
        if status == 403:
            return "repo", "HTTP 403（権限不足）"
        return "transient", f"HTTP {status}（リトライ後も失敗）"
    if isinstance(exc, (requests.ConnectionError, requests.Timeout)):
        return "transient", f"{type(exc).__name__}（リトライ後も失敗）"
    raise exc  # 想定外の例外はバグの可能性が高いので握りつぶさず実行全体を止める


def _raise_if_rate_limited(response: Any) -> None:
    """403/429 のうち、レート制限によるものを RateLimited として区別する。"""
    if response.status_code in (403, 429) and response.headers.get("X-RateLimit-Remaining") == "0":
        raise RateLimited(int(response.headers.get("X-RateLimit-Reset", time.time() + 60)))


def _per_repo(
    report: RunReport, resource: str, repos: list[str], fetch: Callable[[str], Iterator[Any]]
) -> Iterator[Any]:
    """リポジトリごとに fetch を実行し、失敗をリポジトリ単位に閉じ込める。

    fetch はカーソルの更新を最後に行うこと（途中で失敗したらカーソルは進まない）。
    途中までに yield したデータは保存される（raw の重複として許容する）。
    """
    for repo in repos:
        if report.halted_reason:
            return
        for attempt in (1, 2):
            try:
                yield from fetch(repo)
                report.ok()
                break
            except RateLimited as e:
                if attempt == 2:
                    report.fail(resource, repo, "transient", "レート制限（待機後も解消せず）")
                    break
                wait = max(0, e.reset - int(time.time())) + 5
                print(f"rate limited on {resource} {repo}; sleeping {wait}s then retrying once")
                time.sleep(wait)
            except Exception as e:  # noqa: BLE001 - 分類できないものは _classify が再送出する
                kind, detail = _classify(e)
                report.fail(resource, repo, kind, detail)
                break


@dlt.source(name="github")
def github_source(repos: list[str], lookback_days: int, report: RunReport):
    client = make_client()
    extracted_at = _now_iso()
    hooks = {"response": [lambda response, *a, **k: _raise_if_rate_limited(response),
                          lambda response, *a, **k: response.raise_for_status()]}

    @dlt.resource(name="repositories", write_disposition="append")
    def repositories() -> Iterator[dict[str, Any]]:
        """毎回、対象リポジトリの現在の状態を全量取得する（日次スナップショット）。"""

        def fetch(repo: str) -> Iterator[dict[str, Any]]:
            resp = client.get(f"/repos/{repo}", hooks=hooks)
            _respect_rate_limit(resp)
            record = resp.json()
            if record["full_name"].lower() != repo.lower():
                report.warn(
                    repo,
                    f"{record['full_name']} に移管されています。repos.yml を新しい名前に更新してください",
                )
            yield _clean(record, repo, extracted_at)

        yield from _per_repo(report, "repositories", repos, fetch)

    @dlt.resource(name="issues", write_disposition="append")
    def issues() -> Iterator[list[dict[str, Any]]]:
        """前回以降に更新された Issue / PR を取得する（PR は pull_request 列を持つ）。

        since は「以上」で比較されるため、境界の1件は次回も再取得される（raw 上の重複として許容）。
        """
        state = dlt.current.resource_state().setdefault("since_by_repo", {})
        default_since = (datetime.now(timezone.utc) - timedelta(days=lookback_days)).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        def fetch(repo: str) -> Iterator[list[dict[str, Any]]]:
            since = state.get(repo, default_since)
            max_updated = since
            for page in client.paginate(
                f"/repos/{repo}/issues",
                params={
                    "state": "all",
                    "since": since,
                    "sort": "updated",
                    "direction": "asc",
                    "per_page": PER_PAGE,
                },
                hooks=hooks,
            ):
                _respect_rate_limit(page.response)
                rows = [_clean(r, repo, extracted_at) for r in page]
                if rows:
                    max_updated = max(max_updated, max(r["updated_at"] for r in rows))
                    yield rows
            state[repo] = max_updated  # 全ページ取得できたときだけカーソルを進める

        yield from _per_repo(report, "issues", repos, fetch)

    @dlt.resource(name="releases", write_disposition="append")
    def releases() -> Iterator[list[dict[str, Any]]]:
        """前回以降に作成されたリリースを取得する。初回は API 上限（直近 1000 件）まで。

        既知の制約: 作成済みリリースの編集（名称変更・prerelease 解除等）は取得しない。
        初回 1000 件より古いリリースは取得できない。
        """
        state = dlt.current.resource_state().setdefault("last_created_by_repo", {})

        def fetch(repo: str) -> Iterator[list[dict[str, Any]]]:
            last_created = state.get(repo)
            newest = last_created
            done = False
            for page_no, page in enumerate(
                client.paginate(
                    f"/repos/{repo}/releases", params={"per_page": PER_PAGE}, hooks=hooks
                ),
                start=1,
            ):
                _respect_rate_limit(page.response)
                rows = []
                for r in page:
                    if last_created and r["created_at"] <= last_created:
                        done = True
                        continue
                    rows.append(_clean(r, repo, extracted_at))
                if rows:
                    page_max = max(r["created_at"] for r in rows)
                    newest = page_max if newest is None else max(newest, page_max)
                    yield rows
                # GitHub のリスト API は 1000 件（10 ページ）までしか返さない
                if done or page_no >= RELEASES_MAX_PAGES:
                    break
            if newest:
                state[repo] = newest  # 最後まで取得できたときだけカーソルを進める

        yield from _per_repo(report, "releases", repos, fetch)

    return repositories, issues, releases


def write_report(report: RunReport) -> None:
    """失敗と警告を標準出力・Actions の注釈・ジョブサマリーに出す。"""
    in_actions = os.environ.get("GITHUB_ACTIONS") == "true"
    lines = ["## 取り込み結果", ""]
    if report.halted_reason:
        lines += [f"**全体的な障害で停止:** {report.halted_reason}", ""]
        if in_actions:
            print(f"::error title=全体的な障害で停止::{report.halted_reason}")
    if report.failures:
        lines += ["### 失敗（カーソルは進めていません）", "", "| 種類 | リソース | リポジトリ | 内容 |", "|---|---|---|---|"]
        for f in report.failures:
            lines.append(f"| {f['kind']} | {f['resource']} | {f['repo']} | {f['detail']} |")
            if in_actions:
                print(f"::error title={f['repo']} の取り込みに失敗::{f['resource']}: {f['detail']}")
        lines.append("")
    if report.warnings:
        lines += ["### 警告", ""]
        for w in report.warnings:
            lines.append(f"- {w['repo']}: {w['detail']}")
            if in_actions:
                print(f"::warning title={w['repo']}::{w['detail']}")
        lines.append("")
    if not (report.failures or report.warnings or report.halted_reason):
        lines.append("すべてのリポジトリを取得しました。")
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a") as fh:
            fh.write("\n".join(lines) + "\n")
    print("\n".join(lines))


def main() -> None:
    bucket_url = os.environ.get("RAW_BUCKET_URL", str(ROOT / "data" / "raw"))
    lookback_days = int(os.environ.get("INITIAL_LOOKBACK_DAYS", "30"))
    repos = load_repos()

    pipeline = dlt.pipeline(
        pipeline_name="github_raw",
        pipelines_dir=str(ROOT / ".dlt_pipelines"),
        destination=dlt.destinations.filesystem(
            bucket_url=bucket_url,
            layout="{table_name}/dt={YYYY}-{MM}-{DD}/{load_id}.{file_id}.{ext}",
        ),
        dataset_name="github",
    )
    report = RunReport()
    info = pipeline.run(
        github_source(repos, lookback_days, report), loader_file_format="parquet"
    )
    print(info)
    for table, count in (pipeline.last_trace.last_normalize_info.row_counts or {}).items():
        print(f"  {table}: {count} rows")

    write_report(report)
    # 取得できた分は保存済み。失敗が1件でもあれば実行を失敗として終える（人が気づいて直すため）
    if report.failures or report.halted_reason:
        sys.exit(1)


if __name__ == "__main__":
    main()
