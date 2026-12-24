"""外部送信検査。

単一egress境界として指定されたモジュール以外が、外部送信能力
（socket/http/urllib等の直接利用）を持たないことをAST走査で機械検査する。
許可リストは明示し、各項目に理由を持つ。新しい送信経路が必要になったら、
既存境界へ寄せるか、理由付きで許可リストへ追加すること。
"""
from __future__ import annotations

import ast
from dataclasses import dataclass
from pathlib import Path

# ネットワーク送信能力を持つimportのルート名。
NETWORK_IMPORT_ROOTS = frozenset({
    "socket", "urllib", "http", "ssl",
    "requests", "httpx", "aiohttp", "websocket", "websockets",
    "smtplib", "ftplib", "poplib", "imaplib", "telnetlib",
})
# 送信検査を迂回できる能力。境界モジュールでも許可しない。
BYPASS_IMPORT_ROOTS = frozenset({"subprocess", "importlib", "ctypes"})
BYPASS_CALLS = frozenset({"__import__", "eval", "exec"})
BYPASS_ATTRS = frozenset({("os", "system"), ("os", "popen")})

# 許可リスト: 相対パス -> (許可するimportルート, 理由)。
# "network" は NETWORK_IMPORT_ROOTS 全体を意味する。
ALLOWLIST: dict[str, tuple[frozenset[str], str]] = {
    "edge/egress.py": (frozenset({"network"}),
                       "Edgeの単一egress。Discord実送信はここにだけ実装する"),
    "edge/discord_adapter.py": (frozenset({"network"}),
                                "Discord接続境界。送信transportはここにだけ置く"),
    "edge/discord_live.py": (frozenset({"network"}),
                             "discord.py実接続境界。Gateway接続とegress注入"
                             "transport、同意限定VC受信はここにだけ置く"),
    "client/http_client.py": (frozenset({"http", "ssl"}),
                              "Edge側HTTP(S)クライアント境界（配布対象）。"
                              "平文はloopback限定、別ホスト間は証明書検証付き"
                              "TLSをコードで強制する"),
    "edge/groq_client.py": (
        frozenset({"urllib"}),
        "Groq生成の単一HTTP境界（レーンC第274波）。送信先は"
        "api.groq.com chat completions固定・redirect拒否・キーは"
        "env参照のみで値は記録しない。影武者生成段からだけ使う"),
    "edge/tests/test_shadow_round.py": (
        frozenset({"urllib"}),
        "Groq境界テストでHTTPError(429)を合成するだけ。"
        "opener注入で実接続・実キーは使わない"),
    "edge/tests/test_discord_live.py": (
        frozenset({"urllib"}),
        "Botセッション確認テストでHTTPError/URLErrorを合成するだけ。"
        "opener注入で実接続はしない"),
    "edge/customer_status.py": (
        frozenset({"http"}),
        "顧客向け状態表示のローカルHTTPサーバ境界。bindはloopback"
        "限定をコードで強制し、読み取り専用・本文/秘密なしの集計だけ"
        "を返す。外部送信は持たない"),
    "edge/tests/test_consent_status_wiring.py": (
        frozenset({"http"}),
        "loopback状態表示サーバへのテスト用クライアント"),
    "edge/tests/test_rest_polling.py": (
        frozenset({"http", "socket", "urllib"}),
        "127.0.0.1モックRESTサーバとテスト用transportだけ。"
        "socketはDNS失敗等の通信失敗例外を合成するためだけに使い、"
        "実Discordへの接続・実トークン使用はしない"),
    "edge/tests/test_update_venv.py": (
        frozenset({"subprocess"}),
        "venv再導入テストで合成venvのpythonを固定argv実行し"
        "導入済み合成pkgの版を確認するだけ。ネットワークは使わない"),
    "edge/update_venv.py": (frozenset({"subprocess"}),
                          "lock変更版のvenv再導入実行経路。staging venv"
                          "構築（python -m venv）とオフライン束からの"
                          "pip install --no-index --require-hashes を"
                          "固定argv（shellなし）で実行するだけであり、"
                          "ネットワーク取得・送信は持たない（第323波）"),
    "tools/update_restart.py": (frozenset({"subprocess"}),
                          "更新適用後の再起動監督入口。常駐入口を固定argv"
                          "（shellなし）で子プロセス所有し、停止・起動・"
                          "health確認だけを行う。ネットワーク送信は持たない"),
    "checks/run_all.py": (frozenset({"subprocess"}),
                          "CI入口。固定argvでローカルテストを実行するだけで、"
                          "shellもネットワークも使わない"),
}


@dataclass(frozen=True)
class Violation:
    path: str
    line: int
    kind: str
    detail: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line}: [{self.kind}] {self.detail}"


def _allowed_roots(relpath: str) -> frozenset[str]:
    entry = ALLOWLIST.get(relpath)
    if entry is None:
        return frozenset()
    roots = set(entry[0])
    if "network" in roots:
        roots.discard("network")
        roots |= NETWORK_IMPORT_ROOTS
    return frozenset(roots)


def scan_source(relpath: str, source: str) -> list[Violation]:
    """1ファイル分のソースを検査する。"""
    allowed = _allowed_roots(relpath)
    violations: list[Violation] = []
    tree = ast.parse(source, filename=relpath)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names = [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = [node.module] if node.module else []
        else:
            names = []
        for name in names:
            root = name.split(".")[0]
            if root in NETWORK_IMPORT_ROOTS and root not in allowed:
                violations.append(Violation(
                    relpath, node.lineno, "network-import",
                    f"{name} は単一egress境界以外でimportできない"))
            elif root in BYPASS_IMPORT_ROOTS and root not in allowed:
                violations.append(Violation(
                    relpath, node.lineno, "bypass-import",
                    f"{name} は送信検査を迂回できるため許可リスト以外で使えない"))
        if isinstance(node, ast.Call):
            func = node.func
            if isinstance(func, ast.Name) and func.id in BYPASS_CALLS:
                violations.append(Violation(
                    relpath, node.lineno, "bypass-call",
                    f"{func.id}() は動的実行で送信検査を迂回できる"))
            elif isinstance(func, ast.Attribute) and isinstance(func.value, ast.Name):
                if (func.value.id, func.attr) in BYPASS_ATTRS:
                    violations.append(Violation(
                        relpath, node.lineno, "bypass-call",
                        f"{func.value.id}.{func.attr}() は外部コマンド実行で"
                        "送信検査を迂回できる"))
    return violations


def scan_tree(root: Path) -> list[Violation]:
    """このツリーの.pyファイルを検査する（依存ツリーは除く）。"""
    violations: list[Violation] = []
    for path in sorted(root.rglob("*.py")):
        if {"__pycache__", "_deps", ".git"} & set(path.parts):
            continue
        relpath = path.relative_to(root).as_posix()
        violations.extend(scan_source(relpath, path.read_text(encoding="utf-8")))
    return violations


def main() -> int:
    root = Path(__file__).resolve().parent.parent
    violations = scan_tree(root)
    for violation in violations:
        print(violation)
    print(f"egress scan: {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == "__main__":
    raise SystemExit(main())
