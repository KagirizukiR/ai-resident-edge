# 導入・運用パッケージ（Edge側・雛形）

| 場所 | 内容 |
|---|---|
| `systemd/ai-resident-edge.service` | Customer Edge常駐unit雛形 |
| `env/edge.env.example` | Edge用環境変数雛形（実値は書かない） |
| `docs/INSTALL.md` | 顧客VM導入手順（Edge側で完結する範囲） |
| `docs/UPDATE_ROLLBACK.md` | 更新とロールバック手順 |
| `docs/INCIDENT.md` | 障害時の一次対応手順（Edge側） |

常駐は監督入口 `tools.update_restart` 経由で起動し、監督入口が
常駐入口 `tools.run_service` を子プロセスとして所有する。署名付き
更新の配布経路（取得→検証→カナリア適用→再起動）は
`tools/update_distribution.py` にあり、切替は EnvironmentFile の
`AI_RESIDENT_UPDATE_SOURCE_DIR`（空=無効・監督のみ）で行う。
詳細は `docs/UPDATE_ROLLBACK.md`。配置時は本repo（edge一式）と
ai-resident-shared一式を同じリリースへ統合する。署名秘密鍵は
顧客VMに存在せず、Edgeは検証用公開鍵だけを持つ。現段階は
実接続なしの雛形であり、導入・更新・障害手順の訓練に使う。
