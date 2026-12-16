# 導入・運用パッケージ（Edge側・雛形）

| 場所 | 内容 |
|---|---|
| `systemd/ai-resident-edge.service` | Customer Edge常駐unit雛形 |
| `env/edge.env.example` | Edge用環境変数雛形（実値は書かない） |
| `docs/INSTALL.md` | 顧客VM導入手順（Edge側で完結する範囲） |
| `docs/UPDATE_ROLLBACK.md` | 更新とロールバック手順 |
| `docs/INCIDENT.md` | 障害時の一次対応手順（Edge側） |

常駐入口は `tools.run_service`。配置時は本repo（edge一式）と
ai-resident-shared一式を同じリリースへ統合する。署名秘密鍵は
顧客VMに存在せず、Edgeは検証用公開鍵だけを持つ。現段階は
実接続なしの雛形であり、導入・更新・障害手順の訓練に使う。
