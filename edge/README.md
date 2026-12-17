# Customer Edge MVP雛形

AI住人システムのCustomer Edge（相手方VM側）のMVP雛形。
既存の別システムとは隔離されており、一切参照しない。
Python標準ライブラリのみ。Discord実接続はなく、イベントは辞書で受ける。

## 境界

各モジュールは単一責務・所有state・公開APIを持ち、依存は `contracts`
（受け渡し型と署名）だけに寄せる。他モジュール内部へ直接アクセスせず、
循環importはテストで検査する。

| モジュール | 責務 | 所有state | 公開API |
|---|---|---|---|
| `candidate.py` | 機械的候補抽出、重複排除、優先度付け。LLMを呼ばない | 既処理イベントID | `extract(event)` / `mark_processed(id)` |
| `memory.py` | SQLite記憶、鮮度階層抽出（immediate/today/recent_7d/archive、階層予算付き）、固定事実（安全・禁止・約束・確定予約を鮮度と独立に常時抽出） | 記憶テーブル、固定事実テーブル | `record(...)` / `context_for(candidate, now)` / `delete_user(id)` / `pin_fact(...)` / `unpin_fact(id)` / `pinned_facts_for(channel)` |
| `pinned_classifier.py` | 固定事実候補の機械判定（分類・自動登録/確認/棄却）。LLMなし | なし | `classify(text, actor_role)` |
| `pinned_registration.py` | 固定事実の登録・確認・解除・訂正フローと監査台帳。保持はmemoryの公開API経由 | 確認待ち候補、監査台帳 | `propose(...)` / `confirm(id, actor, now)` / `unpin(...)` / `correct(...)` |
| `pinned_delivery.py` | 確認質問の配送台帳と再提示間隔（即時・1日後・3日後の最大3回）。本人申告は申告チャンネル、第三者申告は本人DMだけ。質問文・候補本文は保持しない | 配送台帳（宛先・提示回数・次回時刻） | `enqueue(candidate, now)` / `tick(now, deliver_fn)` / `close(id)` |
| `consent.py` | 同意記録と撤回状態の正本。時刻指定・区間全体の同意判定も履歴から行う | 同意記録テーブル | `grant` / `revoke` / `is_consented(user, scope, at, through)` / `history` |
| `guard.py` | チャンネル許可、頻度上限、連続制限、kill switch、投稿前再検証 | 上限カウンタ、連続数、停止状態 | `precheck` / `verify` / `note_human_activity` / `note_posted` / `set_kill_switch` |
| `egress.py` | Discordへの唯一の送信経路。署名・冪等キー必須、dead letter | 配送台帳、dead letter | `deliver(instruction, now)` / `status(key)` / `dead_letters()` |
| `contracts.py` | 受け渡し型（Candidate / ContextPacket / Instruction / Ack / GuardVerdict）。署名は `shared/signing.py` のEd25519共通方式 | なし | 型定義、`verify_signature`（公開鍵で検証だけ。署名手段は持たない） |
| `observe.py` | heartbeat送信判定、権限preflight実行 | 最終送信時刻、preflight結果 | `HeartbeatSender.tick(now)` / `PermissionPreflight.run()` |
| `update.py` | 署名付き更新manifestの検証、カナリア確定・ロールバック判定 | 現在版・直前版・適用待ち版 | `stage` / `confirm_applied` / `rollback_decision` |
| `discord_adapter.py` | Gatewayイベント正規化、送信要求の形、モックtransport | なし（モックは送信記録） | `normalize_gateway_event` / `make_sender` |
| `retention.py` | 保持期間ポリシーと定期削除、削除請求台帳、バックアップローテーション | 削除請求台帳 | `request_deletion` / `process_deletion_requests` / `run_sweep` |
| `voice.py` | VC同意パイプライン。同意が発話区間全体を覆い、要求作成時点でも撤回されていない区間だけ文字起こし要求化する。区間開始後の同意・区間中の撤回・複数話者・非同意区間は隔離・音声ゼロ上書き | 隔離ログ（メタデータのみ） | `VoicePipeline.process(segment, now)` |

永続化: `db_path` を渡すと、記憶・同意・既処理イベントID・outbox
（冪等キー、dead letter、未配送pending）が同じSQLiteファイルへ残り、
再起動後も二重投稿防止と再送対象が維持される。スキーマ移行は
モジュール単位のnamespaceで版管理し、バックアップ・復元は
`shared.storage` の手順を使う。

同意状態は guard が直接読まず、呼び出し側が `consent.is_consented(...)`
の結果を `guard.verify(..., consent_ok=...)` へ渡す。

## 処理の流れ（雛形の範囲）

```text
イベント辞書
  → candidate.extract        候補抽出・重複排除
  → guard.precheck           チャンネル・頻度・連続制限の事前判定
  → memory.context_for       鮮度階層の予算内で最小文脈
  → （Coreへ要求。未実装）
  → guard.verify             署名付き指示の再検証（同意結果を渡す）
  → egress.deliver           署名・冪等キー検証、モック送信、台帳記録
```

## テスト

```bash
cd ~/workspace/ai-resident-prototype
python3 -m unittest discover -s edge/tests -v
```

## 未実装範囲

- Discord Gateway実接続、再接続、実送信transport
  （イベント正規化と送信要求の形、モックtransportまでは実装済み）
- VC常駐の実接続、音声切り出しの実配線、文字起こし結果の受け取り
  （同意パイプラインの判定・隔離・要求の形までは実装済み）
- heartbeatの実送信経路と劣化通知の配送
  （送信判定とpreflight実行までは実装済み）
- 更新パッケージの取得、実ファイル置き換え、再起動
  （署名検証とロールバック判定までは実装済み）
- Coreへの要求送信（認証、最小文脈、ack返却の通信経路）
- outboxワーカーの常駐ループ（backoff期限判定付き `retry_pending` と
  integration側ワーカーまでは実装済み。タイマー駆動は呼び出し側）
- 要約生成（保持期間ポリシーと定期削除は実装済み:
  記憶180日、同意記録は契約期間中＋終了後90日、削除請求14日目標、
  バックアップ30日ローテーション）
- 検証用公開鍵の実配布（env参照・権限600ファイル前提で注入し、指紋照合・ローテーション・失効手順は `deploy/docs/KEY_MANAGEMENT.md` に定義済み。Edgeに署名秘密鍵は置かない）
