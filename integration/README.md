# Edge × Core 統合接続

Customer Edge雛形（`edge/`）とCore Gateway雛形（`core/`）を接続する
統合アダプタと統合テスト。既存の別システムとは隔離されており、
一切参照しない。Python標準ライブラリのみ。実APIキー・秘密情報は使わず、
LLMとDiscord送信はモックである。外部連絡・投稿は行わない。

署名方式は `shared/signing.py` の共通正規化表現で統一されており、
Coreが署名し、Edgeが直接検証する。アダプタは署名を付け直さない。

## 接続方法

```text
イベント辞書
  → adapter.prepare
      Edge候補抽出 → 同意照会 → guard事前判定
      → SQL記憶へ記録 → 鮮度階層予算内で最小文脈
  → adapter.request_core
      最小文脈と信号（数値・真偽のみ）をCoreへ渡す
      Core: 認証 → 自由意志判断 → packet → 上限予約 → モック生成
            → 出力検証 → 署名付き指示
  → adapter.deliver
      Edge形式へ写し、Core署名をEdge側で直接検証する（付け直しなし）
      → 同意を再照会 → guard再検証 → egressモック送信
      → 結果をSQL記憶へ記録 → ack控え（メタデータのみ）
```

`adapter.process_event(event, now)` が上記を1周させる。
段階を分けて呼ぶこともでき、生成中の同意撤回のような
途中状態の検証に使える。

### 変換点

| 項目 | Edge側 | Core側 | アダプタの変換 |
|---|---|---|---|
| 文脈 | `ContextPacket`（鮮度階層付き項目） | 最小文脈文字列 | 階層ラベル付きで畳み、候補本文を末尾へ付ける |
| 信号 | 候補種別・優先度 | `Signals`（数値・真偽） | mention/reply、優先度/100をimportanceへ写す |
| 指示action | `post` / `reply` / `note` / `silence` | `speak` / `silence` / `defer` | speakはreply_to有無でreply/post、silence/deferはsilence |
| 宛先 | `channel_id` | `destination` | そのまま写す |
| 冪等キー | `instruction_id` / `idempotency_key` | `request_id` | request_idを両方へ写す |
| 署名 | 共通正規化表現へのEd25519署名（Core秘密鍵） | 公開鍵で検証 | 署名対象字段と署名をそのまま引き継ぐ。付け直しはしない |

署名対象は `shared/signing.py` の正規化表現であり、テナント、指示ID、
冪等キー、Core行動、配送行動、宛先、返信先、本文ハッシュ、有効期限、
モデル、推定円を含む。配送行動と返信先はCore要求時に渡して署名対象へ
含めるため、変換で未署名の字段が生まれない。

### 失敗時の振る舞い

- Core上限到達・認証失敗・緊急停止: 投稿せず `rejected` として閉じる。
- Core停止・通信失敗: 投稿は一切行わず、候補を上限付きpendingへ
  退避する。`PendingWorker.run_once(now)` がbackoff期限の来た分だけ
  再試行し、試行上限でdead letterへ移す。pending上限超過分は放棄する。
- ack返却: 配送ackは `AckOutbox`（SQLite）へ預け、ワーカーが
  transport経由でCore `handle_ack` へ返す。返却失敗はbackoff再送、
  上限でdead letter。Core側は冪等に受け付け、計測メタデータだけ残す。
- 同意撤回: イベント受付時と配送直前の両方で照会し、どちらでも止まる。
- 署名改竄: 本文・宛先・期限・配送行動・冪等キーの改竄は、
  Edge側の直接検証で止まり、egressへ到達しない。正規署名でも
  期限切れならguardが `expired` で拒否する。
- 二重投稿: 同一イベントの再処理は候補抽出で止まり、
  同一指示の再配送はegressが `duplicate` を返して送信しない。
- Core本文非保持: 統合経路を通した後も、Coreの `stored_state()` に
  文脈本文・生成文・トークンが現れないことをテストで確認する。

## テスト

```bash
cd ~/workspace/ai-resident-prototype
python3 -m unittest discover -s integration/tests -t . -v
```

確認範囲: 1周の配送とack、沈黙判断、Core本文非保持、
Core上限到達、Edge頻度上限、同意撤回（受付前・生成中）、
署名改竄（本文・宛先・期限・配送行動・冪等キー）、期限切れ、
署名の付け直しが無いこと、二重投稿防止（イベント・指示）、
Core停止時の非暴走とpending上限。

## HTTP transport（localhost限定・平文）

クライアント側 `client/http_client.py` の `HttpCoreClient` と
サーバ側 `core/http_server.py` の `CoreHttpServer` が
Edge⇔CoreのHTTP往復を担う。クライアントは配布対象であり、
`shared/wire.py` の配線契約だけに依存してcoreをimportしない。
サーバ側は配布対象外である。クライアントはゲートウェイと同じ顔
（`handle_decide` / `handle_ack`）を持つため、アダプタへそのまま
注入できる。顧客トークン認証、nonce＋時刻窓（±300秒）のリプレイ
防止、request_id冪等、ack返却、heartbeat、healthを含む。
接続失敗は `ConnectionError`（アダプタがpending退避）、認証・上限
などの4xxは配線契約のエラー型（アダプタがrejected）へ戻す。

**TLS境界**: この雛形は平文HTTPでlocalhost限定であり、loopback
以外へのbind・接続をコードで拒否する。本番で別ホスト間を接続する
場合は、TLS終端（証明書検証付きHTTPS／mTLS）をtransportの外側で
用意するか、HTTPS対応transportへ差し替えること。平文のまま外部へ
出すと顧客トークンと最小文脈が盗聴・改竄されるため禁止である。

## 常駐ワーカーと定期生成

`resident_worker.py` の `ResidentWorker` が周期タスクを常駐実行する。
`build_resident_worker()` はpending再送・ack flush、保持期間sweep、
heartbeat、定期生成の標準構成を組み立てる。停止信号
（`stop()`／SIGTERM／SIGINT）で実行中タスク完了後に安全に止まり、
タスク失敗は隔離される。

`notes.py` の `PeriodicGenerator` が要約・ノート定期生成の接続点で
ある。頻度上限はノート1日1回、要約週2回（最小間隔3.5日）で、
配送成功で数える。文脈は鮮度階層と種別予算で切り詰め、Core経由で
生成し、署名検証・guard再検証・egress配送・Edge記憶記録まで行う。
素材が無い日は生成せず上限も消費しない。失敗時はクールダウン後に
再試行し、request_idは決定的に作って二重生成を防ぐ。

## 固定事実の確認質問レーンと予算超過通知

`pinned_lane.py` の `PinnedConfirmationLane` が確認待ち候補の提示を
束ねる。質問文は `shared.wire` の定型テンプレートから機械生成し、
ゲートウェイの機械署名（定型文だけ署名。LLM・自由意志・上限予約を
通らない）→署名検証→`guard.verify_mechanical`（kill switch・宛先
契約。本人申告は申告チャンネル、第三者申告は本人DMだけ）→egress
の単一経路で配送する。再提示は発生直後・1日後・3日後の最大3回、
候補失効（7日）後は提示しない。機械署名はHTTP transport
（`POST /v1/mechanical-confirmation`）でも到達でき、入口
（`tools.run_service`）が発言キュー→機械判定（提案・定型回答の
確定）→提示→ack outbox返却までを配線する。署名成立後の配送・
拒否はどちらもack/nackを返し、Core側に結果不明の滞留を作らない。

第三者申告は、他人へのメンションがちょうど1人の発言だけを主体特定
済みとして投入する（自由文の名前推測はしない。複数メンション・主体
未特定の第三者表現は投入しない）。第三者申告は自動登録されず確認
質問が本人DMへ提示され、確定は本人の定型回答（完全一致）だけが行う。
申告者・他人・自由文では確定しない。提示メッセージIDは配送台帳へ
紐付け、複数確認待ちでは定型回答の返信先（reply_to）で対象候補を
一意照合する。reply_toなしで複数待ちの時と、reply_to不一致・他人の
候補・種別不一致の時は確定しない（最古一致フォールバックなし）。
reply_toなしで種別一致が1件だけの時はその1件を確定する。

固定事実が文脈予算に収まらず生成が閉じた場合と、登録上限超過で
確定が閉じた場合は、メタデータだけ（件数・必要量・予算。本文なし）
を `budget_alert_sink` へ渡す。運用通知の文面生成と実配送は注入先
（ops側 `pinned_budget_alert_sink`）が担い、重複抑制は通知
dispatcher の dedupe 窓で行う。

## 未実装範囲

- 本番通信経路のTLS終端と接続再試行の高度化。HTTP transport雛形は
  localhost限定・平文まで実装済み（上記TLS境界を参照）。
- 検証用公開鍵の実配布。署名はEd25519非対称方式へ移行済みで、
  Edgeは公開鍵（複数可。ローテーション重複期間用）で検証だけを行う。
  鍵管理手順は `deploy/docs/KEY_MANAGEMENT.md`。
- ack返却とpending再送の本番TLS transport。常駐ループ、ack outbox、
  backoff・dead letter、Core ack受付API、HTTP transport（localhost
  限定）までは実装済み。TLS終端の用意が残る。
- VC経路の実接続: VC常駐、音声切り出し、実文字起こし、VC応答。
  同意パイプライン（`edge/voice.py`）の判定・隔離・要求の形と、
  `voice_transcript` 候補の同意照会接続点までは実装済み。
- 実Discord送信と実LLM接続。どちらもモックのままである。
- 顧客トークンの保管方式。
  設定ファイル読み込み（秘密情報は `env:` 参照のみ）と顧客導入の
  初期化手順は `shared/config.py` と `tools/init_customer.py` にある。
  実鍵そのものは扱わない。
