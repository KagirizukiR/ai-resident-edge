# ai-resident-edge

AI住人システムの Customer Edge。顧客VMへ配布され、Discordイベントの機械検知・候補抽出、SQL記憶、同意管理、投稿guard、単一egress配送、観測、署名付き更新を担う。

- 公開設定: public（顧客VMに置かれる実物であり、非公開にしても秘密にならない。同意・プライバシーの主張をコードで検証できることが目的）
- 含むもの: `edge/`、`client/`（ゲートウェイへのHTTP(S)クライアントとack transport契約。平文はloopback限定、別ホスト間は証明書検証付きTLS）、`integration/`（クライアント側の統合アダプタ・検知/生成分離パイプライン・定期生成・常駐ワーカー。サーバ側実装は含まない）、`tools/run_service.py`（Edge常駐入口。設定→候補抽出/記憶/guard/単一egress/adapter/ack outbox/pending・常駐ワーカー/Core HTTPクライアント組立→常駐→SIGTERM安全停止。egressは設定でDiscord実接続/モック切替、Botトークン未設定時はモック起動+明示ログ。送信メンション通知はGateway・REST両経路とも既定全抑制（allowed_mentions.parse=[]、返信先通知も既定なし＝従来同挙動。本文は書き換えず通知だけ止める。許可はedge.egress.mention_*の明示のみでcheck/statusへ露出）。VC経路も設定配線済み: 同意ロール必須・同意記録SQL・撤回即時反映・ローカル文字起こし（faster-whisper）接続点を持ち、Botトークン未設定時はVC無効化+明示ログ）、`tools/discord_session_health.py`（Botセッション確認の薄い入口。Discord REST送信は`edge/discord_live.py`の接続境界だけが行う）、`tools/run_verification.py`＋`integration/verification_runner.py`（検証用runner。セッション確認・Gatewayアダプタ・単一egress・検知/生成分離パイプラインを束ね、preflight・text応答・権限不足検出・metrics・kill switch・同意/VC文字起こしの証拠を台帳へ残す）、`edge/discord_live.py`（discord.py実接続境界。REST polling／REST送信egress向けREST送受信もここだけ）、`edge/rest_polling.py`（Discord REST polling取り込み＋REST送信egress層。**暫定実装・判断10未承認、既定無効**。対象チャンネル履歴を一定間隔取得し新規分だけを既存候補抽出へ渡す。最終取得ID永続化・検知遅れ計測・429即停止・権限不足可視化・5xx/通信失敗のチャンネル単位指数バックオフ（初期30秒・上限600秒・ジッタ±25%、連続失敗と次回試行を永続化し成功でリセット、長引く取得失敗はrest_polling_degraded/fetch_unavailableで報告）を持ち、Gateway取り込みとは設定で切替可能。polling有効かつ実送信モードでは単一egressの送信もREST（POST /channels/{id}/messages）へ切り替え、署名・冪等キー・guard・dead letter整理は既存経路を通し、429・認証失敗の停止は取り込みと送信で共有ゲートが所有する（mock／shadowでは投稿しないため注入しない）。429でdead letter化した指示は既定では運用者の整理操作でのみ再送するが、`edge.rest_polling.auto_resend_rate_limited_dead_letter=true`（既定false）かつREST送信有効の時だけ、共有ゲートのRetry-After解除後かつ指示TTL内の分を冪等キー維持・再送上限3回・最小間隔60秒の既存契約内で自動再送し、監査へaction=auto_resend・理由コードrate_limit_clearedを残す（TTL切れは自動再送せず破棄整理へ残す。check/status/heartbeatへ露出）。429停止・認証失敗・検知遅れ上限超過はescalation kind（rest_polling_rate_limited／rest_polling_auth_failed／rest_polling_degraded、権限不足は既存permission_missing再利用）としてack outbox経由でCore台帳へ状態遷移報告し復帰で解消する（記録はcore.shadow_probe.enabled既定falseが決める））、`edge/transcribe_local.py`（ローカル文字起こし。音声を外部へ送らない）、`requirements.txt`、`examples/edge-config.example.toml`、`deploy/`（Edge用systemd unit・環境変数雛形・導入／更新／障害手順）、`checks/`（外部送信検査とCI入口）
- 含まないもの: 人格核、プロンプト核、モデル振り分け判断、APIキー、顧客トークンの実値、署名の秘密鍵（Edgeは検証用公開鍵だけを持つ）、顧客の会話データ
- 依存: `ai-resident-shared`（署名契約、配線契約、SQLite基盤、設定読み込み）。互換表で固定した版を取り込む。実行時にshared repoへ問い合わせない。配置時はEdge一式とshared一式を同じリリースへ統合する
- Edge配布物検査（秘密・内部識別子・私的マーカーの走査）は、走査表自体を公開しないためcore repo側で本repoとshared repoの実物に対して実施する

## テスト

```bash
# ai-resident-shared を隣に置いた状態で（CIでは _deps/ 配下）
python3 -m checks.run_all
```

個別実行:

```bash
PYTHONPATH=.:../ai-resident-shared python3 -m unittest discover -s edge/tests
PYTHONPATH=.:../ai-resident-shared python3 -m checks.egress_scan
```

実行時依存は `requirements.txt`（PyNaCl、discord.py、discord-ext-voice-recv固定版、faster-whisper、onnxruntime）。秘密情報は設定ファイルへ直書きせず `env:変数名` の参照だけを書く（`examples/edge-config.example.toml` 参照）。

## ライセンス

オープンソースライセンスは付けていない。著作権は限月あ〜るに残る（`COPYRIGHT.md` 参照）。顧客の実行権は契約の使用ライセンスによる。
