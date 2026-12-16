# ai-resident-edge

AI住人システムの Customer Edge。顧客VMへ配布され、Discordイベントの機械検知・候補抽出、SQL記憶、同意管理、投稿guard、単一egress配送、観測、署名付き更新を担う。

- 公開設定: public（顧客VMに置かれる実物であり、非公開にしても秘密にならない。同意・プライバシーの主張をコードで検証できることが目的）
- 含むもの: `edge/`、`client/`（ゲートウェイへのHTTPクライアントとack transport契約）、`integration/`（クライアント側の統合アダプタ・定期生成・常駐ワーカー。サーバ側実装は含まない）、`tools/run_service.py`（Edge常駐入口）、`examples/edge-config.example.toml`、`deploy/`（Edge用systemd unit・環境変数雛形・導入／更新／障害手順）、`checks/`（外部送信検査とCI入口）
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

Python標準ライブラリのみ。秘密情報は設定ファイルへ直書きせず `env:変数名` の参照だけを書く（`examples/edge-config.example.toml` 参照）。

## ライセンス

オープンソースライセンスは付けていない。著作権は限月あ〜るに残る（`COPYRIGHT.md` 参照）。顧客の実行権は契約の使用ライセンスによる。
