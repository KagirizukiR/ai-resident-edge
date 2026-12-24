# Customer Edge 配布物 README

この配布物は、顧客VMで動く Customer Edge（Discordイベントの機械
検知・候補抽出、SQL記憶、同意管理、投稿guard、単一egress配送、
観測、署名付き更新の適用）一式です。生成側の核・署名秘密鍵・
他顧客のデータは含まれません。Edgeが持つ秘密は、自tenantの
顧客トークンと自Discord Botトークンだけです（どちらも配布物には
含まれず、導入時に環境変数ファイルへ記入します）。

## 同梱物

- `edge/`、`client/`、`integration/`、`shared/` — 実行コード
  （`shared/` は署名検証・配線契約・SQLite基盤・設定読み込み）
- `tools/run_service.py` — Edge常駐入口
- `tools/update_restart.py` — 監督入口（常駐入口を子として所有し、
  署名付き更新の取得→検証→カナリア適用→再起動を行う）
- `tools/update_distribution.py`、`tools/run_verification.py`、
  `tools/discord_session_health.py` — 更新取得・検証・確認の入口
- `examples/edge-config.example.toml` — 設定雛形
- `deploy/env/edge.env.example` — 環境変数雛形（実値は書かない）
- `deploy/systemd/ai-resident-edge.service` — systemd unit雛形
- `deploy/docs/INSTALL.md` — 導入手順
- `deploy/docs/UPDATE_ROLLBACK.md` — 更新とロールバック手順
- `deploy/docs/INCIDENT.md` — 障害時の一次対応手順
- `deploy/LICENSE.txt` — ライセンス表記
- `requirements.txt` — 実行時依存（版範囲固定、オンライン経路用）
- `requirements-lock.txt` — オフライン導入用の固定版lock
  （全38件・sha256付き。3.11/3.12では37件、3.13/3.14ではaudioop-lts含む38件。別束のオフライン依存束と対で使う）
- `VERSION` — 本配布物の版
- `package-manifest.json` — 同梱ファイル一覧と各ファイルの
  sha256（改変・欠落の機械確認用）

## 顧客VM最小要件（実測値）

| 項目 | textのみ | VC文字起こし併用 |
|---|---|---|
| RAM | 最低512MB／推奨1GB | 最低2GB／推奨4GB（他サービス同居時） |
| CPU | 1コア | 最低1専有コア／推奨2コア |
| ディスク空き | 最低1.5GB／推奨2GB | 最低2GB／推奨2.5GB（VM全体は10GB級） |
| Python | 3.11〜3.14 | 3.11〜3.14 |
| OS | Linux + systemd | Linux + systemd |

根拠（実測）: text常駐は監督＋子プロセス合計約102MiB。
VC文字起こし（ローカルASR small int8＋VAD）併用時は文字起こし
実行中の合計約722MiB、仮想メモリピーク約1.26GiBのため、
RAM 1GBではOS込みで逼迫しswap前提になるので不可（最低2GB）。
CPUは専有1コアでも実時間の約1/3で文字起こしできるが、
常駐と同時実行するため2コアを推奨。Pythonは標準ライブラリ
`tomllib` を使うため3.11〜3.14が対象（`tomllib` のため
3.10以下では起動せず、3.15以上は未実測）。arm64はqemu隔離
実測のみで実機未実証。

ディスク空きの根拠（textのみ実測）:

- 導入中は依存束tar（約360MB）＋展開先（約363MB）＋設置先
  （配布物＋venv、約468MB）で約1,190MBを使う。導入完了後は
  依存束tarと展開先（`/opt/ai-resident-deps`）を削除してよく、
  設置先約468MBだけが残る。
- DBは月3,000生成・住人本文平均200字の前提で約8.7MB／月
  成長し、12か月で約104.5MBになる。生成数が多い・本文が
  長い場合は比例して増える。
- 暗号化世代バックアップは圧縮が無く1世代≒DBと同サイズ。
  既定7世代では12か月時点で世代分約731.5MB、設置先＋DB＋
  7世代の定常使用量は約1,303MB、バックアップ作成／復元時の
  一時ファイル込みで約1,512MBに達する。このため空きは
  最低1.5GB、ログ・更新staging分の余裕を見て推奨2GB。
- 世代上限を3へ下げると12か月定常は約885MB、作成時
  一時ファイル込みでも約1,094MBに収まる。空きが厳しい場合は
  世代数を下げるか、保管先を別ボリューム／別媒体へ置く。
- VC文字起こし併用はASRモデル分（配布物＋依存＋モデルで
  約860MiB）が上乗せされるため、最低2GB／推奨2.5GBとする。

大規模DBバックアップのメモリ: 作成／復元は256KiBチャンク単位の
ストリーミング処理で、ピークはDBサイズに比例しない。141.0MiBの
合成DB実測では作成ピーク12.5MiB・復元ピーク11.4MiBだった
（512MiB／1コア制限下）。旧版の「ピーク約4.1倍・DB約125MiB超で
512MB超過」という制約は解消した。所要は暗号化高速化により、
141MiB換算でCPU約20〜21秒級（1コア換算の推定値。実機・負荷で
変動するため数十秒級と見る）。メモリ面では常駐との同時実行でも
余裕があり、閑散時刻・常駐停止を必須とする推奨は緩和できる。
ただしCPUを数十秒級占有するため、生成が集中する時刻を避ける
配慮は引き続き推奨する（必須ではない）。

## 起動手順（要約。詳細は deploy/docs/INSTALL.md）

前提: Linux + systemd、Python 3.11〜3.14、上記最小要件。
専用ユーザー
`ai-resident` で常駐させ、rootで常駐させません。配置先は
`/opt/ai-resident`、設定は `/etc/ai-resident`、データは
`/var/lib/ai-resident` を想定します。

1. 配布物を展開して配置し、依存を入れます。

   ```bash
   sudo useradd --system --home /var/lib/ai-resident ai-resident
   # 権限はumask任せにしない（umask 077では起動できない）。
   sudo install -d -m 755 /opt/ai-resident /etc/ai-resident
   sudo install -d -m 700 -o ai-resident -g ai-resident \
     /var/lib/ai-resident
   sudo tar -xzf ai-resident-edge-<版>.tar.gz -C /opt/ai-resident
   cd /opt/ai-resident
   # 依存は設置先venvへ（OS標準pythonへのpip installは
   # externally-managed環境で拒否される。python3-venv前提）。
   sudo python3 -m venv .venv
   # 標準はオフライン依存束（別束、約362MB。Linux x86_64 /
   # glibc 2.28以上 / CPython 3.11・3.12・3.13・3.14）でネットワークなし導入。
   sudo install -d -m 755 /opt/ai-resident-deps
   sudo tar -xzf ai-resident-edge-offline-deps-<版>.tar.gz \
     -C /opt/ai-resident-deps
   sudo .venv/bin/pip install --no-index \
     --find-links /opt/ai-resident-deps/wheelhouse \
     --require-hashes -r requirements-lock.txt
   # 対象外環境のみ（ネットワーク必須）:
   # sudo .venv/bin/pip install -r requirements.txt
   # 更新適用が設置先を原子置換するため/optも専用ユーザー所有。
   sudo chown -R ai-resident:ai-resident \
     /opt/ai-resident /var/lib/ai-resident
   # 導入完了後、依存束tarと展開先は削除してよい（約722MB解放。
   # 再導入・依存更新時は依存束を再取得する）。
   sudo rm -rf /opt/ai-resident-deps \
     ai-resident-edge-offline-deps-<版>.tar.gz
   ```

2. 設定を作ります。`examples/edge-config.example.toml` を
   `/etc/ai-resident/edge-config.toml` へ写し、tenant_id、
   DBパス、同意ロールID、対象チャンネルを実値へ置き換えます。
   秘密は設定へ直書きせず、`env:変数名` の参照だけを残します。

3. 環境変数ファイルを作ります（権限600）。

   ```bash
   sudo install -m 600 -o ai-resident -g ai-resident \
     deploy/env/edge.env.example /etc/ai-resident/edge.env
   # /etc/ai-resident/edge.env へ実値を記入する（雛形自体へは書かない）
   ```

   顧客トークンと検証用公開鍵は提供者から安全な経路で受け取り、
   公開鍵は指紋を帯域外で照合してから記入します。署名秘密鍵は
   顧客VMへ置きません（Edgeは公開鍵で検証だけを行います）。

4. 起動前チェックを通します。秘密の実値は表示されません。
   `ok: true` と、出力の公開鍵指紋が提供者側の指紋と一致する
   ことを確認します。

   ```bash
   # envは入口の --env-file で読ませる（xargs経由はコメント行で
   # 壊れ秘密値がpsへ露出するため使わない）。
   cd /opt/ai-resident
   sudo -u ai-resident .venv/bin/python -m tools.run_service \
     --role edge --config /etc/ai-resident/edge-config.toml \
     --env-file /etc/ai-resident/edge.env --check
   ```

5. systemd unitを入れて起動し、heartbeatを確認します。

   ```bash
   sudo cp deploy/systemd/ai-resident-edge.service \
     /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now ai-resident-edge
   sudo systemctl status ai-resident-edge
   journalctl -u ai-resident-edge -n 50
   cat /var/lib/ai-resident/edge-heartbeat.json
   ```

## Core接続のTLS設定（別ホスト間は必須）

EdgeからCoreへの接続は、別ホスト間では証明書検証付きTLSが必須で、
平文接続はコードが拒否します。設定は生成済み `edge-config.toml`
の `[edge.core_connection]` に入っています。

- 公開CA方式: `host`（証明書の名前と一致）・`port`・
  `use_tls = true` だけです。追加ファイルはありません。
- 自己署名＋指紋ピン留め方式（ドメイン未確定時）: 提供者から
  受け取った証明書ファイルを、設定の `ca_file` が指す場所
  （例 `/etc/ai-resident/tls/core-ca.pem`、権限644）へ置きます。
  `pinned_cert_sha256` の指紋は、証明書ファイルとは別経路で
  伝えられた値と一致することを確認してから起動します。
  一致しない場合は接続が拒否されます（平文へは落ちません）。
- 受け取らないもの: CoreのTLS秘密鍵・署名秘密鍵。これらを
  顧客VMへ置くことはありません。
- 起動前チェック出力の `core_use_tls` / `core_tls_ca_file_set` /
  `core_tls_pin_set` で、設定が読み取れていることを確認します。
  証明書の期限切れ・指紋不一致は接続失敗として可視化され、
  提供者側での証明書更新と指紋の再照合が必要です。

## 外部へ出ないモック1周確認（導入前・訓練用）

設定の `[edge.egress] mode = "mock"` にすると、送信先は
ローカルのモックsink（JSONL、本文なし・文字数とsha256だけ）に
なり、入力は `mock_inbox_path` のJSONL（1行1イベント）から
読みます。外部へは何も出ません。Botトークン未設定時もモック
送信で起動し、その旨を明示ログに出します（投稿は行われません）。

## やらないこと

- 秘密情報を設定ファイル、git、チャット、ログへ書くこと
- 署名秘密鍵を顧客VMへ置くこと
- root常駐、権限を緩めたenvファイル
- 平文HTTPを外部へ出すこと（別ホスト間は証明書検証付きTLS必須）

## ライセンス

本配布物のライセンスは `deploy/LICENSE.txt` を参照してください。
実行時依存のライセンスは同ファイルに併記しています。
