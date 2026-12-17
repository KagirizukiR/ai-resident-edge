# 顧客VM導入手順（Edge側・雛形）

対象は Customer Edge（顧客VM）。配布物（tar.gz）の展開から
常駐起動・heartbeat確認までを扱う。全体像と同梱物は
`deploy/CUSTOMER_README.md`、ライセンスは `deploy/LICENSE.txt`
を参照。

## 前提

- Linux + systemd、Python 3.11〜3.14（`tomllib` 使用のため3.11以上が必須。
  3.10以下では起動せず、3.15以上は未実測）。arm64はqemu隔離実測のみで
  実機未実証。実行時依存は導入時にインストール
  する。標準経路は別束のオフライン依存束（wheelhouse、約362MB）
  ＋配布物同梱 `requirements-lock.txt`（全38件・版固定・
  sha256付き）で、顧客VM側のネットワークは不要。対象は
  Linux x86_64 / glibc 2.28以上 / CPython 3.11・3.12・3.13・3.14
  （arm64はarm64別束＋`requirements-lock-arm64.txt` を使う。arm64実機は未実証）。
  対象外（glibc 2.28未満、Python 3.15以上等）では
  オフライン束を使わず、ネットワーク経路で
  `requirements.txt`（版範囲固定）を入れる。
- VM最小要件（実測値。詳細は `deploy/CUSTOMER_README.md`）:
  textのみはRAM最低512MB／推奨1GB、CPU 1コア、
  ディスク空き最低1.5GB／推奨2GB。
  VC文字起こし併用はRAM最低2GB／推奨4GB（他サービス同居時）、
  CPU最低1専有コア／推奨2コア、ディスク空き最低2GB／推奨2.5GB
  （VM全体10GB級）。
  文字起こし実行中のプロセス合計は約722MiB、仮想メモリ
  ピーク約1.26GiBのため、RAM 1GBへ文字起こし込みで
  導入しない。ディスクは導入中約1,190MB（依存束tar＋展開先＋
  設置先。導入後は依存束tarと展開先を削除可）、12か月運用
  （DB約104.5MB＋暗号化世代7件）定常約1,303MB・バックアップ
  一時ファイル込み約1,512MBが根拠。DB成長は約8.7MB／月
  （月3,000生成前提）、世代1件≒DB同サイズのため世代数に
  比例する（3世代なら12か月定常約885MB）。大規模DBの
  バックアップ作成／復元はメモリピークがDBの約4.1倍
  （12か月相当で約405〜414MiB）になるため、常駐停止中か
  閑散時刻に実行する。
- 専用ユーザー `ai-resident` を作る。rootで常駐させない。
- 配置先は `/opt/ai-resident`、設定は `/etc/ai-resident`、
  データは `/var/lib/ai-resident`、ログは journald を使う。
- 秘密情報は設定ファイルへ直書きしない。設定には
  `env:変数名` の参照だけを書き、実値は環境変数ファイル
  （権限600）へ置く。
- 署名秘密鍵は顧客VMへ置かない。Edge側envへ入れるのは
  検証用公開鍵（`AI_RESIDENT_VERIFY_PUBLIC_KEY`）だけである。

## 手順

1. 配置する。配布物tar.gzにはEdge一式とshared必要分が統合
   済みであり、展開するだけでよい。

   ```bash
   sudo useradd --system --home /var/lib/ai-resident ai-resident
   # ディレクトリ権限はumask任せにしない（umask 077環境では
   # WorkingDirectoryへ入れず200/CHDIRで再起動ループになる）。
   sudo install -d -m 755 /opt/ai-resident /etc/ai-resident
   sudo install -d -m 700 -o ai-resident -g ai-resident \
     /var/lib/ai-resident
   sudo tar -xzf ai-resident-edge-<版>.tar.gz -C /opt/ai-resident
   cd /opt/ai-resident
   # 依存は設置先venvへ入れる。OS標準pythonへのpip installは
   # externally-managed環境（Ubuntu/Debian系）で拒否される。
   # venv作成に失敗する場合は python3-venv を先に入れる。
   sudo python3 -m venv .venv
   # 標準: オフライン依存束（別束）を展開し、ネットワークなしで
   # 版固定・hash照合付き導入する。--no-index のため外部取得は
   # 起きない。hash不一致・wheel欠落は失敗として可視化される。
   sudo install -d -m 755 /opt/ai-resident-deps
   sudo tar -xzf ai-resident-edge-offline-deps-<版>.tar.gz \
     -C /opt/ai-resident-deps
   sudo .venv/bin/pip install --no-index \
     --find-links /opt/ai-resident-deps/wheelhouse \
     --require-hashes -r requirements-lock.txt
   # 対象外環境のみ（ネットワーク必須）:
   # sudo .venv/bin/pip install -r requirements.txt
   # 署名付き更新は設置先ファイルを原子置換するため、/opt側も
   # 専用ユーザー所有にする（root所有だと更新適用が書込不可で
   # 失敗する）。ログはjournaldのみで/var/logは使わない。
   sudo chown -R ai-resident:ai-resident \
     /opt/ai-resident /var/lib/ai-resident
   # 導入完了後、依存束tarと展開先は削除してよい（約722MB解放。
   # 再導入・依存更新時は依存束を再取得する）。導入中は
   # tar＋展開先＋設置先で約1,190MBを使うため、空き1.5GB未満の
   # VMへは導入しない。
   sudo rm -rf /opt/ai-resident-deps \
     ai-resident-edge-offline-deps-<版>.tar.gz
   ```

2. 設定ファイルを作る。`examples/edge-config.example.toml` を
   `/etc/ai-resident/edge-config.toml` へ写し、tenant_id、
   DBパス（`/var/lib/ai-resident/edge.db` 等）、同意ロールID、
   対象チャンネルを実値へ置き換える。秘密参照はそのまま残す。
   Core用設定は顧客VMへ置かない。

3. 環境変数ファイルを作る。

   ```bash
   sudo install -m 600 -o ai-resident -g ai-resident \
     deploy/env/edge.env.example /etc/ai-resident/edge.env
   # /etc/ai-resident/edge.env へ実値を記入する（雛形自体へは書かない）
   ```

   顧客トークンと検証用公開鍵は提供者から安全な経路で受け取る。
   公開鍵は指紋を帯域外で照合してから記入する。

4. 起動前チェックを通す。秘密の実値は表示されない。
   出力の `signing_public_key_fingerprints` が提供者側の指紋と
   一致することを確認する。

   ```bash
   # envファイルは入口の --env-file で読ませる（常駐時はunitの
   # EnvironmentFileが読む）。`env $(cat ... | xargs)` は雛形の
   # コメント行で壊れ、秘密値がプロセス引数（ps）にも露出する
   # ため使わない。
   cd /opt/ai-resident
   sudo -u ai-resident .venv/bin/python -m tools.run_service \
     --role edge --config /etc/ai-resident/edge-config.toml \
     --env-file /etc/ai-resident/edge.env --check
   ```

5. systemd unitを入れて起動する。

   ```bash
   sudo cp deploy/systemd/ai-resident-edge.service /etc/systemd/system/
   sudo systemctl daemon-reload
   sudo systemctl enable --now ai-resident-edge
   sudo systemctl status ai-resident-edge
   journalctl -u ai-resident-edge -n 50
   ```

6. heartbeatファイルが更新されることを確認する。

   ```bash
   cat /var/lib/ai-resident/edge-heartbeat.json
   ```

## Core接続のTLS設定

生成済み設定の `[edge.core_connection]` を使う。別ホスト間は
`use_tls = true` 必須で、平文はloopback限定（コードが拒否）。

- 公開CA方式: host/port/use_tlsのみ。追加ファイルなし。
- 自己署名＋指紋ピン留め方式: 提供者から受け取った証明書
  ファイルを `ca_file` の場所へ権限644で置き、
  `pinned_cert_sha256` が別経路で伝えられた指紋と一致する
  ことを確認する。TLS秘密鍵・署名秘密鍵は受け取らない。
- `--check` 出力の `core_use_tls` / `core_tls_ca_file_set` /
  `core_tls_pin_set` で読み取りを確認する。期限切れ・指紋
  不一致は可視失敗になり、平文へフォールバックしない。

## 導入完了の判定

- `--check` が `ok: true` を返し、公開鍵指紋が一致する。
- unitが active で、再起動しても自動復帰する。
- heartbeatの `at` が更新され続ける。

## やらないこと

- 秘密情報を設定ファイル、git、チャット、ログへ書くこと。
- 署名秘密鍵を顧客VMへ置くこと（Edgeは公開鍵で検証だけを行う）。
- root常駐、権限を緩めたenvファイル。
- 平文HTTPを外部へ出すこと。本番通信はTLS終端
  （証明書検証付きHTTPS／mTLS）を用意してから接続する。
