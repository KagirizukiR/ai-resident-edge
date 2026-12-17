# 更新とロールバック手順（Edge側・雛形）

更新は署名付きmanifestの検証を通った版だけを適用する。
検証ロジックは `edge.update.UpdateManager`（署名・期限・版・
ファイルハッシュ、health判定によるロールバック判定）にある。
実ファイル置き換えは `edge.update_apply.apply_package()`
（署名関数を持つ生成側モジュールは顧客配布物に含めない）、
再起動は監督入口 `tools.update_restart`（常駐入口を子プロセス
所有）、配布経路は `tools/update_distribution.py` が行う。

## 配布経路（実配線）

systemd unit は監督入口経由で起動する。EnvironmentFile
（`deploy/env/edge.env.example` 参照）で切り替える:

- `AI_RESIDENT_UPDATE_SOURCE_DIR` が空: 配布経路無効。監督入口は
  常駐入口の起動・シグナル転送だけを行い、従来の直接起動と等価。
- 設定あり: 起動時と `AI_RESIDENT_UPDATE_POLL_SECONDS` 周期で
  配布元ディレクトリを確認する。配布元は「1パッケージ
  （manifest.json + files/）」か「版ごとのパッケージディレクトリ
  の並び」で、最新版を1つだけ選ぶ。取得物は
  `AI_RESIDENT_UPDATE_STAGING_DIR` へ原子的に写してから、
  署名・期限・版・ハッシュ検証とカナリア判定
  （`AI_RESIDENT_TENANT_ID` が
  `AI_RESIDENT_UPDATE_CANARY_TENANTS` に含まれる場合だけ適用）を
  通ったものだけを適用し、子プロセスを再起動して heartbeat で
  health を確認する。health 失敗時はファイル復旧後に旧版で
  再起動する。改ざん・署名不一致・非カナリア・期限切れは
  稼働中プロセスと設置ファイルに触れずに拒否し、同じ
  パッケージは再試行しない。
- Edge 自身はネットワーク取得を行わない。配布元へパッケージを
  置く手段（手動配置・別経路の同期）は運用側の責務であり、
  取得元の差し替え点は `DistributionSource` プロトコルである。
- 現在版は設置先 `VERSION` マーカーから読む
  （`AI_RESIDENT_UPDATE_CURRENT_VERSION` は fallback）。
- 更新検証用公開鍵は Core指示の検証用公開鍵
  （`AI_RESIDENT_VERIFY_PUBLIC_KEY`）とは**別鍵ペア**を使うのが
  既定である。更新専用公開鍵を
  `AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY` へ置き、
  `AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY_ENV=AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY`
  と指定する（`deploy/env/edge.env.example` 参照）。指示署名鍵で
  更新パッケージを署名する運用にはしない。
- 配布側の配置入力は、配布物tar展開物から `VERSION` マーカー
  だけを除いたツリーである。`package-manifest.json` と
  `requirements-lock.txt` は含めたまま配置でき、更新後の設置先
  manifestも新版へ追随する。ただし lock が変わる版では、依存の
  再導入（オフライン束の差し替え）要否を更新前に別途判定する。

以下の手作業手順は、配布経路を使わない場合と障害時の
フォールバックとして残す。配置時は
ai-resident-edge一式とai-resident-shared一式を同じリリースへ
統合した版を使う。

## 更新前

1. 現在版と直前版を記録する。配置は版ごとに分け、
   `/opt/ai-resident/releases/<version>` と
   `/opt/ai-resident/current` シンボリックリンクで切り替える。
2. Edge DBのバックアップを取得する。ファイルコピーではなく
   `shared.storage.backup_db()` 経路を使う
   （WAL使用中でも一貫した複製になる）。
3. バックアップの整合性（`PRAGMA integrity_check`）を確認する。
   壊れたバックアップでは更新へ進まない。

## 更新

1. 新版を `releases/<new-version>` へ展開する。現行版は触らない。
2. manifestの署名・期限・ファイルハッシュを検証する。
   検証に落ちたら適用しない。
3. Edge側テストを通す。

   ```bash
   cd /opt/ai-resident/releases/<new-version>
   python3 -m unittest discover -s edge/tests
   python3 -m checks.run_all
   ```

4. カナリアとしてまず1顧客（または訓練VM）だけへ適用する。
   `current` リンクを切り替え、`systemctl restart ai-resident-edge` する。
5. health確認: `--check` が ok、heartbeat更新、journalに
   エラー連発がないこと。確認できたら確定し、残りへ広げる。

## ロールバック

次のいずれかで即ロールバックする。

- `--check` が失敗する、unitが起動しない。
- heartbeatが止まる、エラーが連続する。
- 投稿・応答の異常（暴走、二重投稿、同意違反の疑い）。

手順:

1. まず止める。暴走疑いでは更新作業より先に
   `systemctl stop ai-resident-edge` で配送を止める。
2. `current` リンクを直前版へ戻し、`systemctl restart ai-resident-edge` する。
3. DBスキーマが進んでいた場合は、更新前バックアップから
   `shared.storage.restore_db()` で復元する。復元は整合性検証を
   通ったバックアップだけが通り、既存DBは検証失敗時に
   上書きされない。
4. health確認を通し、原因を記録してから再更新を検討する。
   同じ版を原因不明のまま再適用しない。

## バックアップ（暗号化世代）

Edge DB（同意記録・記憶を含む）の公式バックアップ経路は、
配布物同梱の暗号化世代バックアップCLI
`tools/backup_generations.py` である。平文の
`shared.storage.backup_db()` / `restore_db()` は補助経路であり、
平文バックアップをそのまま保管しない。

- 暗号化は ChaCha20-Poly1305、世代ごとに
  `<保管先>/<label>/gen-<連番>-<UTC時刻>/` へ暗号文と
  manifest（鍵・本文を含まない）を置く。保管先は別媒体・
  別ホストへの同期を運用側で行う。
- 鍵は環境変数参照でのみ渡す（argv・ログ・manifestへ出さない）。
  32バイトを64桁hexまたはbase64で用意し、鍵自体はバックアップ
  保管先とは別の場所に保管する。鍵を失うと復元できない。

  ```bash
  export AI_RESIDENT_BACKUP_KEY=<32バイト鍵の64hex>
  python3 -m tools.backup_generations --root <保管先> \
      --key-env AI_RESIDENT_BACKUP_KEY --max-generations 7 \
      create --db <Edge DBパス> --label edge
  python3 -m tools.backup_generations --root <保管先> \
      --key-env AI_RESIDENT_BACKUP_KEY \
      list --label edge
  # 復元（サービス停止状態で。検証を通った世代だけ既存DBを置換）
  python3 -m tools.backup_generations --root <保管先> \
      --key-env AI_RESIDENT_BACKUP_KEY \
      restore --label edge --generation latest --db <Edge DBパス>
  ```

- 世代上限（既定7）を超えると最古世代が削除される。
  破損・改ざん・鍵不一致の世代は復元を拒否し、既存DBは
  上書きされない。
- ディスク使用量は世代数に比例する。暗号化世代は圧縮が無く
  1世代≒DBと同サイズで、DBは月3,000生成前提で約8.7MB／月
  成長する（12か月で約104.5MB）。12か月時点の定常使用量
  （設置先＋DB＋世代）は7世代で約1,303MB、3世代で約885MB。
  作成／復元時は一時ファイル分（DBと同サイズ×最大2）が
  上乗せされる（7世代で約1,512MB、3世代作成時約1,094MB）。
  空きが厳しい場合は `--max-generations` を下げるか保管先を
  別ボリューム／別媒体へ置く。VM空き要件は
  `deploy/CUSTOMER_README.md` の最小要件（textのみ最低
  1.5GB／推奨2GB）を参照。
- 作成／復元のメモリピークはDBサイズの約4.1倍になる
  （DB全量をメモリ保持するため）。12か月相当（36,000生成、
  DB約104.5MB）の実測では作成約404.7MiB・復元約414.4MiBで、
  RAM 512MBのVMでも完走するが常駐と同時実行すると余裕は
  約24MiBしかない。バックアップは常駐停止中か生成の少ない
  閑散時刻に実行すること。DBが約125MiBを超える規模では
  512MBを超える計算のためRAM増強を検討すること。
- **設定ファイルはバックアップ対象外である。**
  `edge-config.toml` 等の設定と env ファイル
  （`/etc/ai-resident/edge.env`）は世代に含まれないため、
  state dir全体を失うと設定は戻らない。設定・envはDBとは
  別に、秘密値の保管規則に従って別途保管すること。
  同意記録はDB内にあるため世代復元で戻る。

## 記録

更新・ロールバックのたびに、版、時刻、対象顧客、health結果、
バックアップ場所を運用記録へ残す。秘密情報は記録しない。
