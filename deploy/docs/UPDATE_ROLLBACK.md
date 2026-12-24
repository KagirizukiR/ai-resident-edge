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

## 実効経路（手作業更新・手作業ロールバックは無い）

設置先は `/opt/ai-resident` への平置きであり、版ごとの
ディレクトリや `current` シンボリックリンクで切り替える方式
ではない。実効する更新・ロールバック経路は次の2つだけである。

1. **署名付き配布による更新**: 上の配布経路が、署名・期限・
   版・ハッシュ検証とカナリア判定を通った新版だけを設置先へ
   原子的に置換し、子プロセスを再起動してheartbeatでhealthを
   確認する。health確認待ちは既定120秒（unit雛形の
   `--health-timeout-seconds 120`、コード既定も120秒）。
   冷間起動実測はheartbeatまで24.6〜31.9秒であり、これより
   短くすると遅いVMで正常な新版がhealth失敗扱いになる。
2. **health失敗時の自動ロールバック**: 新版のhealthが通らな
   ければ、ファイルは旧版へ自動復旧され、旧版の子プロセスが
   再起動してheartbeatまで確認される。運用者がリンクを
   張り替えたり旧版ファイルを手で戻したりする手順は無い。
3. **更新途中死の起動時回復**: 適用開始前に旧ファイル一式の
   スナップショットと適用中ジャーナル（既定は設置先直下
   `.update-journal.json` / `.update-backup/`、
   `AI_RESIDENT_UPDATE_JOURNAL_FILE` /
   `AI_RESIDENT_UPDATE_BACKUP_DIR` で移設可）が永続化される。
   監督プロセスが適用・health確認の途中で死んだ場合、次回起動
   時にジャーナルと実ファイルhashで判定し、新版一式が揃って
   いればhealth実起動で新版へ確定（不成立なら旧版へ復旧）、
   旧版一式なら旧版へ確定、旧・新混在ならスナップショットから
   旧版へ復旧して確定する。どちらでもない状態（`VERSION` や
   ファイルhashが旧・新どちらとも一致しない、ジャーナルや
   スナップショットが壊れている）では設置ファイルへ触れず子も
   起動せず `manual_required` で終了するため、下の障害時手順で
   手動判断する。未確定ジャーナルが残る間は次の更新も拒否
   される（回復材料を上書きしない）。なお、この保護は
   ジャーナル対応版が適用を実行する更新から効く。対応前の版
   から対応版への最初の更新は、適用する側が旧コードのため
   ジャーナルは残らず、更新前バックアップ（下節）が復旧材料
   になる。

4. **lock変更版の判定とvenv再導入**: 更新パッケージの
   `requirements-lock.txt` が現行lockと実質的に変わる版は、
   子プロセス停止・ジャーナル開始の前に判定される。オフライン
   依存束（`AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR`、wheelhouseを
   含む展開先）と新lock全件（名前・版・sha256）が整合しない
   場合（束が無い・wheel欠落・hash不一致・lock解析不能・
   パッケージにlockが無い）は更新を拒否し、稼働中の旧版が
   そのまま継続する。整合した場合は、子停止後に
   `.venv.update-staging` へ新venvをオフライン束から構築
   （`pip install --no-index --require-hashes`、ネットワーク
   取得なし）し、旧venvを `.venv.update-prev` へ退避して
   swap してから設置ファイルを置換し、health確認を通れば
   新版で確定して旧venvを掃除する。構築失敗・health不成立
   では旧venv＋旧版へ戻して旧版子を再起動する。構築中も
   子は停止しているため、lock変更版の更新では依存導入の
   所要時間だけ停止時間が延びる（上限は
   `AI_RESIDENT_UPDATE_VENV_TIMEOUT_SECONDS`、既定1800秒）。
   構築・swap・置換・ロールバックの途中で監督が死んでも、
   ジャーナルのvenv状態記録と実markerから次回起動時に
   旧venv/新venvのどちらか一方へ確定する。lock同一の版は
   venvへ触れず通常更新できる。

次は成立しないため行わないこと:

- **旧版の再publishによる手動ダウングレード**: 版は単調増加
  だけを受け付け、現在版以下の版は拒否される。配布元に旧版を
  置き直しても適用されず、配布元に残る最新版が選択され続ける。
- **同じ版・同じ署名パッケージの再試行**: 一度試行した
  パッケージ（版＋署名）は `already_attempted` として再試行
  されない。health失敗でロールバックした版を、原因を直さず
  同じパッケージのまま再適用することはできない。
- **設置先ファイルの手作業置換**: 署名検証・原子置換・
  `VERSION` マーカー更新を通らないため、現在版の記録と
  実ファイルが食い違う。配布物にはテスト一式も含まれない
  ため、顧客VM上でテスト実行を更新条件にしない。

## 更新前（運用側）

1. 現在版（設置先 `VERSION` マーカー）と、配布する新版を
   記録する。新版は現在版より大きい版番号でなければならない。
2. Edge DBの暗号化世代バックアップを取得する（下の
   バックアップ節）。平文ファイルコピーで済ませない。
3. lock（`requirements-lock.txt`）が変わる版では、新lockと
   整合するオフライン依存束を `AI_RESIDENT_UPDATE_OFFLINE_DEPS_DIR`
   へ展開しておく。束が無い・整合しない版は適用されず旧版が
   継続する。整合した版は更新時にvenv再導入まで自動で進む
   （上記4）。設置先空き容量は新旧venv2つ分（約1GB）を確保する。

## 更新の確認

1. まずカナリア対象（1顧客または訓練VM）だけへ配布し、
   監督入口のログで `applied` と新版への移行を確認する。
2. health確認: heartbeatの `at` が更新され続けること、
   journalにエラー連発がないこと。起動直後はheartbeatまで
   最大で分単位（health確認待ち120秒）かかり得る。
3. 確認できたらカナリア範囲を広げて残りへ配布する。
   拒否（改ざん・署名不一致・非カナリア・期限切れ）では
   稼働中プロセスと設置ファイルに触れていないため、
   原因を直したパッケージを配布し直す。

## manual_required からの回復（明示選択）

どちらでもない状態では監督入口が設置ファイルへ触れず
`manual_required` で終了し続け、次の更新も拒否される。回復は
配布物同梱の回復運用入口 `tools.manual_recovery` で、診断→
明示選択→health確認の順に行う。選択・確認記録なしでは設置
ファイルは一切変更されない。

```bash
# 1. 診断（読み取り専用）: ファイルごとの旧/新/どちらでもない/
#    欠落、VERSION、ジャーナル、スナップショット検証、選択肢可否
python3 -m tools.manual_recovery diagnose --install-dir /opt/ai-resident

# 2a. スナップショットから旧版復旧（--confirm は --choice と
#     同じ文字列、実施者・理由必須。実行後は常駐入口を実起動
#     して heartbeat health まで確認する）
python3 -m tools.manual_recovery execute --install-dir /opt/ai-resident \
    --config /etc/ai-resident/edge-config.toml \
    --heartbeat-file /var/lib/ai-resident/edge-heartbeat.json \
    --choice restore_old --confirm restore_old \
    --actor <実施者> --reason <理由>

# 2b. 新版再適用（ジャーナルと版・署名が一致する同一パッケージ
#     のみ。health失敗時は旧版へ戻して旧版healthまで確認する）
python3 -m tools.manual_recovery execute --install-dir /opt/ai-resident \
    --config /etc/ai-resident/edge-config.toml \
    --heartbeat-file /var/lib/ai-resident/edge-heartbeat.json \
    --choice reapply_new --confirm reapply_new \
    --actor <実施者> --reason <理由> \
    --package-dir <パッケージdir> \
    --verify-public-key-env AI_RESIDENT_UPDATE_VERIFY_PUBLIC_KEY

# 2c. 手動判断継続（設置ファイル無変更、記録だけ残る）
python3 -m tools.manual_recovery execute --install-dir /opt/ai-resident \
    --choice continue_manual --confirm continue_manual \
    --actor <実施者> --reason <理由>
```

意図（選択・実施者・理由・診断digest）と結果（health・確定
phase）は設置先直下 `.update-recovery-log.jsonl` へ記録される。
記録を書けない場合は実行前に拒否される。health不成立では
確定せず `manual_required` のまま残るため、原因を直してから
再診断する。回復成立後は通常どおり
`sudo systemctl start ai-resident-edge` で再開する。設置先
ファイルの手作業置換で manual_required を解消しないこと
（ジャーナル・VERSION・実ファイルの食い違いが増える）。

## manual_required の通知接続

発生・回復完了・保持整理は、最小payload（状態区分・版・時刻・
診断参照hashだけ。本文・秘密値・実施者・理由は含めない）で
設置先直下 `.update-notification-pending.jsonl` へ保留記録
される。webhook宛先・署名秘密は顧客VMへ置かず、常駐子の
次回起動・稼働時に既存のEdge事象報告経由でCoreの通知経路
（webhook配送・第二連絡先routing）へ渡る。

- 発生は重大通知として追跡され、未確認のまま段階が上がると
  第一連絡先から第二連絡先へescalationする。回復完了で
  追跡は止まり、完了の注意通知が出る。保持整理は注意通知
  （集約digest）になる。
- 同一状態の再記録は再通知間隔（既定3600秒、
  `AI_RESIDENT_MANUAL_NOTIFY_INTERVAL_SECONDS` で変更可）の
  間は抑制される。監督の再起動ループで通知は連打しない。
- 保留件数は診断出力の `notification.held` と常駐状態表示の
  `manual_notification.held` で確認できる。Core側で宛先が
  未設定の間は配送されず held として保留・可視化される。
- 継続中の即時検知はCore側heartbeat途絶通知が担い、本通知は
  原因区分と回復・整理の帰属を運ぶ（子が起動できない間は
  保留がEdge内に留まる）。

## スナップショット保持管理

保持期間の既定は **30日**（`AI_RESIDENT_SNAPSHOT_RETENTION_DAYS`
で変更可）。次回更新で置き換えられる確定済み世代は
`.update-backup.archive/` へ退避され、保持期間を過ぎた旧世代
だけが整理対象になる。現行回復に必要なスナップショット
（未確定ジャーナルが指す現行材料）と確定済み最新世代は、期間
を過ぎても削除が拒否される。

```bash
# 一覧（読み取り専用。削除可否と拒否理由つき）
python3 -m tools.manual_recovery snapshots --install-dir /opt/ai-resident
# 整理（明示確認＋実施者・理由必須、削除前後を回復ログへ記録）
python3 -m tools.manual_recovery cleanup --install-dir /opt/ai-resident \
    --confirm cleanup_expired --actor <実施者> --reason <理由>
```

## 障害時（ロールバック相当）

次のいずれかでは、まず配送を止めることが先である。

- unitが起動しない、heartbeatが止まる、エラーが連続する。
- 投稿・応答の異常（暴走、二重投稿、同意違反の疑い）。

```bash
# 暴走疑いでは更新作業より先に止める
sudo systemctl stop ai-resident-edge
```

そのうえで、復旧は次の順序で行う。

1. health失敗による自動ロールバックが済んでいれば旧版で
   再起動済みである。`VERSION` マーカーとheartbeatで
   旧版稼働を確認し、原因を記録する。同じ版を原因不明の
   まま再適用しない（同じ署名パッケージは再試行もされない）。
2. 適用済みの新版に問題がある場合は、**修正版を現在版より
   大きい新しい版としてpublishし直す**。これが唯一の
   ダウングレード相当経路であり、旧版の再publishでは戻らない。
3. DBスキーマが進んでいてデータ復元が必要な場合は、
   サービス停止状態で暗号化世代バックアップから復元する
   （下のバックアップ節）。検証を通った世代だけが既存DBを
   置換し、破損・鍵不一致の世代では既存DBは上書きされない。
4. 復旧後にheartbeat更新とjournalを確認してから
   `sudo systemctl start ai-resident-edge` で再開する。

アンインストール（契約終了・VM返却）は
`deploy/docs/INSTALL.md` のアンインストール節に従う。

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
- 作成／復元は256KiBチャンク単位のストリーミング処理で、
  メモリピークはDBサイズに比例しない。141.0MiBの合成DB実測
  （512MiB／1コア制限下）では作成ピーク12.5MiB・復元ピーク
  11.4MiBだった。旧版の「ピーク約4.1倍・DB約125MiB超で
  512MB超過」の制約は解消した。所要は暗号化高速化により
  141MiB換算でCPU約20〜21秒級（1コア換算の推定値。実機・
  負荷で変動するため数十秒級と見る）。メモリ面では常駐との
  同時実行でも余裕があり、閑散時刻・常駐停止を必須とする
  推奨は緩和できる。ただしCPUを数十秒級占有するため、
  生成が集中する時刻を避ける配慮は引き続き推奨する
  （必須ではない）。保管形式は従来どおりで、旧版で取得した
  世代も本版で復元でき、本版の世代も旧版で復元できる。
- **設定ファイルはバックアップ対象外である。**
  `edge-config.toml` 等の設定と env ファイル
  （`/etc/ai-resident/edge.env`）は世代に含まれないため、
  state dir全体を失うと設定は戻らない。設定・envはDBとは
  別に、秘密値の保管規則に従って別途保管すること。
  同意記録はDB内にあるため世代復元で戻る。

## 記録

更新・ロールバックのたびに、版、時刻、対象顧客、health結果、
バックアップ場所を運用記録へ残す。秘密情報は記録しない。
