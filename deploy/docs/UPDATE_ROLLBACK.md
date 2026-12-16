# 更新とロールバック手順（Edge側・雛形）

更新は署名付きmanifestの検証を通った版だけを適用する。
検証ロジックは `edge.update.UpdateManager`（署名・期限・版・
ファイルハッシュ、health判定によるロールバック判定）にある。
実ファイル置き換えと再起動はこの手順が行う。配置時は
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

## 記録

更新・ロールバックのたびに、版、時刻、対象顧客、health結果、
バックアップ場所を運用記録へ残す。秘密情報は記録しない。
