# 障害時の一次対応手順（Edge側・雛形）

原則: まず止める、次に見る、最後に直す。暴走・同意違反・
二重投稿の疑いでは、原因調査より先に配送を止める。

## まず止める

```bash
sudo systemctl stop ai-resident-edge   # 顧客VM側の配送停止
```

Edge側guardのkill switchは投稿頻度・同一内容反復・同意違反疑いで
自動ラッチし、人間確認なしに解除できない。生成側の停止
（緊急停止・顧客トークン失効）は提供者側で行う。

## 見る

```bash
systemctl status ai-resident-edge
journalctl -u ai-resident-edge -n 100
cat /var/lib/ai-resident/edge-heartbeat.json
python3 -m tools.run_service --role edge \
  --config /etc/ai-resident/edge-config.toml --check
```

確認するもの: heartbeatの鮮度、DB整合性、env変数の有無
（実値は見ない・出さない）、ディスク容量、直近の更新有無。

## 症状別

| 症状 | 一次対応 |
|---|---|
| unitが起動しない | `--check` の結果を見る。DB不在・整合性異常・env未設定を切り分ける。直前版へロールバック |
| heartbeatが止まる | プロセス生死とjournalを確認。再起動で復帰するか、更新直後ならロールバック |
| 投稿が止まる | ゲートウェイ到達性、上限到達、kill switch、同意状態を確認。pending/dead letterの滞留を見る |
| 投稿が暴走する | 即停止。kill switchを確認し、原因が分かるまで再開しない |
| 同意違反の疑い | 即停止。該当記録を隔離し、削除手順へ進む。再開は人間確認後 |
| DB破損の疑い | 書き込みを止め、整合性検証を通る直近バックアップから復元。壊れたバックアップでは上書きされない |
| 秘密漏洩の疑い | 提供者へ連絡し、顧客トークン失効と公開鍵差し替えを受ける |

## dead letter滞留の整理

配送・ack返却・候補pendingの失敗滞留（dead letter）は自動では
消えない。まず一覧で種別・件数・最古時刻・理由コードを見る
（本文は表示されない）。

```bash
python3 -m tools.dead_letter_ops \
  --config /etc/ai-resident/edge-config.toml list
```

原因（Core停止・ゲートウェイ切断等）が解消したら再送へ回す。
再送は滞留をpendingへ戻すだけで、実送信は常駐Edgeが行う。
冪等キーは維持されるため二重投稿はしない。再送には回数上限と
最小間隔がある。期限切れの配送指示は再送できず、破棄で整理
する。候補pendingの滞留は再送できず破棄のみ可能である。

```bash
python3 -m tools.dead_letter_ops \
  --config /etc/ai-resident/edge-config.toml \
  resend --kind ack --all --operator <運用者名> \
  --reason core_recovered
python3 -m tools.dead_letter_ops \
  --config /etc/ai-resident/edge-config.toml \
  discard --kind egress --key <冪等キー> \
  --operator <運用者名> --reason stale_expired
python3 -m tools.dead_letter_ops \
  --config /etc/ai-resident/edge-config.toml audit
```

再送・破棄には運用者名と理由コード（列挙）が必須で、全操作が
監査記録へ残る。滞留が0になれば滞留escalationは自動で解消
報告される。整理後に `list` で件数0を確認すること。

監査記録はhash連鎖化されており、改竄・欠落・順序入替は
`verify` で検知できる（検知時はexit 1）。整理操作・verifyの
たびに監査要約（件数・直近hash・verify結果のみ）がCore台帳へ
報告されるため、監査末尾の切り捨てもCore側で後退として
検知される。verifyで改竄を検知したら整理操作を止め、DBを
保全した上で運用記録へ残し、バックアップ世代とCore台帳の
直近hashを照合すること（監査行を手で直して連鎖を合わせない）。

```bash
python3 -m tools.dead_letter_ops \
  --config /etc/ai-resident/edge-config.toml verify
```

## 復旧と再開

1. 原因を特定し、修正またはロールバックを行う。
2. Edge側テスト（`python3 -m checks.run_all`）を通す。
3. `--check` とheartbeatを確認してから再開する。
4. 再開後しばらく投稿・応答・上限・同意を観測する。

## 記録

発生時刻、検知経路、停止時刻、影響範囲、原因、復旧時刻、
再発防止を運用記録へ残す。会話本文と秘密情報は記録しない。
