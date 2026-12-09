# 日次定時集計と手動補完

定時実行を基本とし、欠損した回だけ手動で補完する。同じ対象日の処理が完了していれば、遅れて来た定時実行では上書きしない。別の日の夜の定時実行は継続する。

## 対象日の固定

定時刻は毎日22:30 JST（cron `30 13 * * *`）。定時Snapshot Workflowの作成時刻から、直前の22:30が属する日を対象日として固定する。ランナーで実行を開始した時刻や、リトライした時刻には依存しない。

- 12月9日13:00 JSTに遅れて作成された定時実行 → 12月8日分。手動で完了済みならスキップ。
- 12月9日22:30 JST以降に作成された定時実行 → 12月9日分。12月8日分の手動補完を理由にスキップしない。
- 作成後にキューで日をまたいでも、固定済みの対象日は変わらない。

GitHubのscheduleイベントには本来の予定回の日時が含まれないため、イベント自体が丸1日以上遅れて作成された場合の元の予定日は復元できない。その場合も直前の22:30の回を扱い、それより古い欠損は対象日を指定して補完する。

Snapshotのplanジョブは、対象日・元のrun ID・明示的な再実行フラグだけを`ihc-daily-target-<run_id>` artifactとして保存する。失敗した書込ジョブだけを再実行した場合も同じartifactを利用でき、全ジョブ再実行時は同じ対象日のmanifestで置き換える。Ranking Workflowは対応するartifactを読み、Snapshotと同じ対象日だけを処理する。artifactが取得できなければ失敗として停止し、DBの最新日付で代用しない。導入前の旧Snapshot runの再実行にはこのartifactがないため、古いrunのRe-runではなく、対象日を指定した新規Workflow Dispatchを使用する。

## 完了判定と排他

SnapshotとRankingの書込ジョブは、共通の`ihc-daily-YYYY-MM-DD` concurrency groupを使う。実行中の処理を中断せず、複数の待機ジョブもキャンセルせずに並べる。手動実行が処理中なら定時実行は待機し、ロック取得後に保存状態を確認する。

- 元データ：対象グループのスナップショットがすべて保存済みなら再取得しない。
- ランキング：元データと日次・累積ランキングのgroup_idが一致し、日次統計1行とTop20（対象が20未満なら全件）が保存済みなら再計算しない。
- 元データは対象日の22:30以降の保存であること、派生データは最新の元データ保存以降に保存されたことも確認する。旧処理が朝のデータを当日分として作っていても、当日夜の正常取得を妨げない。
- 再取得・再計算時は各行の`created_at`を今回の保存時刻に更新し、派生テーブルが新しい元データに追いついたか判定する。この日次処理では`created_at`を「現在の行内容を保存した時刻」として扱う。
- 元データだけ完了してランキングが失敗した場合は、元データを維持してランキングから再開する。部分保存を完了済みとしてスキップしない。

GitHub Actions以外でPythonスクリプトを直接実行すると、Workflowのconcurrency制御は適用されない。通常の運用では以下のWorkflow Dispatchを使用する。

## 手動補完

Actionsの**IHC Daily Integrity Check**で`target_date=YYYY-MM-DD`、`dry_run=false`を指定する。5テーブルの保存状態を確認し、不足するSnapshotまたはRankingを起動する。`dry_run=true`は読取確認のみ。対象日の22:30より前の先行取得は実行しない。

SnapshotまたはRankingを個別に起動する場合は、`snapshot_date`を明示する。通常は`force_rerun=false`のまま使用する。既存結果を意図的に再取得・再計算する場合だけ`force_rerun=true`を指定する。Snapshot側の強制再取得は、後続の自動Rankingにも強制再計算フラグを引き継ぐ。

日次の完了・スキップと対象日はActionsログとStep Summaryに記録する。SnapshotがGITHUB_TOKENによる補完起動で後続イベントを発生させない場合も、Integrity Checkが対象日を明示してRankingを起動する。

## 検証

`python -m unittest discover -s tests -p 'test_ihc_daily_guard.py' -v`

昨日の手動完了後の遅延スキップ、当日22:30の通常取得、朝の旧データが存在する場合、日付引継ぎ、部分保存・失敗後の再開、1000件超のページ取得を回帰テストで確認する。

参考：GitHubの[scheduleイベント](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#schedule)、[Workflow Run API](https://docs.github.com/en/rest/actions/workflow-runs#get-a-workflow-run)、[concurrencyの待機設定](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)。
