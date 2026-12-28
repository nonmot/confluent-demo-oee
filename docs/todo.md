# 実装 TODO

[`design.md`](design.md) に沿った実装タスク。上から順に進める。各フェーズの最後に、完了条件を満たしているか確認する。
コードは作成者自身が書く。

---

## Phase 0: スパイク(前提の検証)

最初に半日程度で、設計の前提を検証する。ここで落ちると構成が変わるため、他のフェーズより先に行う。

- [x] 0-1. `docker`/Colima を 6 CPU / 12GB で起動する
  - https://docs.confluent.io/platform/current/get-started/platform-quickstart.html をやった
- [x] 0-2. `cp-kafka`(KRaft)、Schema Registry を Compose で起動し、トピックを作成して疎通を確認する
- [x] 0-3. `cp-flink:2.3.0-cp1` を arm64 で JobManager/TaskManager として起動する(Flink UI を確認)
  - https://docs.confluent.io/control-center/current/cmf.html をやる
- [x] 0-4. SQL Client で Kafka コネクタと `avro-confluent` が使えるか確認する
  - 不足があれば、`FROM cp-flink` の薄いイメージで JAR を追加する
  - それでも駄目なら、Apache Flink 公式イメージにフォールバックする
- [x] 0-5. Grafana に `hamedkarbasi93-kafka-datasource` を入れ、手で作った JSON メッセージのストリーム表示を確認する
  - 未署名の場合は `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS` を設定する
- [x] 0-6. プラグインで次のパネルが描画できるか確認する
  - 時系列
  - パレート(スナップショット行の棒グラフ)
  - state timeline
- [x] 0-7. スパイク結果を `design.md` 第11章に反映する(フォールバックの採否、PostgreSQL 追加の要否)

**完了条件**: Flink が Kafka を読み書きでき、Grafana に Kafka のトピックが流れて表示される。

---

## Phase 1: 基盤(Docker Compose)

- [x] 1-1. `compose.yaml` を作成する(Kafka、Schema Registry、Flink、Grafana)
  - ポートは `127.0.0.1` のみにバインドする
  - イメージのバージョンを固定する(`latest` は使わない)
- [x] 1-2. Control Center を追加する。Compose のプロファイルで外せるようにする
- [x] 1-3. トピック作成スクリプトを用意する(9トピック、パーティション 3、レプリカ 1)
  - `oee.master.machine` は compacted にする
- [x] 1-4. Grafana のプロビジョニングを用意する(datasource、ダッシュボード、プラグイン)
- [x] 1-5. `.gitignore` を作成する(`.env` などを除外)
- [x] 1-6. `docker compose up` で全体が起動することを確認する

**完了条件**: `docker compose up` 一発で全コンポーネントが healthy になる。

---

## Phase 2: シミュレータ(Python)

- [ ] 2-1. シミュレータ用の Dockerfile を作る(`registry.redhat.io` の UBI minimal ベース、非 root)
- [ ] 2-2. Avro スキーマを定義し、Schema Registry に登録する(`heartbeat`、`state`、`production`)
- [ ] 2-3. 設備 M1〜M3 の状態機械を実装する(RUN / STOP / SETUP / STARVED / BLOCKED)
- [ ] 2-4. 直列ラインの依存を実装する(上流停止で STARVED、下流停止で BLOCKED)
- [ ] 2-5. 1秒ハートビートを `oee.machine.heartbeat` に出力する
- [ ] 2-6. 状態遷移イベントを `oee.machine.state` に出力する
- [ ] 2-7. 1個1イベントの生産実績を `oee.production` に出力する(実サイクル、良否、不良理由コード)
- [ ] 2-8. 確率パラメータを調整する(故障率、不良率、復旧時間)
  - 通常運転で OEE が 80〜85% 程度になるようにする
- [ ] 2-9. `oee.control` を購読し、障害注入を実装する
  - `INJECT_STOP`
  - `INJECT_SLOWDOWN`
  - `INJECT_DEFECTS`
  - `CLEAR`
- [ ] 2-10. 手元で消費して確認する(`kafka-avro-console-consumer` や Control Center)

**完了条件**: 通常運転のデータが流れ、`oee.control` のコマンドで状態と速度と不良率が変わる。

---

## Phase 3: Flink SQL(OEE 計算)

- [ ] 3-1. 入力テーブルを定義する(Avro、イベント時間、ウォーターマーク −2秒)
- [ ] 3-2. 設備別 OEE(ストリーミング版)を実装する
  - `HOP(1分, 5秒)`
  - 稼働時間はハートビート数、設備マスタ値は SQL 内の定数
  - 出力: `oee.out.machine.stream`(JSON)
- [ ] 3-3. 設備別 OEE(バッチ相当版)を実装する
  - `TUMBLE(5分)`
  - 出力: `oee.out.machine.coarse`(JSON)
- [ ] 3-4. ロス分解を実装する(停止、速度、不良、他設備起因)
  - 出力: `oee.out.loss`(窓、設備、ロス区分、理由コード、失われた秒数)
  - 停止理由と不良理由は、理由コード別の行として出す
- [ ] 3-5. ライン OEE を実装する
  - 出力: `oee.out.line.stream`
  - 先に「理論出来高」の具体式を確定する(設計書の第11章)
- [ ] 3-6. 窓ごとの合計が `T` に一致することを確認する(ロス + 正味の価値創造時間)
- [ ] 3-7. SQL を `.sql` ファイルにまとめ、再実行できるようにする

**完了条件**: 出力4トピックに JSON が流れ、障害注入で A/P/Q の該当要素が下がる。

---

## Phase 4: Grafana ダッシュボード

- [ ] 4-1. 第1段: ライン OEE と A/P/Q の stat/ゲージ
- [ ] 4-2. 第2段: 設備別 OEE の時系列(ストリーミング版とバッチ相当版を重ねる)
- [ ] 4-3. 第3段: ロスの積み上げ棒
- [ ] 4-4. 第4段: 停止理由と不良理由のパレート
- [ ] 4-5. 第5段: 設備状態の state timeline
- [ ] 4-6. 右上: 「異常注入から検知までの秒数」の stat
- [ ] 4-7. ダッシュボード JSON をプロビジョニングに組み込む

**完了条件**: 起動後、追加操作なしでダッシュボードが表示される。

---

## Phase 5: デモシナリオ

- [ ] 5-1. 台本を書く(各シナリオで「どの A/P/Q が下がり、どのパネルで原因が分かるか」を1行で記載する)
- [ ] 5-2. シナリオ1: 通常運転で OEE が 80% 台で安定することを確認する
- [ ] 5-3. シナリオ2: M2 を停止させ、Availability の低下と M1 BLOCKED / M3 STARVED を確認する
- [ ] 5-4. シナリオ3: M1 を速度低下させ、Performance のみが下がることを確認する
- [ ] 5-5. シナリオ4: M3 の不良を急増させ、Quality の低下とパレートでの原因特定を確認する
- [ ] 5-6. 異常注入から、ストリーミング版が反応するまでの時間を計測する(10秒以内)
- [ ] 5-7. バッチ相当版との反応の差を確認する
- [ ] 5-8. (任意)台本どおりに自動で注入するスクリプトを作る
- [ ] 5-9. リハーサルを実施する(13〜15分)

**完了条件**: 台本どおりに通しで実行でき、完成条件の1〜3を満たす。

---

## Phase 6: ドキュメントと仕上げ

- [ ] 6-1. `README.md` を作成する
  - 起動手順(Colima の設定を含む)
  - 構成図
  - デモの手順
- [ ] 6-2. README に、イメージ調達の例外を明記する(Confluent、Grafana は Red Hat レジストリ外)
- [ ] 6-3. README に、非目標を明記する(認証・TLS は本番で必須、`127.0.0.1` 限定)
- [ ] 6-4. 依存関係の確認を行う(Python パッケージ、Grafana プラグインのバージョン固定)
- [ ] 6-5. 未クリーンな状態から `docker compose up` して、通しで確認する

---

## Phase 7: 任意の拡張(コアが完成してから判断)

- [ ] 7-1. 設備マスタを compacted トピック + 時間結合(`FOR SYSTEM_TIME AS OF`)に切り替える
  - マスタを書き換えると OEE の分母が変わる様子を見せられる
- [ ] 7-2. 遅延データのデモを追加する(ネットワーク断を再現し、遅れて届くイベントの処理を見せる)
- [ ] 7-3. Control Center をデモの流れに組み込む

---

## 依存関係

```mermaid
flowchart LR
    P0[Phase 0<br/>スパイク] --> P1[Phase 1<br/>基盤]
    P1 --> P2[Phase 2<br/>シミュレータ]
    P2 --> P3[Phase 3<br/>Flink SQL]
    P3 --> P4[Phase 4<br/>Grafana]
    P4 --> P5[Phase 5<br/>シナリオ]
    P5 --> P6[Phase 6<br/>ドキュメント]
    P6 --> P7[Phase 7<br/>任意の拡張]
```
