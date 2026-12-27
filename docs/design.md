# OEE リアルタイム可視化デモ 設計書

Confluent 研究会(エンジニア向け)で、Kafka + Flink による製造ラインの OEE リアルタイム可視化と、OEE 低下の原因分解を見せるデモの設計書。
本書は設計の合意事項をまとめたもので、コードは含まない。実装は作成者自身が行う。

- 状態: 設計合意済み(スパイク完了。結果は第9章と第11章に記載)
- 確定事項は第1〜10章、未検証事項と実装時に確定する事項は第11章に分けて記載する

---

## 1. 目的とスコープ

### 目的
- 1ライン・3設備の OEE を、Kafka + Flink でリアルタイムに算出し、Grafana で可視化する。
- OEE 低下の原因を、A/P/Q の3要素と「失われた時間」に分解して見せる。
- ストリーミングがバッチに対して持つ利点(反応の速さ、原因の即時特定)を、同一ダッシュボード上で比較して示す。

### 非目標
- 本番相当の高可用性(複数ブローカー、レプリカ)
- 認証・TLS の本格設定(ローカルの `127.0.0.1` 限定。本番では必須であることを README に明記する)
- Kubernetes、Confluent Manager for Apache Flink (CMF)
- 実機との接続
- 根本原因の自動特定(他設備起因の損失を別枠で表示するまで)

### 完成条件
1. Colima 上で `docker compose up` するだけで全構成が起動する。
2. シナリオ2〜4で、想定した A/P/Q が下がり、原因がダッシュボードから読み取れる。
3. 異常注入から、ストリーミング版 OEE が反応するまで 10 秒以内。

---

## 2. 全体アーキテクチャ

```mermaid
flowchart LR
    SIM[Simulator<br/>Python] -->|Avro| T1[oee.machine.state]
    SIM -->|Avro| T2[oee.machine.heartbeat]
    SIM -->|Avro| T3[oee.production]
    CTL[CLI / kafka-console-producer] -->|JSON| T4[oee.control]
    T4 --> SIM
    T5[oee.master.machine<br/>compacted] -.->|後半で使用| FLINK

    T1 --> FLINK[Flink SQL<br/>cp-flink Session]
    T2 --> FLINK
    T3 --> FLINK

    FLINK --> O1[oee.out.machine.stream]
    FLINK --> O2[oee.out.machine.coarse]
    FLINK --> O3[oee.out.line.stream]
    FLINK --> O4[oee.out.loss]

    O1 --> GF[Grafana<br/>Kafka datasource plugin]
    O2 --> GF
    O3 --> GF
    O4 --> GF

    SR[Schema Registry] --- T1
    SR --- T2
    SR --- T3
    C3[Control Center] -.監視.- T1
```

### コンポーネント
| コンポーネント | イメージ / 実装 | 備考 |
|---|---|---|
| Kafka | `confluentinc/cp-kafka`(KRaft、単一ブローカー) | レプリカ 1 |
| Schema Registry | `confluentinc/cp-schema-registry` | 入力トピックの Avro 用 |
| Control Center | `confluentinc/cp-enterprise-control-center` 系 | メモリ逼迫時はプロファイルで外せるようにする |
| Flink | `confluentinc/cp-flink`(`2.3.0-cp1` 以降を想定) | Session クラスタ(JobManager 1、TaskManager 1〜2) |
| Grafana | 公式イメージ + `hamedkarbasi93-kafka-datasource` プラグイン | プロビジョニングで datasource とダッシュボードを配備 |
| シミュレータ | Python(`confluent-kafka`) | `registry.redhat.io` の UBI minimal ベース、非 root で実行 |

### 実行環境
- Colima(6 CPU / 12GB メモリ、arm64)
- すべてのポートは `127.0.0.1` にのみバインドする。
- イメージのバージョンは固定する(`latest` は使わない)。

### イメージ調達のポリシーと例外
プロジェクトのセキュリティ方針では、公開イメージは `registry.redhat.io` の最小イメージを使う。ただし Confluent Platform (`confluentinc/cp-*`) と Grafana のイメージは Red Hat のレジストリで配布されていない。そのため次の扱いとし、例外として README に明記する。

- Confluent、Grafana のイメージは、ベンダー公式のものをバージョン固定で使う。
- 自作コンテナ(シミュレータ)は、Red Hat の UBI minimal 系イメージをベースにし、非 root ユーザーで動かす。
- ポートは `127.0.0.1` のみに公開する。

---

## 3. 設備モデル

1ライン・3設備の直列構成。設備間にバッファはない。

```mermaid
flowchart LR
    M1[M1 加工<br/>5秒] --> M2[M2 組立<br/>6秒<br/>ボトルネック] --> M3[M3 検査・包装<br/>5秒]
```

| 設備 | 役割 | 理論サイクル | 停止理由の例 | 不良理由の例 |
|---|---|---|---|---|
| M1 | 加工 | 5秒 | 工具摩耗、材料切れ | 寸法不良 |
| M2 | 組立(ボトルネック) | 6秒 | センサ異常、部品詰まり | 組付け不良 |
| M3 | 検査・包装 | 5秒 | カメラ異常、梱包資材切れ | 外観不良 |

- ライン全体の理論出来高は、ボトルネックの M2 が決める。
- 通常運転時の OEE は 80〜85% 程度になるよう、シミュレータを調整する。
- 理論サイクルの数値は、実装時に調整してよい。

### 設備状態
| 状態 | 意味 | OEE 上の扱い |
|---|---|---|
| RUN | 稼働中 | 稼働時間 |
| STOP | 停止(理由コード付き) | 停止ロス |
| SETUP | 段取り | 停止ロス |
| STARVED | 上流の停止による材料待ち | 他設備起因の損失 |
| BLOCKED | 下流の停止による詰まり | 他設備起因の損失 |

依存関係は次のとおり。
- M1 が停止すると、M2、M3 は STARVED になる。
- M2 が停止すると、M1 は BLOCKED、M3 は STARVED になる。
- M3 が停止すると、M2、M1 は BLOCKED になる。

---

## 4. Kafka トピック設計

パーティション数は 3、レプリカは 1。キーは設備単位のトピックでは `machine_id`、ライン集計のトピックでは `line_id`。

| 種別 | トピック | 形式 | 内容 |
|---|---|---|---|
| 入力 | `oee.machine.state` | Avro | 状態遷移イベント |
| 入力 | `oee.machine.heartbeat` | Avro | 1秒ごとの現在状態 |
| 入力 | `oee.production` | Avro | 1個1イベントの生産実績 |
| 入力 | `oee.control` | JSON | 障害注入コマンド |
| 入力 | `oee.master.machine` | Avro(compacted) | 設備マスタ(第5章の方針参照) |
| 出力 | `oee.out.machine.stream` | JSON | 設備別 OEE(ストリーミング版) |
| 出力 | `oee.out.machine.coarse` | JSON | 設備別 OEE(バッチ相当版) |
| 出力 | `oee.out.line.stream` | JSON | ライン OEE(ストリーミング版) |
| 出力 | `oee.out.loss` | JSON | ロス分解 |

形式の使い分けの方針は次のとおり。
- 入力は Avro + Schema Registry。エンジニア向けに Schema Registry を見せる。
- 出力は JSON。Grafana の Kafka プラグインが平坦化しやすく、トラブルが少ないため。
- `oee.control` だけは、手で打ちやすいように JSON にする。
- 出力を Avro にしたくなった場合は、スパイク後に再検討する。

---

## 5. イベントスキーマ(案)

フィールド名は実装時に調整してよい。意味と粒度は本書の定義に従う。

### `oee.machine.heartbeat`
| フィールド | 型 | 説明 |
|---|---|---|
| `line_id` | string | ライン ID |
| `machine_id` | string | 設備 ID(M1〜M3) |
| `event_time` | timestamp(ms) | シミュレータが付与するイベント時刻 |
| `state` | enum | RUN / STOP / SETUP / STARVED / BLOCKED |
| `reason_code` | string(nullable) | 停止理由コード。STOP のときのみ |

### `oee.machine.state`
`heartbeat` と同じ項目に、`prev_state` を加えた状態遷移イベント。実際の PLC/MES は変化時にしか送らない、という説明のために出す。OEE の計算には使わない。

### `oee.production`
| フィールド | 型 | 説明 |
|---|---|---|
| `line_id` | string | ライン ID |
| `machine_id` | string | 設備 ID |
| `event_time` | timestamp(ms) | 1個の処理完了時刻 |
| `cycle_time_sec` | double | 実サイクルタイム |
| `is_good` | boolean | 良否 |
| `defect_code` | string(nullable) | 不良理由コード。不良のときのみ |

累積カウンタ方式は、リセットや欠損の処理が面倒なので採用しない。

### `oee.control`(JSON)
| フィールド | 例 | 説明 |
|---|---|---|
| `command` | `INJECT_STOP` / `INJECT_SLOWDOWN` / `INJECT_DEFECTS` / `CLEAR` | 注入の種類 |
| `machine_id` | `M2` | 対象設備 |
| `reason_code` | `SENSOR_FAULT` | 停止理由(任意) |
| `factor` | `1.5` | 速度低下倍率や不良率(任意) |

### `oee.master.machine`(compacted)
設備ごとの理論サイクルタイムと計画稼働時間。

- 最初は SQL 内に定数として埋め込んで、OEE を完成させる。
- コアが動いてから、compacted トピックと Flink の時間結合(`FOR SYSTEM_TIME AS OF`)に切り替える。
- 切り替えると、「マスタを書き換えると OEE の分母が変わる」様子も見せられる。

---

## 6. 時刻とウィンドウ

### 時刻
- Flink のイベント時間を使う。ウォーターマークは「イベント時刻 − 2秒」。
- シミュレータは実時間(1倍速)で動かし、壁時計に同期したタイムスタンプを付ける。
- 遅延データ(ネットワーク断後の遅れた到着)のデモは任意とする。コア部分の完成後に判断する。

### ウィンドウ
| 系統 | ウィンドウ | 用途 |
|---|---|---|
| ストリーミング版 | `HOP(幅 1分, 更新 5秒)` | 反応の速い OEE |
| バッチ相当版 | `TUMBLE(5分)` | バッチ処理の粒度を模したもの |

- 10秒の `TUMBLE` は OEE がぶれすぎるため採用しない。
- 実運用の15分〜1時間バッチは、スライドで補足する。
- 狙いの絵は、故障注入から約5秒後にストリーミング版が反応し、バッチ相当版は最大5分後に反応する、という差。
- Flink SQL のウィンドウ TVF(`HOP`、`TUMBLE`)は append-only で出力されるため、Kafka の JSON シンクに素直に出せる。

---

## 7. OEE の計算定義

窓内で、設備ごとに次を集計する。

- `T`: 窓内のハートビート数(秒)。計画稼働時間の代わりに使う。
- `run_sec`: 状態が RUN のハートビート数
- `processed`: 窓内の処理数(`oee.production` の件数)
- `good`: 良品数
- `ideal`: 理論サイクルタイム(秒)

### 設備単位
| 指標 | 定義 |
|---|---|
| Availability (A) | `run_sec / T` |
| Performance (P) | `processed × ideal / run_sec` |
| Quality (Q) | `good / processed` |
| OEE | `A × P × Q = good × ideal / T` |

稼働時間を、1秒ごとのハートビートの個数で数えるので、ウィンドウ境界をまたぐ区間の按分は不要になる。

### ロスの「時間」への統一
すべてのロスを、失われた時間(秒)で表す。窓内の合計は `T` に一致する。

| 区分 | 定義 |
|---|---|
| 停止ロス | STOP / SETUP のハートビート数(理由コード別) |
| 他設備起因の損失 | STARVED / BLOCKED のハートビート数 |
| 速度ロス | `run_sec − processed × ideal` |
| 不良ロス | `(processed − good) × ideal`(不良理由コード別) |
| 正味の価値創造時間 | `good × ideal` |

- 積み上げ棒、ウォーターフォール、停止理由と不良理由のパレートは、すべてこの単位で出す。
- 速度ロスが負になる(サイクルが理論値より速い)ケースは、シミュレータ側で生じないようにする。

### ライン単位
設備間は直列で、バッファはない。ライン OEE は次のとおり。

| 指標 | 定義 |
|---|---|
| ライン稼働率 | 全設備が RUN の秒の割合 |
| ライン性能 | 最終設備(M3)の出来高 ÷ 理論出来高 |
| ライン品質 | 最終設備の良品数 ÷ 投入数 |

「理論出来高」の具体的な式は、第11章に記載した実装時の確定事項とする。

---

## 8. Flink SQL の方針

- Flink SQL を主軸にする。DataStream API(Java)は使わない。
- 稼働時間は、1秒ハートビートの `COUNT(*)` と `FILTER` で算出する。状態遷移の継続時間計算は、SQL に持ち込まない。
- 設備ごとの OEE を、同一ジョブ内で2系統出す。
  - `HOP(1分, 5秒)` → `oee.out.machine.stream`
  - `TUMBLE(5分)` → `oee.out.machine.coarse`
- ロス分解は、窓・設備・ロス区分・理由コード・失われた秒数の形で `oee.out.loss` に出す。
- Grafana のパレートやドリルダウンが成立するよう、窓ごとに「現在値のスナップショット行」を出力する。
- スキーマの扱い:
  - 入力: Avro + Schema Registry(`avro-confluent`)
  - 出力: JSON
- 実行は、cp-flink の Session クラスタ上で SQL Client から投入する。

---

## 9. Grafana ダッシュボード

Grafana の Kafka データソースプラグイン(`hamedkarbasi93-kafka-datasource`)で、Flink の出力トピックを直接読む。PostgreSQL、Kafka Connect、JDBC Sink は使わない。

### プラグインの特性と制約
- Grafana Live によるストリーミング表示。JSON、Avro、Protobuf に対応する。
- SQL のような過去の時間範囲クエリはできない。
- 過去分は、オフセットの `last N` や `earliest` で再生して補う。
- アラートは、直近メッセージ最大1000件のスナップショットで評価される。
- このため、スナップショット系のパネル(パレートなど)は、Flink 側で「現在値の行」を出力する前提とする。
- プラグインは、メッセージの JSON フィールドのほかに、Kafka の `partition` と `offset` を数値フィールドとして付ける。パネル側で、変換(Filter fields by name)を使って除外する。
- 設備ごとに線や行を分けるには、変換の `Partition by values`(`machine_id`)を使う。この変換は 1 つのフレームにしか使えないため、クエリを複数重ねるパネルでは、クエリごとに適用先を分ける。
- クエリの Alias を設定すると、表示名がラベルより優先される。設備別の凡例にするときは、Alias を空にして、Overrides で表示名を設定する。
- ブラウザによっては、Grafana Live の WebSocket が繋がらず、パネルが「No data」のままになる。デモ当日に使うブラウザで、事前に表示を確認する。

### パネル構成(1画面5段 + stat)
| 段 | パネル | 内容 |
|---|---|---|
| 1 | stat / ゲージ | ライン OEE と A/P/Q |
| 2 | 時系列 | 設備別 OEE(ストリーミング版とバッチ相当版を重ねる) |
| 3 | 積み上げ棒 | ロス(停止、速度、不良、他設備起因) |
| 4 | パレート図 | 停止理由別、不良理由別 |
| 5 | state timeline | 設備状態 |
| 右上 | stat | 異常注入から検知までの秒数 |

- スパイク(`spike-0-6-grafana-panels.md`)で、時系列(ストリーミング版とバッチ相当版の重ね描き)、パレート(最新のスナップショットだけの降順)、state timeline(設備ごとの行、状態ごとの色)が、プラグインだけで描画できることを確認した。
- このため、PostgreSQL は追加しない。
- ドリルダウンは、スパイクの対象に含めていない。実装時に、必要な範囲を確認する。

---

## 10. デモシナリオ(13〜15分)

| # | シナリオ | 時間 | 注入するもの | 下がる指標 | 原因が分かるパネル |
|---|---|---|---|---|---|
| 1 | 通常運転 | 約2分 | なし | なし(OEE 80% 台で安定) | ライン OEE、設備別 OEE |
| 2 | M2 の停止 | 約3分 | `INJECT_STOP`(M2) | Availability。M1 は BLOCKED、M3 は STARVED | ロスの積み上げ棒、state timeline、停止理由パレート |
| 3 | M1 の速度低下 | 約3分 | `INJECT_SLOWDOWN`(M1) | Performance のみ | ロスの積み上げ棒(速度ロス) |
| 4 | M3 の不良急増 | 約3分 | `INJECT_DEFECTS`(M3) | Quality | 不良理由パレート |
| 5 | まとめ | 約2分 | `CLEAR` | — | ストリーミング版とバッチ相当版の遅れの比較、アーキテクチャ説明 |

- 障害注入は、`oee.control` に `kafka-console-producer` か CLI からコマンドを送る。注入そのものが Kafka 上のイベントになる。
- 台本どおりに自動で注入するスクリプトも、任意で用意する。
- 各シナリオで、「どの A/P/Q が下がり、どのパネルで原因が分かるか」を、1行で台本に書いておく。

---

## 11. 未検証事項と実装時に確定する事項

### スパイクの結果(完了)
1. `cp-flink:2.3.0-cp1` は、arm64 の Colima で、Session クラスタ(JobManager と TaskManager)として起動した。
2. Flink SQL Client で、Kafka コネクタと `avro-confluent` フォーマットが使える。ただし、標準イメージには不足があり、JAR を追加した自作イメージ(`oee-flink:2.3.0-cp1-connectors`)で動かした。追加した JAR は、`flink-sql-connector-kafka-5.1.0-2.3.jar` と `flink-sql-avro-confluent-registry-2.3.0.jar`。
3. Grafana の Kafka プラグイン(`hamedkarbasi93-kafka-datasource@1.10.0`)で、手書きの JSON のストリームが、再読み込みなしで表示される。
4. 時系列、パレート(最新のスナップショットのみ、降順)、state timeline が描画できる。詳細は第9章に記載した。
5. プラグインは、Grafana の公式カタログで署名済みで、`GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS` は不要だった。

採用したフォールバックは、次の優先順位の 2 番目(`FROM cp-flink` の薄い自作イメージで、不足 JAR を追加する)。
1. `cp-flink` をそのまま使う。
2. `FROM cp-flink` の薄い自作イメージで、不足 JAR を追加する。**(採用)**
3. Apache Flink 公式イメージを使う。この場合は、研究会で「cp-flink ではなく Apache Flink 公式イメージを使った」と説明する。

### 実装時に確定する事項
- state timeline の入力元。第4章の出力トピック(`oee.out.*`)に、設備状態を出すものがない。`oee.machine.state` / `oee.machine.heartbeat`(Avro)をプラグインの Avro 対応で直接読むか、状態用の JSON 出力トピックを Flink で追加するかを決める。
- ライン性能の「理論出来高」の具体式。たとえば、全設備 RUN の秒数をボトルネックの理論サイクル(6秒)で割った値、などの案がある。
- `oee.control` の細かなコマンド体系。
- シミュレータの確率パラメータ(故障率、不良率、復旧時間)。通常時に OEE 80〜85% となるよう調整する。
- Control Center の起動をプロファイルで切り替えるかどうか。
- 遅延データのデモを入れるか。

### 範囲外
本書は設計までを対象とする。シミュレータ、Compose、Flink SQL、ダッシュボード JSON は、作成者自身が実装する。
