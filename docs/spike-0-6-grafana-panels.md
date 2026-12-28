# 0-6. Kafka データソースプラグインで時系列・パレート・state timeline が描画できるか確認する手順

[`todo.md`](todo.md) の 0-6 を実施するための手順書です。0-5 で導入した `hamedkarbasi93-kafka-datasource` を使い、[`design.md`](design.md) 第9章のパネルのうち、成立するか不明な 3 種類を、手で投入した JSON で確認します。実際の Flink 出力ではなく、設計書のスキーマを真似た検証用データを使います。

> **注意(未実機検証):**
> この手順書は、プラグインの README(v1.10.0)と Grafana の標準機能をもとに書いた設計段階のものです。実機では動かしていません。パネルのオプション名や変換(Transformation)の名前が、Grafana 12.3.0 の画面と少し違う場合は、画面の表記に合わせて読み替えてください。

---

## 1. 前提と完了条件

0-5 が完了していることが前提です。コマンドはリポジトリのルートで実行します。bash / zsh / fish のどれでも動くように書いています。

| 項目 | 値 |
|---|---|
| Grafana | `http://127.0.0.1:3000`(`admin` / 0-5 で設定したパスワード) |
| データソース | 0-5 で作成した `Kafka-Spike`(Bootstrap Servers は `broker:29092`、Security Protocol は `PLAINTEXT`) |
| Kafka | コンテナ内から `broker:29092` |
| データ形式 | プレーン JSON |
| 検証専用トピック | `oee.spike.ts.stream`、`oee.spike.ts.coarse`、`oee.spike.loss`、`oee.spike.state`(いずれも 3 パーティション、レプリカ 1) |

### 完了条件
次の 3 つを、ブラウザの再読み込みや自動更新(Auto-refresh)なしで確認できることです。

1. **時系列**: 3 設備(M1〜M3)の値が別々の線として描画され、ストリーミング版とバッチ相当版の 2 系統を 1 枚に重ねられる。
2. **パレート**: 理由コード別の失われた秒数が、**最新のスナップショットの値**で、降順の棒グラフとして描画される。
3. **state timeline**: 3 設備の状態が、設備ごとの行に、状態ごとの色で描画される。

3 つのうち 1 つでも成立しない場合は、第8章の記録に「何ができなかったか」と「どの代替で行くか」を書き、0-7 で判断します。

---

## 2. 起動状態の確認と専用トピックの作成

1. Kafka と Grafana が起動していることを確認します。起動していなければ、0-5 の手順 4 で Grafana だけを起動します。

   ```bash
   docker compose ps broker grafana
   ```

2. 検証専用トピックを 4 つ作成します。

   ```bash
   docker compose exec broker bash -c 'for t in oee.spike.ts.stream oee.spike.ts.coarse oee.spike.loss oee.spike.state; do kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic $t --partitions 3 --replication-factor 1; done'
   docker compose exec broker kafka-topics --bootstrap-server broker:29092 --list
   ```

   一覧に 4 つのトピックが出ることを確認します。

3. Grafana で新しいダッシュボードを作ります(**Dashboards** → **New** → **New dashboard**)。以降の 3 パネルを、このダッシュボードに追加します。
   - 右上の時間範囲は **Last 5 minutes** にします。
   - Auto-refresh は **Off** のままにします(Grafana Live の WebSocket による即時受信を確かめるためです)。

---

## 3. 確認 1: 時系列(設備別 OEE、ストリーミング版とバッチ相当版の重ね描き)

設計書の第2段「設備別 OEE の時系列」に相当します。Flink の出力は、複数の設備の行が 1 つのトピックに混ざって流れます。そのため、**設備ごとに線を分けられるか**が焦点です。

### 3-1. パネルとクエリの設定

1. **+ Add visualization** で、データソース `Kafka-Spike` を選び、パネルの種類を **Time series** にします。
2. クエリ A を次のように設定します。

   | 項目 | 値 |
   |---|---|
   | Topic | `oee.spike.ts.stream` |
   | Fetch Partitions を押す → Partition | `All partitions` |
   | Message Format | `JSON` |
   | Offset | `Latest` |
   | Timestamp Mode | `Dashboard received time` |
   | Alias | (空欄) |

3. **+ Query** でクエリ B を追加し、Topic だけを `oee.spike.ts.coarse` に変えます。残りの項目は A と同じにします。

> Alias は空欄にします。Alias を入れると、3 設備の線がすべて同じ名前になり、`stream1`、`stream2` のように番号が付いて、`machine_id` のラベルが表示名に出ません。

### 3-2. 設備ごとに線を分ける変換

**Partition by values** は、1 つのフレームにしか使えません。クエリが 2 つあると 2 つのフレームになり、`Partition by values only works with a single frame.` というエラーが出ます。そこで、クエリごとに変換をかけます。

1. まず、クエリ B を一時的に非表示にします(クエリ B の目のアイコンを押す)。クエリ A だけにして、次の手順 2〜3 を行います。
2. **Transformations** タブで **Partition by values** を追加し、フィールドに `machine_id` を選びます。設備名が系列名に出る方の Naming を選びます。
3. 投入したデータで、設備ごとに線が分かれることを確認します。
4. 次に、クエリ B の目のアイコンを押して、表示に戻します。このとき、エラーが再び出ます。
5. 追加した **Partition by values** の変換を、クエリ A だけに限定します。変換のヘッダーにある、適用先を絞る設定(Grafana 12.3.0 では「Apply transformation to」または「Filter data by query refId」といった名前)を開き、`A` を選びます。
6. もう 1 つ **Partition by values** を追加して、フィールドは同じ `machine_id` にし、適用先を `B` に限定します。
7. A と B のどちらも、設備ごとに分かれることを確認します。
8. プラグインが付ける `partition` と `offset` も、数値フィールドなので、線として描画されます。**Filter fields by name** を、`Partition by values` の**前**に 1 つ追加し、`Time`、`machine_id`、`oee` だけを残します(A と B のフィールド名は同じなので、適用先を絞る必要はありません)。分けた後に絞ると、`oee M1`、`partition M1` のように設備ごとの名前になり、選択が面倒です。
9. 凡例で、どの線が「ストリーミング版」「バッチ相当版」の「どの設備」かを区別できるようにします。パネルの **Overrides** で **Add field override** → **Fields returned by query** → `A` を選び、**Standard options > Display name** に `stream ${__field.labels.machine_id}` を設定します。B も同様に、`coarse ${__field.labels.machine_id}` を設定します。

適用先を絞る設定が見つからない場合は、次の代替を試します。

- 投入する JSON に、`"version":"stream"` と `"version":"coarse"` のようなフィールドを加える。Flink の出力にも同じ区別を足せます。**Merge** で 2 つのクエリを 1 つにまとめ、**Partition by values** で `machine_id` と `version` の両方を選ぶ。

線が設備ごとに分かれない場合は、代わりに **Prepare time series**(Multi-frame time series など、出てくる形式)を試します。**どの変換の組み合わせで分かれたか**を、第8章に記録します。

### 3-3. データの投入

ブラウザでパネルの編集画面を開いたまま、ホストの別ターミナルを 2 つ使います。

ターミナル A(ストリーミング版。2 秒おきに 3 設備分、約 1 分):

```bash
docker compose exec -T broker bash -c 'for i in $(seq 1 30); do for m in M1 M2 M3; do printf "{\"machine_id\":\"%s\",\"oee\":0.%d}\n" $m $((70+RANDOM%20)); done; sleep 2; done | kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.ts.stream'
```

ターミナル B(バッチ相当版。10 秒おきに 3 設備分、約 1 分):

```bash
docker compose exec -T broker bash -c 'for i in $(seq 1 6); do for m in M1 M2 M3; do printf "{\"machine_id\":\"%s\",\"oee\":0.%d}\n" $m $((70+RANDOM%20)); done; sleep 10; done | kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.ts.coarse'
```

### 3-4. 判定

- [x] 投入のたびに、再読み込みなしで線が右へ伸びる。
- [x] M1、M2、M3 が別々の線になり、凡例に設備名と版(`stream` / `coarse`)が区別できる形で出る。
- [x] ストリーミング版が細かく、バッチ相当版が粗く描かれ、1 枚に重なっている。
- [x] 値が 0.70〜0.89 の範囲で、数値として扱われている(文字列になっていない)。
- [ ] (補助)Timestamp Mode を `Kafka event time` に切り替えても、線が描画される。Flink の出力では、Kafka のレコード時刻がイベント時刻になる想定のため、どちらが使えるかを記録しておく。

---

## 4. 確認 2: パレート(スナップショット行の棒グラフ)

設計書の第4段「停止理由別、不良理由別のパレート」に相当します。Flink は窓ごとに「現在値のスナップショット行」を出力します。トピックには同じ理由コードの行が、窓ごとに積み重なります。そこで、**古い行を無視して最新のスナップショットだけを棒にできるか**が焦点です。

### 4-1. パネルとクエリの設定

1. 新しいパネルを追加し、パネルの種類を **Bar chart** にします。
2. クエリを次のように設定します。

   | 項目 | 値 |
   |---|---|
   | Topic | `oee.spike.loss` |
   | Partition | `All partitions` |
   | Message Format | `JSON` |
   | Offset | `Latest` |
   | Timestamp Mode | `Dashboard received time` |

### 4-2. 最新値だけを降順で並べる変換

**Transformations** タブに、次の順で追加します。

1. **Filter data by values**: `loss_type` が `STOP` の行だけを残します(条件は Match all、`loss_type` Is equal `STOP`)。
2. **Group by**: `reason_code` を **Group by**、`lost_sec` を **Calculate** の **Last** にします。同じ理由コードの行が複数あっても、最後に届いた値が残ります。
3. **Sort by**: `lost_sec (Last)` を **Reverse**(降順)にします。

次に、Bar chart のオプションを設定します。

- **X Axis** に `reason_code` を選びます。
- **Show values** を **Always** にします(棒の上に値を出して、判定しやすくするためです)。

### 4-3. データの投入

スナップショット 1 を投入します。

```bash
printf '%s\n' \
  '{"window_end":"2026-01-01T00:00:05Z","machine_id":"M2","loss_type":"STOP","reason_code":"JAM","lost_sec":30}' \
  '{"window_end":"2026-01-01T00:00:05Z","machine_id":"M2","loss_type":"STOP","reason_code":"SENSOR_FAULT","lost_sec":12}' \
  '{"window_end":"2026-01-01T00:00:05Z","machine_id":"M2","loss_type":"STOP","reason_code":"TOOL_CHANGE","lost_sec":8}' \
  '{"window_end":"2026-01-01T00:00:05Z","machine_id":"M3","loss_type":"DEFECT","reason_code":"SCRATCH","lost_sec":5}' \
  | docker compose exec -T broker kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.loss
```

パネルに棒が出ることを確認してから、約 10 秒後にスナップショット 2 を投入します。順位が入れ替わるように、`SENSOR_FAULT` を 12 から 50 に増やしています。

```bash
printf '%s\n' \
  '{"window_end":"2026-01-01T00:00:10Z","machine_id":"M2","loss_type":"STOP","reason_code":"JAM","lost_sec":35}' \
  '{"window_end":"2026-01-01T00:00:10Z","machine_id":"M2","loss_type":"STOP","reason_code":"SENSOR_FAULT","lost_sec":50}' \
  '{"window_end":"2026-01-01T00:00:10Z","machine_id":"M2","loss_type":"STOP","reason_code":"TOOL_CHANGE","lost_sec":8}' \
  '{"window_end":"2026-01-01T00:00:10Z","machine_id":"M3","loss_type":"DEFECT","reason_code":"SCRATCH","lost_sec":9}' \
  | docker compose exec -T broker kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.loss
```

### 4-4. 判定

- [x] スナップショット 1 の後に、`JAM`(30)、`SENSOR_FAULT`(12)、`TOOL_CHANGE`(8)の 3 本が降順で出る。`DEFECT` の `SCRATCH` は出ない。
- [x] スナップショット 2 の後に、再読み込みなしで、`SENSOR_FAULT`(50)、`JAM`(35)、`TOOL_CHANGE`(8)の順に**入れ替わる**。値が 12 + 50 のように足し合わされていない。
- [x] `loss_type` を `DEFECT` に変えると、不良理由のパレートを同じ作りで出せる(条件を変えて確認する)。
- [x] (補助)累積比率の折れ線を重ねられるか。**Add field from calculation** の **Cumulative functions** などで累積値のフィールドは作れる。ただし、Bar chart パネルは棒と折れ線の重ね描きに対応していない可能性がある。重ねられない場合は「棒のみ(降順)で足りる」か「累積値は別パネルまたはテーブルで見せる」かを記録する。

最新のスナップショットだけにならない場合は、次の代替を試し、結果を記録します。

- クエリの **Offset** を `Last N messages` にして、N を 1 スナップショットの行数にする。
- Flink 側で、窓ごとに全理由コードを出し切る形にして、`window_end` の最大値で **Filter data by values** をかける。

---

## 5. 確認 3: state timeline(設備状態)

設計書の第5段「設備状態の state timeline」に相当します。**設備ごとの行に分かれるか**と、**状態の文字列が色付きの帯になるか**が焦点です。

### 5-1. パネルとクエリの設定

1. 新しいパネルを追加し、パネルの種類を **State timeline** にします。
2. クエリを次のように設定します。

   | 項目 | 値 |
   |---|---|
   | Topic | `oee.spike.state` |
   | Partition | `All partitions` |
   | Message Format | `JSON` |
   | Offset | `Latest` |
   | Timestamp Mode | `Dashboard received time` |

3. **Transformations** タブで、次の 2 つを、この順に追加します。
   1. **Filter fields by name**: 時刻(`Time`)、`machine_id`、`state` だけを選びます。プラグインは Kafka の `partition` と `offset` を数値フィールドとして付けるため、除外しないと、行や線として描画されます。**分ける前に**絞ると、選択肢が `partition` や `offset` のままで、設備名は付きません。
   2. **Partition by values**: `machine_id` で分けます(3-2 と同じ方法です)。

   Partition by values の後に絞ると、`state M1`、`partition M1` のように、設備ごとの名前になり、選択が面倒になります。その場合は、**Filter fields by name** の正規表現(Use regular expression)で、`^(Time|state.*)$` のように指定します。
4. パネルの **Value mappings** に、次の色を設定します。

   | 値 | 色 |
   |---|---|
   | `RUN` | green |
   | `STOP` | red |
   | `SETUP` | yellow |
   | `STARVED` | blue |
   | `BLOCKED` | orange |

### 5-2. データの投入

5 秒おきに 3 設備の状態を送り、M2 が停止して M1 が BLOCKED、M3 が STARVED になる流れを再現します(約 30 秒)。

```bash
docker compose exec -T broker bash -c 'for s in "RUN RUN RUN" "RUN STOP RUN" "BLOCKED STOP STARVED" "BLOCKED STOP STARVED" "RUN RUN STARVED" "RUN RUN RUN"; do set -- $s; printf "{\"machine_id\":\"M1\",\"state\":\"%s\"}\n{\"machine_id\":\"M2\",\"state\":\"%s\"}\n{\"machine_id\":\"M3\",\"state\":\"%s\"}\n" $1 $2 $3; sleep 5; done | kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.state'
```

### 5-3. 判定

- [x] M1、M2、M3 が別々の行になり、行の名前に設備名が出る。
- [x] 状態が、設定した色の帯で描画される。同じ状態が続く区間は、1 本の帯につながる(**Merge equal consecutive values** が有効)。
- [x] 投入に合わせて、再読み込みなしで帯が伸びる。
- [x] M2 の `STOP`(赤)の帯と同じ時間帯(横軸が同じ位置)に、M1 の行が `BLOCKED`(オレンジ)、M3 の行が `STARVED`(青)になっている。3 つの行が横軸で揃っていて、上下に見比べられる。投入データでは、M2 の `STOP` は約 15 秒続きます。最初の 5 秒は M1 と M3 が `RUN` のままで、後半の 10 秒に、M1 が `BLOCKED`、M3 が `STARVED` になります。

---

## 6. 描画されない場合の切り分け

| 症状 | 確認すること |
|---|---|
| パネルが「No data」のままで、エラーも出ない | ブラウザと Grafana の WebSocket(`/api/live/ws`)が繋がっていない可能性があります。DevTools の Network → `WS` を開いたままページを再読み込みし、`/api/live/ws` が Status `101` で保たれているかを確認します。Grafana のログに `subscribeStream` が出ていなければ、購読が始まっていません(`docker compose logs -f grafana \| grep -E "subscribeStream\|runStream"`)。サーバー側は、`curl -i -H "Connection: Upgrade" -H "Upgrade: websocket" -H "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==" -H "Sec-WebSocket-Version: 13" -H "Origin: http://localhost:3000" -u "admin:<パスワード>" http://127.0.0.1:3000/api/live/ws` が `101 Switching Protocols` を返せば正常です。**ブラウザを変えると表示される場合があります。** 今回の検証では、Chrome 系のブラウザで表示されず、Safari で表示されました。まず別のブラウザかシークレットウィンドウで試します。 |
| 何も描画されない | パネルの **Offset** が `Latest` のとき、クエリを開始する前に投入したメッセージは表示されません。**クエリを開始してから**投入してください。クエリは、パネル編集画面の時間範囲の右隣にある更新ボタン(丸い矢印)で再実行できます。 |
| データを投入しても何も出ない | 投入先のトピックにメッセージが届いたかを確認します。`docker compose exec -T broker kafka-run-class kafka.tools.GetOffsetShell --bootstrap-server broker:29092 --topic <トピック名>` で、パーティションごとのオフセットが増えていれば、届いています。 |
| Kafka に届いているか分からない | `docker compose exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic <トピック名> --from-beginning --max-messages 5` で確認します。 |
| 設備が 1 本の線(行)にまとまる | **Partition by values** の対象フィールドが `machine_id` になっているかを確認します。変換の順序を入れ替えて試します。 |
| 数値が文字列になる | 投入した JSON の数値を、引用符で囲んでいないかを確認します。 |
| state timeline に帯が出ない | `state` のフィールドが文字列として届いているかを、Table パネルまたは **Table view** で確認します。 |
| 時間軸の範囲外に出る | ダッシュボードの時間範囲を **Last 5 minutes** にします。 |

---

## 7. 後始末

検証用トピックを残す必要がなければ、削除します。Grafana のダッシュボードは、0-7 で結果を `design.md` に反映するまで残しておきます。

```bash
docker compose exec broker bash -c 'for t in oee.spike.ts.stream oee.spike.ts.coarse oee.spike.loss oee.spike.state; do kafka-topics --bootstrap-server broker:29092 --delete --topic $t; done'
```

---

## 8. 検証結果の記録テンプレート

3 つの確認を終えたら、次の内容を書き残し、`todo.md` の 0-6 を完了にします。0-7 で `design.md` 第11章に反映する材料になります。手順書を書いただけでは、完了にしません。

```markdown
### スパイク 0-6 検証記録

- 実施日: YYYY-MM-DD
- 実施環境: (macOS / Colima / Docker のバージョン)
- 使用イメージ: Grafana `grafana/grafana:12.3.0`、プラグイン `hamedkarbasi93-kafka-datasource@1.10.0`

#### 時系列
- 設備ごとに線が分かれたか: (成功 / 失敗)
- 分けるのに使った変換: (例: Partition by values / machine_id)
- ストリーミング版とバッチ相当版の重ね描き: (成功 / 失敗)
- Timestamp Mode(Dashboard received time / Kafka event time)の使い分け: (結果)

#### パレート
- 最新スナップショットだけが棒になったか: (成功 / 失敗)
- 使った変換の組み合わせ: (例: Filter / Group by Last / Sort by)
- 累積比率の折れ線: (重ねられた / 重ねられなかった。代替案)
- 不良理由のパレート(`DEFECT`)も同じ作りで出せたか: (成功 / 失敗)

#### state timeline
- 設備ごとの行に分かれたか: (成功 / 失敗)
- 状態ごとの色と、連続値の結合: (成功 / 失敗)
- 状態を読む元のトピック: (下の申し送りを参照)

#### 0-7 への申し送り
- フォールバック(PostgreSQL の追加など)の要否: (要 / 不要。理由)
- 設計書の修正が必要な点: (例: スナップショット行に `window_end` を含める、累積比率の見せ方の変更)
- state timeline の入力元: 設計書の出力トピックは 4 つ(`oee.out.*`)で、設備状態を出すものがない。`oee.machine.state` / `oee.machine.heartbeat`(Avro)をプラグインの Avro 対応で直接読むのか、状態用の JSON 出力トピックを Flink で追加するのかを判断する。
```

---

## 9. 参照資料

- [GitHub: hoptical/grafana-kafka-datasource(v1.10.0 README)](https://github.com/hoptical/grafana-kafka-datasource/blob/v1.10.0/README.md)
- [Grafana Documentation: State timeline](https://grafana.com/docs/grafana/latest/panels-visualizations/visualizations/state-timeline/)
- [Grafana Documentation: Bar chart](https://grafana.com/docs/grafana/latest/panels-visualizations/visualizations/bar-chart/)
- [Grafana Documentation: Transform data](https://grafana.com/docs/grafana/latest/panels-visualizations/query-transform-data/transform-data/)
- [`spike-0-5-grafana-kafka.md`](spike-0-5-grafana-kafka.md)
- [`design.md`](design.md) 第9章(Grafana ダッシュボード)・第11章(未検証事項)
a/latest/panels-visualizations/query-transform-data/transform-data/)
- [`spike-0-5-grafana-kafka.md`](spike-0-5-grafana-kafka.md)
- [`design.md`](design.md) 第9章(Grafana ダッシュボード)・第11章(未検証事項)
