# 0-5. Grafana で Kafka データソースプラグインと手書き JSON ライブ表示を確認する手順

[`todo.md`](todo.md) の 0-5 を実施するための手順書です。Grafana 公式イメージに Kafka データソースプラグイン（`hamedkarbasi93-kafka-datasource`）を導入し、手書きプレーン JSON メッセージがブラウザ再読み込みなしでライブ表示されることを確認します。パレート図や state timeline などの本格的な OEE パネル検証（0-6）は後続タスクとし、本手順では扱いません。

> **注意:**
> 本手順書は、Compose 環境に Grafana サービスを追加する前に、設計段階で書いたものです。実機で実施済みで、結果は [`design.md`](design.md) 第11章に記載しています。画面の表記が実機と異なる箇所は、トラブルシューティングの表を含めて、実施時に修正しています。

---

## 1. 前提と完了条件

コマンドはすべてホスト側のリポジトリ直下で実行します。Kafka 側の操作には既存の [`compose.yaml`](../compose.yaml) の `broker` サービスを使用します。

| 項目 | 設定値 / 接続先 |
|---|---|
| Grafana イメージ | `grafana/grafana:12.3.0`（公式イメージ） |
| プラグイン | `hamedkarbasi93-kafka-datasource` バージョン `1.10.0`（community 署名済み） |
| Grafana サービス名 | `grafana` |
| Grafana 実行ユーザー | UID `472` (`472:472`) |
| Grafana UI | ホストから `http://127.0.0.1:3000` |
| Kafka ブローカー | コンテナ内ネットワークから `broker:29092` |
| 検証専用トピック | `oee.spike.grafana`（3 partitions, replication factor 1） |
| データ形式 | プレーン JSON（Avro / Schema Registry は不要） |

### 完了条件
1. Grafana 12.3.0 上でプラグイン（v1.10.0）が正常に認識・ロードされること。
2. データソース設定（`broker:29092`）で「Save & test」が成功すること。**ただし「Save & test」の成功だけで完了とはみなしません。**
3. 専用トピック `oee.spike.grafana` を購読したパネルを開いた状態で、`kafka-console-producer` から対話的に送信した手書き JSON メッセージが、**ブラウザの再読み込みやダッシュボードの定期自動更新（Auto-refresh）なしに、WebSocket（Grafana Live）経由で順次リアルタイムにパネルへ反映されること**。

---

## 2. セキュリティ制約とイメージの例外扱い

コンテナイメージは `registry.redhat.io` を原則としますが、Grafana は配布されていないためベンダー公式イメージ（`grafana/grafana:12.3.0`）を例外として利用します。バージョン固定、`127.0.0.1:3000:3000` バインド、非 root 実行（UID `472`）を適用します。この例外扱いは将来作成する `README.md` に明記します。

---

## 3. Compose への Grafana サービス追加（設定例）

[`compose.yaml`](../compose.yaml) の既存の `services:` 配下に `grafana` サービスを、`volumes:` 配下に `grafana-data` をそれぞれ追記します。

```yaml
services:
  # --- 既存サービス (zookeeper, broker, ...) の末尾に追記 ---

  grafana:
    image: grafana/grafana:12.3.0
    container_name: grafana
    hostname: grafana
    user: "472:472"
    ports:
      - "127.0.0.1:3000:3000"
    environment:
      GF_SECURITY_ADMIN_USER: admin
      GF_SECURITY_ADMIN_PASSWORD: admin
      # プラグインの事前自動インストール (初回起動時にインターネット接続が必要)
      GF_PLUGINS_PREINSTALL_SYNC: "hamedkarbasi93-kafka-datasource@1.10.0"
    volumes:
      - grafana-data:/var/lib/grafana
    depends_on:
      - broker

volumes:
  # --- 既存 volumes の末尾に追記 ---
  grafana-data:
```

### 設定のポイント
- **同一ネットワークへの参加:** 既存の `broker` と同一のデフォルトネットワークで起動するため、コンテナ内から `broker:29092` で直接名前解決・通信できます。
- **データ永続化:** 名前付きボリューム `grafana-data` を `/var/lib/grafana` にマウントします。
- **プラグイン固定導入:** `GF_PLUGINS_PREINSTALL_SYNC` に固定バージョン `@1.10.0` を指定し、起動時に自動同期します（初回は外部ネットワークへのアクセスが必要です）。
- **署名設定:** プラグイン `hamedkarbasi93-kafka-datasource@1.10.0` は公式カタログで Community 署名済みのため、標準状態では `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS` は設定しません。

---

## 4. Grafana の起動とプラグイン状態の確認

Grafana サービスのみを起動します。他のコンテナを巻き込んで停止・再作成しないでください。

1. Kafka 関連サービスが正常に稼働していることを事前に確認します。

   ```bash
   docker compose ps broker zookeeper
   ```

2. Compose 定義を構文チェックし、`--no-deps` を指定して Grafana サービスのみを起動します。

   ```bash
   docker compose config --quiet
   docker compose up -d --no-deps grafana
   ```

3. ログを確認し、プラグインの登録と起動エラーがないことを検査します。

   ```bash
   docker compose logs -f grafana
   ```

   - ログ内にプラグインのダウンロード完了、登録（`Plugin registered id=hamedkarbasi93-kafka-datasource`）、および起動エラー（バイナリ実行失敗やクラッシュ等）がないことを確認します（※arm64 向けロード等のアーキテクチャ詳細がログに明記されるとは限りません。エラーなくプラグインが登録されていれば正常です）。確認後 `Ctrl+C` でログ監視を終了します。
   - **未署名エラーが出た場合の切り分け:**
     万が一ログに「plugin is unsigned」と出力されてプラグインが認識されない場合に限り、一時措置として `environment:` に以下を追加し、Grafana のみを再作成します。

     ```yaml
     GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS: "hamedkarbasi93-kafka-datasource"
     ```

     ```bash
     docker compose up -d --force-recreate --no-deps grafana
     ```

     ※もし「plugin signature invalid」や「modified」と表示された場合は、バイナリの破損や改竄が疑われるため、未署名許可ではなくプラグインキャッシュの削除と再ダウンロードを行ってください。

4. ブラウザでアクセスを確認します。
   - URL: `http://127.0.0.1:3000`
   - ユーザー名: `admin` / 初期パスワード: `admin`
   - 初回ログイン時にパスワード変更を促された場合は、画面の指示に従って新しいパスワードを設定します（名前付きボリューム `grafana-data` がすでに存在する場合は、以前保存した資格情報を使用します）。

---

## 5. 検証専用トピックの作成と Kafka 単体切り分けの準備

本検証専用のトピックを作成し、トラブルシューティング用のコンソール consumer を準備します。

1. 専用トピック `oee.spike.grafana` を 3 パーティションで作成します。

   ```bash
   docker compose exec broker kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic oee.spike.grafana --partitions 3 --replication-factor 1
   docker compose exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic oee.spike.grafana
   ```

2. Kafka 単体の疎通・メッセージ到達を切り分けるコマンドを確認します（後で Grafana にデータが届かない場合に別ターミナルで実行します）。

   ```bash
   docker compose exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic oee.spike.grafana --from-beginning
   ```

---

## 6. Grafana UI でのデータソース追加

Grafana の Web コンソールから Kafka データソースを設定します。

1. 左側ナビゲーションメニューから **Connections** → **Data sources** を開き、**Add data source** をクリックします。
2. 検索バーに `Kafka` と入力し、**Kafka Datasource**（`hamedkarbasi93-kafka-datasource`）を選択します。
3. データソースの設定項目を次のように入力します。
   - **Name**: `Kafka-Spike`
   - **Bootstrap Servers**: `broker:29092`
     - **注意:** `localhost:9092` を入力してはいけません。Grafana コンテナ内における `localhost` は自分自身を指すため接続に失敗します。必ず Compose 内部ホスト名 `broker:29092` を指定してください。
   - **Security Protocol**: `PLAINTEXT`
   - **Private Data Source Connect (PDC)**: Off（無効）
   - **Avro Schema Registry**: 空欄のまま（今回のスパイクではプレーン JSON を扱うため不要）
4. 画面最下部の **Save & test** をクリックします。
   - 「Success」「Database Connection OK」などの成功通知が表示されることを確認します。
   - **重要:** ここで成功しても「Broker との初期ハンドシェイクができた」ことしか保証されません。**Save & test の成功だけで検証完了にせず、必ず次節以降のライブストリーミング受信まで確認してください。**

---

## 7. ダッシュボード・パネルの作成とクエリ設定

ライブ受信を行うためのパネルを作成します。

1. 左側メニューから **Dashboards** → **New** → **New dashboard** をクリックします。
2. ダッシュボード画面上部の自動更新間隔（Auto-refresh）が **Off** になっていることを確認します（定期ポーリングではなく WebSocket での即時受信を検証するため）。
3. **+ Add visualization** をクリックし、データソースとして先ほど追加したデータソース（Kafka Datasource）を選択します。
4. パネル上部の右側で Panel type を **Table**（または **Time series**）に設定します（生フィールドと受信時刻の確認には Table が容易です）。
5. クエリ編集画面で各項目を次のように設定します。

   | クエリ項目 | 設定値 | 説明 |
   |---|---|---|
   | **Topic** | `oee.spike.grafana` | 検証用トピック名 |
   | **Fetch Partitions** | （ボタンをクリック） | パーティション一覧を取得する |
   | **Partition** | `All partitions` | 3パーティションすべてを購読対象にする |
   | **Message Format** | `JSON` | プレーン JSON をパースして平坦化する |
   | **Offset** | `Latest` | パネル購読開始以降の新規メッセージのみ受信 |
   | **Timestamp Mode** | `Dashboard received time` | **Grafana プラグインの受信時刻**をタイムスタンプとする（※ブラウザ側の受信時刻ではありません） |

6. 設定後、パネル編集画面の時間範囲の右隣にある更新ボタン（丸い矢印）をクリックしてクエリを一度開始し、購読セッションが確立するまで数秒待ちます（「Run queries」という名前のボタンは、Grafana 12.3.0 の画面にはありません）。
7. **Offset の挙動に関する注意:**
   - `Latest` を指定しているため、**パネルが購読を開始する前にトピックへ投入された過去のメッセージは表示されません**。
   - 過去メッセージも含めて確認したい場合は、一時的に `Earliest` や `Last N messages` に切り替えて確認する（補助確認）ことができます。
8. ダッシュボードの Auto-refresh を **Off** にしたまま、編集画面を開いておくか **Apply** を押してパネルを表示状態（購読状態）を維持します。

---

## 8. 手書き JSON のライブストリーミング受信テスト

対話プロデューサを起動し、数秒間隔で JSON を 1 行ずつ投入してライブ描画を確認します。

1. ダッシュボードの Auto-refresh が **Off** であることを再確認します。
2. ホストのターミナルで `kafka-console-producer` を対話モードで起動します。

   ```bash
   docker compose exec -it broker kafka-console-producer --bootstrap-server broker:29092 --topic oee.spike.grafana
   ```

3. 入力プロンプト（`>`）が表示されたら、数秒の間隔を空けながら、以下の 1 行 JSON を 1 つずつ貼り付けて `Enter` を押します。

   1行目投入:
   ```json
   {"machine_id": "M1", "oee": 0.85}
   ```
   （約 3〜5 秒待機）

   2行目投入:
   ```json
   {"machine_id": "M1", "oee": 0.55}
   ```
   （約 3〜5 秒待機）

   3行目投入:
   ```json
   {"machine_id": "M1", "oee": 0.82}
   ```

4. 入力が完了したら `Ctrl+C` でプロデューサを終了します。

5. **判定と観察:**
   - **即時受信:** ブラウザの再読み込み（F5）や定期自動更新（Auto-refresh）が不要で、メッセージを送信した瞬間に WebSocket 経由でパネルに順次新しい行（または時系列点）が追加されること。
   - **型の保持:** プラグインによって JSON が自動解釈され、文字列型（`machine_id`: `"M1"`）と数値型（`oee`: `0.85`, `0.55`, `0.82`）が正しく認識されていること。

6. **Kafka 単体の切り分け（トラブル時）:**
   もし Grafana 側にデータが表示されない場合は、トピック自体にデータが書き込まれているかを別ターミナルで確認します。

   ```bash
   docker compose exec broker kafka-console-consumer --bootstrap-server broker:29092 --topic oee.spike.grafana --from-beginning --max-messages 3
   ```
   ここで 3 件の JSON が表示されれば Kafka 側は健全であり、Grafana 側のクエリ設定または WebSocket 接続に原因があると絞り込めます。

---

## 9. エラーの切り分け（トラブルシューティング）

| 症状 | 主な原因 | 確認手順と対策 |
|---|---|---|
| **Save & test で接続エラー (`connection refused` など)** | Bootstrap Servers に `localhost:9092` を指定している | Grafana コンテナ内部からはホストの `localhost` には届きません。Bootstrap Servers には `broker:29092` を設定してください。 |
| **プラグインがリストに表示されない / 起動しない** | プラグインの署名エラー、またはダウンロード失敗 | `docker compose logs grafana` を確認します。Community 署名が認識されているか確認し、未署名判定が出ている場合のみ第4節の `GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS` を指定して再作成してください。 |
| **arm64 環境（Colima / Apple Silicon）でプラグインがクラッシュする** | プラグインバイナリのアーキテクチャ不一致 | v1.10.0 には公式で `linux_arm64` バイナリが含まれています。ログに実行エラーやクラッシュログが出ていないか確認してください。 |
| **Save & test は通るが、プロデュースしてもパネルが更新されない** | 1. Offset が `Latest` なのに送信前にクエリ開始・表示していない<br/>2. WebSocket 接続（`/api/live/ws`）が切断されている<br/>3. ブラウザ側の問題（拡張機能など） | 1. パネルの更新ボタン（丸い矢印）でクエリを実行し、購読セッションを維持したままプロデューサから新規入力してください。<br/>2. ブラウザの開発者ツール（F12）の Network タブで `WS` フィルタを開いたままページを再読み込みし、`/api/live/ws` への接続がステータス 101（Switching Protocols）で維持されているか確認してください。Grafana のログに `subscribeStream` が出ているかも確認します。<br/>3. 別のブラウザやシークレットウィンドウで試してください。Chrome 系で表示されず、Safari で表示された事例があります。 |
| **JSON がフィールドに分解されず生文字列になる** | Message Format の選択誤り、または不正な JSON | クエリの **Message Format** が `JSON` になっているか確認してください。また、改行が含まれる複数行 JSON ではなく、1行で完結した整形式 JSON を送信しているか確認してください。 |
| **過去に投入したデータが見えない** | Offset が `Latest` になっている | `Latest` は購読開始以降の新規メッセージのみを処理します。過去のデータを再読込したい場合は、一時的に `Offset` を `Earliest` または `Last N messages` に変更してください。 |

---

## 10. 検証結果の記録テンプレート

本手順の実施後、以下の項目を検証記録として残し、完了条件を満たした時点で `todo.md` の 0-5 を完了とします（手順書作成のみでは完了チェックを付けません）。

```markdown
### スパイク 0-5 検証記録

- 実施日: YYYY-MM-DD
- 実施環境: (例: macOS Sonoma / Apple Silicon M2, Colima vX.X.X, Docker vX.X.X)
- 使用イメージ:
  - Grafana: `grafana/grafana:12.3.0` (UID 472)
  - プラグイン: `hamedkarbasi93-kafka-datasource@1.10.0`
- プラグイン署名状態: (例: Community signed として正常認識 / unsigned 許可が必要だった 等)
- 専用トピック作成結果: `oee.spike.grafana` (3 partitions, replication 1)
- Save & test 結果: (成功 / 失敗時のログ)
- ライブストリーミング受信確認:
  - ブラウザ再読み込み / 自動 refresh なしでのリアルタイム描画: (成功 / 失敗)
  - 投入メッセージと表示値:
    - `{"machine_id": "M1", "oee": 0.85}` -> 受信時刻（プラグイン受信時刻）、machine_id、oee が描画されたか
    - `{"machine_id": "M1", "oee": 0.55}` -> 描画されたか
    - `{"machine_id": "M1", "oee": 0.82}` -> 描画されたか
  - 型認識: `machine_id` が文字列（ラベル）、`oee` が数値フィールドとして扱われたか
- 補助確認 (Earliest / Last N messages): (実施有無と結果)
- 後続スパイク (0-6) への申し送り事項:
  - (例: パレート図や state timeline の描画可否、Transform 機能の要否など)
```

---

## 11. 検証後の停止

Grafana を停止する場合は、以下を実行します。設定を保存した名前付きボリュームは残ります。

```bash
docker compose stop grafana
```

## 12. 参照資料

- [Grafana Plugins Catalog: Kafka Datasource v1.10.0](https://grafana.com/api/plugins/hamedkarbasi93-kafka-datasource/versions/1.10.0)
- [GitHub: hoptical/grafana-kafka-datasource (v1.10.0 README)](https://github.com/hoptical/grafana-kafka-datasource/blob/v1.10.0/README.md)
- [Grafana Documentation: Configure Grafana - PREINSTALL_SYNC](https://grafana.com/docs/grafana/latest/setup-grafana/configure-grafana/#preinstall_sync)
- [`design.md`](design.md) 第9章（Grafana ダッシュボード）・第11章（未検証事項）
- [`spike-0-4-flink-connectors.md`](spike-0-4-flink-connectors.md)
- [`compose.yaml`](../compose.yaml)
