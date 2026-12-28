# 0-4. Flink SQL Client で Kafka と Confluent Avro を確認する手順

[`todo.md`](todo.md) の 0-4 を実施するための手順書です。`cp-flink` の標準イメージ、不足 JAR を追加したイメージ、Apache Flink 公式イメージの順で確認します。OEE 計算用の SQL は扱いません。

## 1. 前提と完了条件

コマンドはリポジトリのルートで実行します。SQL のコードブロックは SQL Client に入力します。現在の [`compose.yaml`](../compose.yaml) のサービス名と接続先を使います。

| 項目 | 値 |
|---|---|
| Flink イメージ | `confluentinc/cp-flink:2.3.0-cp1` |
| Flink サービス | `jobmanager`、`taskmanager` |
| Kafka | コンテナ内から `broker:29092` |
| Schema Registry | コンテナ内から `http://schema-registry:8081` |
| Flink UI | ホストから `http://127.0.0.1:18081` |
| 検証専用トピック | `oee.spike.connector` |

完了条件は SQL Client から Avro レコードを Kafka に書き込み、Schema Registry にスキーマが登録され、同じレコードを Flink で読み戻せることです。`CREATE TABLE` の成功だけでは完了にしません。

この手順書を作成した際の環境では JobManager と TaskManager のみ起動していました。SQL Client の起動と `EXPLAIN` を試したところ、`kafka` の factory が見つからないエラーになりました。その後、JAR を追加したイメージで実施した結果は、[`design.md`](design.md) 第11章に記載しています。

## 2. 現在の環境を確認する

1. 稼働状態と Flink のバージョンを確認します。

   ```bash
   docker compose ps
   docker compose exec jobmanager /opt/flink/bin/flink --version
   docker compose exec jobmanager id
   ```

   今回の確認では `Version: 2.3.0-cp1`、実行ユーザーは `uid=9999(flink)` でした。

2. SQL Client と同梱 JAR を確認します。

   ```bash
   docker compose exec jobmanager /opt/flink/bin/sql-client.sh --help
   docker compose exec jobmanager ls -1 /opt/flink/lib /opt/flink/opt
   ```

   ファイル名に `kafka` や `avro` があるか記録します。ファイルの有無に加えて、次節の SQL で読み込みを確認します。標準イメージには、どちらのファイルもありませんでした。

## 3. コネクタとフォーマットを確認する

1. SQL Client を起動します。

   ```bash
   docker compose exec jobmanager /opt/flink/bin/sql-client.sh embedded
   ```

   `embedded` は SQL Client 内で SQL を処理し、設定されたクラスタにジョブを投入するモードです。以降は同じセッションで実行します。

2. 投入先と検証時の並列度を設定します。

   ```sql
   SET 'execution.target' = 'remote';
   SET 'rest.address' = 'jobmanager';
   SET 'rest.port' = '8081';
   SET 'parallelism.default' = '1';
   ```

3. 検証用の一時テーブルを定義します。

   ```sql
   CREATE TEMPORARY TABLE spike_avro (
     id INT,
     label STRING
   ) WITH (
     'connector' = 'kafka',
     'topic' = 'oee.spike.connector',
     'properties.bootstrap.servers' = 'broker:29092',
     'properties.group.id' = 'oee-spike-0-4',
     'scan.startup.mode' = 'earliest-offset',
     'format' = 'avro-confluent',
     'avro-confluent.url' = 'http://schema-registry:8081'
   );
   ```

4. 実行計画を作成し、factory と依存クラスを解決できるか確認します。

   ```sql
   EXPLAIN SELECT * FROM spike_avro;
   EXPLAIN INSERT INTO spike_avro VALUES (1, 'spike-0-4');
   ```

   計画が表示されたら第5節に進みます。ここではジョブを実行しないため、Kafka・Schema Registry への疎通は第5節で確認します。エラーは第7節で切り分けます。

5. JAR を追加する場合は SQL Client を終了します。

   ```sql
   QUIT;
   ```

## 4. cp-flink に不足 JAR を追加する

この節は第3節でコネクタまたはフォーマットの不足が分かった場合に実施します。SQL Client を開いている場合は `QUIT;` で終了します。ファイルの作成・編集とシェルコマンドの実行は、すべてホスト側のリポジトリ直下で行います。

ホストに保存した JAR を Dockerfile の `COPY` でイメージ内に配置し、そのイメージで JobManager と TaskManager を起動します。Dockerfile と Compose は以下の例に沿って作成者が編集します。

1. Flink 本体に合う SQL 用 JAR を選びます。今回の `2.3.0-cp1` で試す候補は次の2つです。Maven Central で配布を確認していますが、Confluent ビルドとの実行互換性はこのスパイクで確認します。

   | 用途 | Maven 座標 | JAR |
   |---|---|---|
   | Kafka SQL コネクタ | `org.apache.flink:flink-sql-connector-kafka:5.1.0-2.3` | `flink-sql-connector-kafka-5.1.0-2.3.jar` |
   | Confluent Avro SQL フォーマット | `org.apache.flink:flink-sql-avro-confluent-registry:2.3.0` | `flink-sql-avro-confluent-registry-2.3.0.jar` |

   Kafka コネクタは本体と別のバージョン体系です。`cp1` を JAR のバージョンに付けたり、Flink 1.x 向け JAR を混ぜたりしないでください。

2. Maven Central の固定 URL から JAR を取得します。以下は `spike-jars/` に保存する例です。

   ```bash
   mkdir -p spike-jars
   curl -fL --output spike-jars/flink-sql-connector-kafka-5.1.0-2.3.jar https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar
   curl -fL --output spike-jars/flink-sql-avro-confluent-registry-2.3.0.jar https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/2.3.0/flink-sql-avro-confluent-registry-2.3.0.jar
   shasum -a 256 spike-jars/*.jar
   ```

   取得 URL、ファイル名、SHA-256 を検証記録に残します。同じ機能の JAR がすでにある場合は、重複するバージョンを追加せず構成をそろえます。

3. リポジトリ直下に `Dockerfile.flink` を作成し、次の内容を保存します。

   ```dockerfile
   FROM confluentinc/cp-flink:2.3.0-cp1

   COPY --chown=9999:999 --chmod=644 \
       spike-jars/flink-sql-connector-kafka-5.1.0-2.3.jar \
       spike-jars/flink-sql-avro-confluent-registry-2.3.0.jar \
       /opt/flink/lib/

   USER 9999
   ```

   この時点のファイル配置は次のとおりです。

   ```text
   confluent-demo-oee/
   ├── compose.yaml
   ├── Dockerfile.flink
   └── spike-jars/
       ├── flink-sql-connector-kafka-5.1.0-2.3.jar
       └── flink-sql-avro-confluent-registry-2.3.0.jar
   ```

   `COPY` はホストの JAR をイメージ内の `/opt/flink/lib/` に配置します。所有者は UID `9999`・GID `999`、パーミッションは `644` にし、非 root ユーザーで読み取れるようにします。最後の `USER 9999` で実行ユーザーを指定します。

4. `compose.yaml` の `jobmanager` と `taskmanager` の `image` を変更し、`jobmanager` に `build` を追加します。以下は変更部分の抜粋です。既存の `services:` の配下を編集し、`user`、`command`、`ports`、`depends_on`、`environment` は残してください。

   ```yaml
   services:
     jobmanager:
       build:
         context: .
         dockerfile: Dockerfile.flink
       image: oee-flink:2.3.0-cp1-connectors
       # 既存の設定は残す

     taskmanager:
       image: oee-flink:2.3.0-cp1-connectors
       # 既存の設定は残す
   ```

   `jobmanager` でビルドしたローカルイメージを、両サービスで共有します。SQL Client もその `jobmanager` 内から起動します。

5. イメージをビルドし、Flink の2サービスを再作成します。この操作は既存の Flink ジョブを中断するため、実行中のジョブがある場合は先に停止方法を確認します。

   ```bash
   docker compose config --quiet
   docker compose build jobmanager
   docker compose up -d --force-recreate jobmanager taskmanager
   docker compose exec jobmanager ls -1 /opt/flink/lib
   docker compose exec taskmanager ls -1 /opt/flink/lib
   ```

   `config --quiet` で Compose の設定を検査し、エラーがなければビルドに進みます。両コンテナの `/opt/flink/lib/` に、追加した2つの JAR が表示されることを確認します。`COPY` でファイルが見つからない場合は、ホスト上の配置と `.dockerignore` の除外設定を確認してください。

6. SQL Client を起動し直し、第3節の `SET`、一時テーブル定義、`EXPLAIN` を順にやり直します。

   ```bash
   docker compose exec jobmanager /opt/flink/bin/sql-client.sh embedded
   ```

   再起動前の SQL Client セッションにあった設定と一時テーブルは引き継がれません。`EXPLAIN` が成功したら第5節の読み書き確認に進みます。

## 5. Kafka と Schema Registry で読み書きする

1. `broker` と `schema-registry` が起動していることを確認します。未起動なら、この2サービスを起動します。

   ```bash
   docker compose up -d broker schema-registry
   docker compose ps
   docker compose logs --tail=100 broker schema-registry
   ```

   現在の Compose は Kafka などのポートを全インターフェースに公開する指定です。設計のローカル限定方針に合わせ、起動前に公開ポートを `127.0.0.1` バインドに直してください。Flink UI のポートはすでにこの指定です。

2. 検証専用トピックを作成します。

   ```bash
   docker compose exec broker kafka-topics --bootstrap-server broker:29092 --create --if-not-exists --topic oee.spike.connector --partitions 1 --replication-factor 1
   docker compose exec broker kafka-topics --bootstrap-server broker:29092 --describe --topic oee.spike.connector
   ```

   このスパイクは1パーティションで確認します。設計書の本番用トピックとは分けて扱います。

3. 第3節の SQL Client セッションで1件書き込みます。セッションを終了している場合は、第3節の起動・設定・テーブル定義を再実行します。

   ```sql
   INSERT INTO spike_avro VALUES (1, 'spike-0-4');
   ```

   表示された Job ID を記録し、Flink UI で書き込みジョブが `FINISHED` になることを確認します。ジョブ投入の成功だけで次の判定を済ませないでください。

4. Schema Registry のスキーマ登録を確認します。

   ```bash
   curl -fsS http://127.0.0.1:8081/subjects/oee.spike.connector-value/versions/latest
   ```

   レスポンスの `subject`、`id`、`schema` を記録します。デフォルトの subject 名を使った場合の URL です。

5. SQL Client で読み戻します。

   ```sql
   SET 'sql-client.execution.result-mode' = 'tableau';
   SELECT * FROM spike_avro;
   ```

   `id = 1`、`label = spike-0-4` が表示されれば、Kafka の読み書きと Confluent Avro のシリアライズ・デシリアライズを確認できています。再実行すると同じレコードが複数ある場合があります。

6. `Ctrl+C` でストリーミングの読み取りを止め、Flink UI で読み取りジョブが残っていないか確認します。残っている場合は、今回記録した Job ID と照合してキャンセルします。SQL Client は `QUIT;` で終了します。

## 6. Apache Flink 公式イメージに切り替える

JAR 追加後も Confluent ビルドとの互換性に起因する問題が解消しない場合に実施します。接続先や Schema Registry のエラーは先に第7節で切り分けます。

1. 元のイメージ名、追加 JAR、エラー全文を記録します。
2. Apache Flink 公式イメージの候補は `flink:2.3.0-scala_2.12-java17` です。今回の manifest 確認では `linux/arm64/v8` が含まれていました。切り替え先の Flink 本体のバージョンを確認し、そのバージョンに対応する Kafka SQL コネクタと Confluent Avro SQL JAR を選び直します。第4節の JAR を別の Flink バージョンにそのまま流用しないでください。
3. 公式イメージをベースに JAR を追加し、JobManager、TaskManager、SQL Client のイメージを統一します。非 root ユーザーの UID と JAR の読み取り権限も確認します。
4. Flink の2サービスを再作成し、第2節、第3節、第5節を再実行します。
5. 採用した固定タグと JAR の組み合わせを記録します。公式イメージへの変更は設計書第11章と README に反映し、研究会でも説明します。Red Hat レジストリ以外のイメージを使う例外も README に明記します。

## 7. エラーの切り分け

| 症状 | 確認すること |
|---|---|
| `Could not find any factory for identifier 'kafka'` | Kafka SQL コネクタが SQL Client のクラスパスにあるか。追加後に Client とクラスタを再起動したか |
| `Could not find any factory for identifier 'avro-confluent'` | Confluent Avro SQL JAR があるか。通常の Avro 用 JAR だけを追加していないか |
| `ClassNotFoundException` / `NoClassDefFoundError` | 不足クラス、SQL 用 JAR の選択、JobManager と TaskManager への配布状況 |
| `NoSuchMethodError` / `LinkageError` | 本体と JAR のバージョン不一致、同じ機能の JAR の重複 |
| Kafka への接続失敗 | `broker` の起動状態、`broker:29092`、advertised listener。コンテナ内から `localhost:9092` を使っていないか |
| Schema Registry への接続失敗 | `schema-registry` の起動状態、コンテナ内の URL が `http://schema-registry:8081` か |
| INSERT が失敗する | Flink UI の例外と TaskManager ログ。Kafka と Schema Registry のどちらで失敗したか |
| SELECT で行が出ない | INSERT が `FINISHED` か、トピックが一致するか、`earliest-offset` を指定したか |
| ジョブが待機する | Flink UI の空きスロット。前回の無期限 SELECT が残っていないか |

クラスタ側のエラーは次のコマンドで確認します。

```bash
docker compose logs --tail=200 jobmanager taskmanager
```

## 8. 結果を記録する

以下を作業記録に残し、完了条件を満たした時点で `todo.md` の 0-4 を完了にします。手順書の作成だけではチェックを付けません。

- 使用イメージの固定タグとアーキテクチャ
- Flink のバージョンと実行 UID
- 追加 JAR のバージョン、取得 URL、SHA-256
- source / sink の `EXPLAIN` 結果
- INSERT / SELECT の Job ID と実行結果
- Schema Registry の subject とスキーマ ID
- 読み戻した `id` と `label`
- 標準イメージ、JAR 追加、公式イメージのどれを採用したかと、その理由

構成を変更した場合は [`design.md` 第11章](design.md#11-未検証事項と実装時に確定する事項) に結果を反映します。

## 9. 参照資料

- [`design.md`](design.md) 第8章・第11章
- [`todo.md`](todo.md) Phase 0 の 0-4
- [`compose.yaml`](../compose.yaml)
- [Kafka SQL コネクタの Maven メタデータ](https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/maven-metadata.xml)
- [Confluent Avro SQL JAR 2.3.0](https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/2.3.0/)
