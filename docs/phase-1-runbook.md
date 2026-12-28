# Phase 1 基盤の実施手順

Phase 1 の各タスクの実施手順と確認方法は、このファイルに追記する。進捗は [todo.md](todo.md#phase-1-基盤docker-compose) で管理し、構成は [design.md](design.md) の第2章に従う。コマンドはリポジトリルートで実行する。

## P1-1 Docker Compose の基本構成を整える

対応項目は [`docs/todo.md` の Phase 1「1-1. `compose.yaml` を作成する」](todo.md#phase-1-基盤docker-compose)。

### 1. Docker の接続先と起動対象を確認する

1. `docker context show` と `docker info --format '{{.Architecture}}'` で、操作対象の Docker とアーキテクチャを確認する。Colima を使う場合は `colima status` で起動状態を確認する。
2. `docker compose ps -a` で既存のコンテナを確認する。旧ブローカーがある場合は `docker inspect broker --format '{{json .Mounts}}'` でデータの保存先を控える。新規 KRaft 用には別の名前付きボリュームを用意する。

### 2. Compose の基本構成を設定する

- 基本構成を Kafka（`broker`）、Schema Registry（`schema-registry`）、Flink（`jobmanager` と `taskmanager`）、Grafana（`grafana`）にする。
- ZooKeeper のサービス定義と、ブローカーの ZooKeeper への `depends_on`、`KAFKA_BROKER_ID`、`KAFKA_ZOOKEEPER_CONNECT` を外す。
- ブローカーのイメージを `confluentinc/cp-server:7.5.0` から `confluentinc/cp-kafka:7.5.0` に変更する。旧ブローカーの Metrics Reporter、ライセンス、Balancer 関連の設定を外す。このデモで JMX を使わない場合は `KAFKA_JMX_PORT`、`KAFKA_JMX_HOSTNAME`、`9101` のポート割り当ても外す。
- 基本構成から `connect`、`ksqldb-server`、`ksqldb-cli`、`ksql-datagen`、`rest-proxy` を外す。削除するサービスへの `depends_on` や接続先も整理する。既存の `control-center` 定義は依存先と一緒にいったん基本構成から外し、P1-2 でプロファイル付きの構成にする。最終状態の `docker compose config --services` で基本構成の5サービスを確認する。
- `broker` の `/var/lib/kafka/data` に新しい名前付きボリューム（例 `kafka-kraft-data`）を割り当て、ファイル末尾の `volumes` にも宣言する。旧クラスタのボリュームは保持する。

#### KRaft のクラスタ ID を生成する

Kafka をこの環境で初めて起動する場合も、新しい KRaft クラスタを作る前にクラスタ ID を一度生成する。次の例は `confluentinc/cp-kafka:7.5.0` を使う。別のタグを採用する場合は、`broker` に指定したイメージに合わせる。

```sh
docker run --rm --entrypoint /bin/kafka-storage \
  confluentinc/cp-kafka:7.5.0 random-uuid
```

出力された ID を `compose.yaml` の `broker` の環境変数 `CLUSTER_ID` に設定してから起動する。同じ Kafka データボリュームを使う間は、コンテナを再作成する場合も同じ ID を使う。

#### Kafka と Schema Registry の環境変数を設定する

設定済みの項目は値を照合する。同じクラスタを再起動する場合は設定済みの `CLUSTER_ID` を使う。

| `broker` の環境変数 | 設定値 | 用途 |
| --- | --- | --- |
| `CLUSTER_ID` | 生成した ID | クラスタ全体を識別し、ストレージの初期化に使う |
| `KAFKA_NODE_ID` | `1` | クラスタ内でこのノードを識別する |
| `KAFKA_PROCESS_ROLES` | `broker,controller` | メッセージの読み書きとクラスタメタデータの管理を同じノードが担う |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@broker:29093` | メタデータの合意に参加する唯一のコントローラーを指定する |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | `CONTROLLER` | コントローラー用リスナーを選ぶ |
| `KAFKA_INTER_BROKER_LISTENER_NAME` | `INTERNAL` | ブローカー間通信用リスナーを選ぶ |
| `KAFKA_LISTENER_SECURITY_PROTOCOL_MAP` | `INTERNAL:PLAINTEXT,HOST:PLAINTEXT,CONTROLLER:PLAINTEXT` | デモ用に各リスナーを TLS・SASL なしで動かす |
| `KAFKA_LISTENERS` | `INTERNAL://0.0.0.0:29092,HOST://0.0.0.0:9092,CONTROLLER://0.0.0.0:29093` | コンテナ内で実際に待ち受けるアドレスを指定する |
| `KAFKA_ADVERTISED_LISTENERS` | `INTERNAL://broker:29092,HOST://127.0.0.1:9092` | 初回接続後にクライアントへ返す接続先を指定する |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `1` | `__consumer_offsets` を1レプリカで作る |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `1` | `__transaction_state` を1レプリカで作る |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | `1` | トランザクション状態の書き込みに必要な同期済みレプリカ数を1にする |

| `schema-registry` の環境変数 | 設定値 | 用途 |
| --- | --- | --- |
| `SCHEMA_REGISTRY_HOST_NAME` | `schema-registry` | Compose ネットワーク内のホスト名を指定する |
| `SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS` | `broker:29092` | スキーマ保存先の Kafka に接続する |
| `SCHEMA_REGISTRY_LISTENERS` | `http://0.0.0.0:8081` | コンテナ内で HTTP API を待ち受ける |
| `SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR` | `1` | スキーマを保存する `_schemas` を1レプリカで作る |

[Confluent Platform 7.5 の Docker 設定リファレンス](https://docs.confluent.io/platform/7.5/installation/docker/config-reference.html)

### 3. イメージと公開ポートをそろえる

Flink のビルド前に、`Dockerfile.flink` の `COPY` が参照する2つの JAR を確認する。未取得なら次を実行する。

```sh
mkdir -p spike-jars
curl -fL -o spike-jars/flink-sql-connector-kafka-5.1.0-2.3.jar https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar
curl -fL -o spike-jars/flink-sql-avro-confluent-registry-2.3.0.jar https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-avro-confluent-registry/2.3.0/flink-sql-avro-confluent-registry-2.3.0.jar
```

- Kafka と Schema Registry は固定タグの Confluent 公式イメージを使う。Flink は [Dockerfile.flink](../Dockerfile.flink) で固定したベースからビルドし、JobManager と TaskManager で同じイメージを使う。Grafana は固定タグの公式イメージを使う。タグ省略と `latest` がないことを確認する。
- 公開イメージは `registry.redhat.io` を原則とし、Confluent と Grafana の例外は README に記録する。各コンテナは実行時の UID が 0 以外であることを確認し、UID を指定する場合はデータディレクトリの書き込み権限も確認する。
- ホストに公開するポートは次のとおり。KRaft のコントローラー用など、コンテナ間通信にだけ使うポートは公開しない。

| サービス | ホスト側 | コンテナ側 |
| --- | --- | --- |
| Kafka | `127.0.0.1:9092` | `9092` |
| Schema Registry | `127.0.0.1:8081` | `8081` |
| Flink JobManager | `127.0.0.1:18081` | `8081` |
| Grafana | `127.0.0.1:3000` | `3000` |

### 4. 構成と起動を確認する

1. `docker compose config --quiet` が成功することを確認する。`docker compose config` で展開した全サービスを見て、すべての公開ポートの `host_ip` が `127.0.0.1` で、イメージタグが固定されていることを確認する。
2. `docker compose up -d --build broker schema-registry jobmanager taskmanager grafana` を実行する。`docker compose ps` で対象サービスとポート割り当てを確認する。各サービスで `docker compose exec <サービス名> id -u` を実行し、0 以外が返ることを確認する。
3. 起動後に次のコマンドを実行する。Kafka の一覧取得、Schema Registry の HTTP 応答、Flink の TaskManager 1 台の登録、Grafana のデータベース正常応答を確認する。トピック作成前の一覧は空でもよい。

   ```sh
   docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 --list
   curl -fsS http://127.0.0.1:8081/subjects
   curl -fsS http://127.0.0.1:18081/taskmanagers
   curl -fsS http://127.0.0.1:3000/api/health
   ```

4. ホスト上で `kcat -b 127.0.0.1:9092 -L` を実行し、メタデータに `127.0.0.1:9092` が表示されることを確認する。kcat が手元にない場合は、ホスト側の Kafka CLI で `kafka-topics --bootstrap-server 127.0.0.1:9092 --list` を実行する。失敗時は `docker compose logs --tail=100 <サービス名>` を確認する。Kafka がクラスタ ID の不一致で停止する場合は、設定とボリュームの組み合わせを確認する。接続に失敗する場合は、接続元に対応する advertised listener と公開ポートを確認する。Flink は TaskManager の登録、Grafana はプラグインのダウンロードを確認する。
5. 確認結果がそろったら [todo.md](todo.md) の 1-1 を完了にする。トピックの作成は P1-3、Grafana のプロビジョニングは P1-4、全体の一括起動とヘルスチェックは P1-6 で確認する。

## P1-2 Control Center をオプションで起動する

対応項目は [`docs/todo.md` の Phase 1「1-2. Control Center を追加する。Compose のプロファイルで外せるようにする」](todo.md#phase-1-基盤docker-compose)。

### 1. Compose のサービス定義を戻す

1. [compose.yaml](../compose.yaml) のコメントアウト済みの `control-center` ブロックを戻し、固定タグ `confluentinc/cp-enterprise-control-center:7.5.0` を使う。ルートの `services` 以下に Control Center が1件だけ定義されていることを確認する。
2. `control-center` に `profiles: ["control-center"]` を追加する。プロファイルの指定は Control Center に付け、Kafka と Schema Registry は通常起動の対象にする。
3. `depends_on` には `broker` と `schema-registry` を残す。削除済みの `connect`、`ksqldb-server` を依存先から外し、`CONTROL_CENTER_CONNECT_CONNECT-DEFAULT_CLUSTER`、`CONTROL_CENTER_KSQL_KSQLDB1_URL`、`CONTROL_CENTER_KSQL_KSQLDB1_ADVERTISED_URL` も削除する。
4. `ports` を `"127.0.0.1:9021:9021"` に変更する。`PORT` は `9021` のままにする。
5. 現行の Kafka は Metrics Reporter を持たない `cp-kafka` 構成なので、Control Center は管理モードで起動し、クラスタ・トピックの閲覧に使う。ブローカーのメトリクス表示は管理モードの確認項目から外す。接続と内部トピックの設定を次の値にそろえる。

| 環境変数 | 値 | 用途 |
| --- | --- | --- |
| `CONTROL_CENTER_BOOTSTRAP_SERVERS` | `broker:29092` | Compose ネットワーク上の Kafka に接続する |
| `CONTROL_CENTER_SCHEMA_REGISTRY_URL` | `http://schema-registry:8081` | Schema Registry に接続する |
| `CONTROL_CENTER_MODE_ENABLE` | `management` | 監視機能を無効化して管理機能を提供する |
| `CONTROL_CENTER_REPLICATION_FACTOR` | `1` | Control Center の内部トピックを単一ブローカーに合わせる |
| `CONTROL_CENTER_INTERNAL_TOPICS_PARTITIONS` | `1` | Control Center の内部トピックのパーティション数を指定する |
| `PORT` | `9021` | Web UI の待受ポートを指定する |

旧ブロックにある `CONTROL_CENTER_MONITORING_INTERCEPTOR_TOPIC_PARTITIONS` と `CONFLUENT_METRICS_TOPIC_REPLICATION` は、監視用トピックの設定なので管理モードでは外す。P1-1 のイメージ例外の記録に Control Center の採用タグを含め、起動後の UID が 0 以外であることを確認する。

[Confluent Platform 7.5 の Control Center 設定リファレンス](https://docs.confluent.io/platform/7.5/control-center/installation/configuration.html)

### 2. プロファイルなし・ありの設定を比較する

`COMPOSE_PROFILES` がシェルや `.env` で設定されている場合は、この確認中は空にする。

```sh
COMPOSE_PROFILES= docker compose config --quiet
COMPOSE_PROFILES= docker compose config --services
docker compose --profile control-center config --quiet
docker compose --profile control-center config --services
docker compose --profile control-center config
```

1. プロファイルなしでは、P1-1 の5サービスだけが表示されることを確認する。
2. プロファイルありでは、上記5サービスに `control-center` が加わることを確認する。展開結果で Control Center の公開ポートの `host_ip` が `127.0.0.1` になっていることも確認する。

[Docker Compose のプロファイルの使い方](https://docs.docker.com/compose/how-tos/profiles/)

### 3. 起動・疎通・停止を確認する

```sh
docker compose --profile control-center up -d control-center
docker compose --profile control-center ps control-center broker schema-registry
docker compose --profile control-center exec -T control-center id -u
docker compose --profile control-center port control-center 9021
curl -fsSL -o /dev/null http://127.0.0.1:9021/
```

1. Control Center が稼働中で、UID が 0 以外、公開先が `127.0.0.1:9021` と表示されることを確認する。初回は起動に時間がかかる場合がある。HTTP 確認が通らない場合は `docker compose --profile control-center logs --tail=100 control-center` を実行し、Kafka への接続やデータディレクトリの書き込み権限を確認する。
2. ブラウザで `http://127.0.0.1:9021/` を開き、Kafka クラスタが表示され、トピック一覧を開けることを確認する。P1-3 の OEE トピックは作成前でもよい。
3. `docker compose --profile control-center stop control-center` で Control Center だけを停止する。`COMPOSE_PROFILES= docker compose up -d` で通常起動し、`docker compose --profile control-center ps -a control-center broker schema-registry jobmanager taskmanager grafana` で、基本5サービスが稼働し Control Center は停止したままであることを確認する。プロファイルを外した起動だけでは、すでに動いている Control Center は停止しない。
4. 両方の起動パターンと UI の確認が通ったら、`docs/todo.md` の 1-2 にチェックを入れる。

### Schema Registry が `_schemas` の保持ポリシーで停止する場合

`docker compose logs --tail=100 schema-registry` に `Expected cleanup.policy to be 'compact' but it is delete` が出る場合は、既存の `_schemas` の設定を変更する。`_schemas` は登録済みスキーマを保存する内部トピックなので、トピックや Kafka ボリュームは削除せずに復旧する。

1. Kafka が稼働中であることと、対象トピックが存在することを確認する。

   ```sh
   docker compose ps broker
   docker compose exec -T broker kafka-topics \
     --bootstrap-server broker:29092 --describe --topic _schemas
   ```

   `_schemas` が存在しない場合は変更コマンドを実行せず、Schema Registry を起動してログを取り直す。Schema Registry は初回起動時に内部トピックを作成する。

2. `_schemas` に `cleanup.policy=compact` を設定する。直後の参照コマンドで `cleanup.policy=compact` が表示されることを確認する。

   ```sh
   docker compose exec -T broker kafka-configs \
     --bootstrap-server broker:29092 \
     --entity-type topics --entity-name _schemas \
     --alter --add-config cleanup.policy=compact

   docker compose exec -T broker kafka-configs \
     --bootstrap-server broker:29092 \
     --entity-type topics --entity-name _schemas --describe
   ```

3. Schema Registry を起動し、API の応答を確認する。

   ```sh
   docker compose up -d schema-registry
   docker compose ps -a schema-registry
   curl -fsS http://127.0.0.1:8081/subjects
   ```

   起動直後に接続できない場合は、`docker compose logs --tail=100 schema-registry` を確認して再試行する。コンテナが稼働中で `/subjects` が JSON 配列を返せば復旧。未登録なら `[]` でよい。

4. Control Center が停止中なら `docker compose --profile control-center up -d control-center` で起動する。ブラウザで `http://127.0.0.1:9021/` を開き、Kafka クラスタを選んでトピック一覧が開くことを確認する。OEE トピックは P1-3 の作成前でもよい。最後に前節の手順3で通常起動も確認する。

[Confluent の Kafka トピック操作](https://docs.confluent.io/kafka/operations-tools/topic-operations.html) · [Confluent Platform 7.5 の保持ポリシー設定](https://docs.confluent.io/platform/7.5/installation/configuration/topic-configs.html#cleanup-policy)

## P1-3 Kafka トピック作成スクリプトを用意する

対応項目は [`docs/todo.md` の Phase 1「1-3. トピック作成スクリプトを用意する」](todo.md#phase-1-基盤docker-compose)。

### 1. Kafka を起動して接続先を確認する

```sh
docker compose up -d broker
docker compose ps broker
docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 --list
```

一覧を取得できたら次へ進む。接続できない場合は `docker compose logs --tail=100 broker` でブローカーの起動状況を確認する。スクリプトもコンテナ内の CLI を使い、`broker:29092` に接続する。

### 2. 設計書の9トピックをスクリプトに定義する

1. リポジトリルートで `mkdir -p scripts` を実行し、`scripts/create-topics.sh` を作る。このパスは実施例。
2. スクリプトの冒頭で実行シェルを宣言し、作成コマンドが失敗したら非ゼロで終了するようにする。リポジトリルートから実行する前提で、手順1と同じ接続先を使う。
3. 次の9件を定義する。すべてパーティション数は `3`、レプリカ数は `1`。設備マスタだけ `cleanup.policy=compact` を指定し、ほかの8件には個別の保持ポリシーを追加しない。メッセージ形式と用途は [設計書の第4章](design.md#4-kafka-トピック設計) に従う。

| トピック | 用途 | 個別設定 |
| --- | --- | --- |
| `oee.machine.state` | 設備の状態遷移 | |
| `oee.machine.heartbeat` | 設備の1秒ごとの現在状態 | |
| `oee.production` | 生産実績 | |
| `oee.control` | 障害注入コマンド | |
| `oee.master.machine` | 設備マスタ | `cleanup.policy=compact` |
| `oee.out.machine.stream` | 設備別 OEE のストリーミング集計 | |
| `oee.out.machine.coarse` | 設備別 OEE のバッチ相当集計 | |
| `oee.out.line.stream` | ライン OEE のストリーミング集計 | |
| `oee.out.loss` | ロス分解 | |

4. 各トピックの作成に `--create --if-not-exists --partitions 3 --replication-factor 1` を使う。次は通常トピック1件と設備マスタ1件の例。同じ引数で残りのトピックも定義する。

   ```sh
   docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 \
     --create --if-not-exists --topic oee.machine.state \
     --partitions 3 --replication-factor 1

   docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 \
     --create --if-not-exists --topic oee.master.machine \
     --partitions 3 --replication-factor 1 --config cleanup.policy=compact
   ```

### 3. 実行して件数・設定・再実行を確認する

スクリプトを Bash で書いた場合は、次のコマンドで構文を確認し、トピックを作成する。

```sh
bash -n scripts/create-topics.sh
bash scripts/create-topics.sh
docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 \
  --describe --topic 'oee\..*'
docker compose exec -T broker kafka-configs --bootstrap-server broker:29092 \
  --entity-type topics --entity-name oee.master.machine --describe
```

1. トピックの要約行を表と照合し、9件すべてで `PartitionCount: 3` と `ReplicationFactor: 1` を確認する。内部トピックやスパイク用トピックがある場合は、それらと区別する。
2. `oee.master.machine` の設定に `cleanup.policy=compact` が表示されることを確認する。
3. 作成スクリプトをもう一度実行し、正常終了して9件の設定を維持していることを確認する。`--if-not-exists` は既存トピックの設定を更新しないため、初回から存在したトピックも確認する。
4. Control Center を起動している場合は、クラスタのトピック一覧でも9件を確認できる。作成の合否は CLI の件数と設定で判定する。

### 4. 既存トピックの設定が異なる場合

- 設備マスタの保持ポリシーだけが異なる場合は、次のコマンドで既存トピックの設定を変更し、手順3の参照コマンドで再確認する。

  ```sh
  docker compose exec -T broker kafka-configs --bootstrap-server broker:29092 \
    --entity-type topics --entity-name oee.master.machine \
    --alter --add-config cleanup.policy=compact
  ```

- パーティション数やレプリカ数が異なる場合は、そのトピックにデータがあるか確認してから変更方法を決める。作成スクリプトから既存トピックを削除・再作成するとデータも失われるため、その処理は組み込まない。
- 9件の作成、設定照合、再実行が通ったら、スクリプトをバージョン管理の対象に加え、`docs/todo.md` の 1-3 にチェックを入れる。Avro スキーマの定義・登録は P2-2 で行う。

[Confluent の Kafka トピック操作](https://docs.confluent.io/kafka/operations-tools/topic-operations.html)

## P1-4 Grafana の初期設定をプロビジョニングする

対応項目は [`docs/todo.md` の Phase 1「1-4. Grafana のプロビジョニングを用意する」](todo.md#phase-1-基盤docker-compose)。

### 1. プラグインと Kafka 接続を確認する

1. `compose.yaml` の Grafana に `GF_PLUGINS_PREINSTALL_SYNC: "hamedkarbasi93-kafka-datasource@1.10.0"` があることを確認する。初回起動時はプラグインの取得にネットワーク接続が必要。ログにプラグイン登録エラーがないことを確認する。
2. 次のコマンドで Grafana と Kafka を起動する。Grafana の API が正常応答したら `http://127.0.0.1:3000/` にログインする。

   ```sh
   docker compose up -d broker grafana
   docker compose logs --tail=100 grafana
   curl -fsS http://127.0.0.1:3000/api/health
   ```

### 2. Kafka データソースの設定をファイル化する

1. Grafana の **Connections → Data sources** で Kafka データソースを作成する。既にスパイクで作成したものがあれば、その設定を確認して使ってよい。**Bootstrap Servers** は `broker:29092`、認証なし、TLS 無効で **Save & test** を実行する。
2. 設定画面の URL の末尾からデータソースの UID を控える。プラグイン固有の設定キーは、保存済みデータソースを API で取得して確認する。次の例では `<UID>` を置き換える。`curl` のプロンプトに Grafana の現在の管理者パスワードを入力する。

   ```sh
   curl -fsS -u admin 'http://127.0.0.1:3000/api/datasources/uid/<UID>' |
     jq '{name, uid, type, access, url, jsonData}'
   ```

3. `mkdir -p grafana/provisioning/datasources grafana/provisioning/dashboards grafana/dashboards` を実行する。以下のパスは実施例。
4. `grafana/provisioning/datasources/kafka.yaml` を作成する。トップレベルの `apiVersion` を `1` にし、`datasources` の1件目に取得した `name`、`uid`、`type`、`access`、`jsonData` と、使用されていれば `url` を写す。タイプは `hamedkarbasi93-kafka-datasource`。サーバーアドレスが `broker:29092` になっていることと、認証情報がファイルに含まれていないことを確認する。同じ Grafana 上で UI 作成分を引き継ぐなら、名前と UID をそろえる。

### 3. ダッシュボードの読み込み先を設定する

1. `grafana/provisioning/dashboards/oee.yaml` を作成する。トップレベルの `apiVersion` を `1` にし、`providers` に1件追加する。プロバイダーの `name` は `oee`、`orgId` は `1`、`type` は `file`、`allowUiUpdates` は `false`、`disableDeletion` は `true`、`updateIntervalSeconds` は `30`、`options.path` は `/var/lib/grafana/dashboards` にする。
2. Grafana の UI で動作確認用ダッシュボードを作り、Classic 形式の JSON として `grafana/dashboards/oee.json` に保存する。既存ダッシュボードとの衝突を避けるため、JSON の数値 `id` は外し、固有の `uid` を設定する。Kafka パネルを使う場合は、データソースの参照先 UID を手順2と一致させる。完成版の OEE パネルは Phase 4 で作る。
3. `compose.yaml` の `grafana` の `volumes` に、下表の読み取り専用マウントを追加する。既存の `grafana-data:/var/lib/grafana` は残す。

| ホスト側 | コンテナ側 | モード |
| --- | --- | --- |
| `./grafana/provisioning` | `/etc/grafana/provisioning` | `ro` |
| `./grafana/dashboards` | `/var/lib/grafana/dashboards` | `ro` |

[Grafana のプロビジョニング仕様](https://grafana.com/docs/grafana/latest/administration/provisioning/)

### 4. コンテナを再作成して確認する

```sh
docker compose config --quiet
docker compose up -d --force-recreate grafana
docker compose logs --tail=100 grafana
curl -fsS http://127.0.0.1:3000/api/health
```

1. プラグインの登録、データソースの読み込み、ダッシュボードの読み込みにエラーがないことをログで確認する。ファイルが見つからない場合はマウント先とプロバイダーの `options.path` を照合し、権限エラーの場合は Grafana の UID `472` でファイルが読めるか確認する。
2. UI で Kafka データソースを開いて接続を確認し、**Dashboards** でファイルから読み込んだダッシュボードを開く。UI で作った元のダッシュボードと区別できるよう、プロビジョニング対象の UID で開き、管理状態を確認する。データ表示まで確認する場合は [スパイク0-5の手順](spike-0-5-grafana-kafka.md) の検証専用トピックを使う。
3. 固定バージョンのプラグイン、データソース、ダッシュボードが Compose から読み込まれることを確認し、`docs/todo.md` の 1-4 にチェックを入れる。

## P1-5 Git の除外設定を確認する

対応項目は [`docs/todo.md` の Phase 1「1-5. `.gitignore` を作成する」](todo.md#phase-1-基盤docker-compose)。

1. リポジトリルートの `.gitignore` を確認する。現行ファイルには `.env`、`.env.*`、`node_modules/`、`slides/dist/`、`.DS_Store`、`spike-jars/` が登録済み。追加で除外するローカルファイルがある場合は、シェルからエディタを開いて追記する。
2. 次のコマンドで、対象ファイルにマッチする除外ルールと、すでに追跡されているファイルの有無を確認する。サンプルパスのファイルは作成しなくてよい。

   ```sh
   git check-ignore -v -- .env .env.local slides/dist/index.html \
     slides/node_modules/.dummy .DS_Store spike-jars/test.jar
   git ls-files -- '.env' '.env.*' 'slides/dist/' 'spike-jars/'
   git status --short
   ```

   各サンプルパスに想定した除外ルールが表示されることを確認する。`git ls-files` に手元専用のファイルが出る場合は、除外ルールを追加しても追跡が続くため、対象ファイルを確認してから `git rm --cached -- <ファイル>` でインデックスから外す。
3. `compose.yaml`、`Dockerfile.flink`、`scripts/create-topics.sh`、`grafana/` のプロビジョニングファイルとダッシュボードが追跡対象であることを確認する。将来 `.env.example` を共有する場合は、秘密の値を含めず、`.env.*` の後ろに `!.env.example` を追加する。
4. 必要なファイルが除外され、ローカル専用ファイルが追跡されていないことを確認したら、`docs/todo.md` の 1-5 にチェックを入れる。

## P1-6 Docker Compose の一括起動を確認する

対応項目は [`docs/todo.md` の Phase 1「1-6. `docker compose up` で全体が起動することを確認する」](todo.md#phase-1-基盤docker-compose)。

### 1. 起動の前提を確認する

1. `docker context show`、`docker info`、`docker compose version` で接続先と利用可能な Compose を確認する。Colima が停止していれば `colima start` を実行する。
2. Flink イメージのビルドに必要な JAR を P1-1 の手順に沿って `spike-jars/` に用意する。Grafana のプラグインが初回取得できることを確認する。
3. 前の検証で Control Center が起動したままなら `docker compose --profile control-center stop control-center` で停止する。基本5サービスの起動検証では `COMPOSE_PROFILES=` を明示する。

### 2. Compose にヘルスチェックを設定する

#### 各サービスに `healthcheck` を追加する

`compose.yaml` の既存サービス定義に、下の例の `healthcheck` を追加する。配置は、各サービス内の `image` や `environment` と同じ階層。以下の共通設定を6サービスに入れ、`test` は次の例でサービスごとに差し替える。

```yaml
    healthcheck:
      test: ["CMD", "curl", "-fsS", "http://127.0.0.1:8081/subjects"]
      interval: 10s
      timeout: 5s
      retries: 12
      start_period: 30s
```

上の `test` は `schema-registry` の例。Docker はコマンドをコンテナ内で実行し、終了コード `0` を成功と判定する。`interval` は実行間隔、`timeout` は1回の上限、`retries` は連続失敗を許容する回数、`start_period` は起動時に失敗をカウントしない猶予期間。初回の実測に合わせて調整する。

コンテナ内の `127.0.0.1` はそのコンテナ自身を指す。たとえば JobManager の REST API は、手元からは `18081`、ヘルスチェックからは `8081` を使う。Kafka は内部リスナーの `broker:29092` を使う。

**Kafka、Schema Registry、Grafana、Control Center、TaskManager**

下表の配列を、対応するサービスの `healthcheck.test` に設定する。

| サービス | `test` の値 | 成功条件 |
| --- | --- | --- |
| `broker` | `["CMD", "kafka-topics", "--bootstrap-server", "broker:29092", "--list"]` | Kafka がトピック一覧を返す |
| `schema-registry` | `["CMD", "curl", "-fsS", "http://127.0.0.1:8081/subjects"]` | subject 一覧の API が応答する |
| `grafana` | `["CMD", "curl", "-fsS", "http://127.0.0.1:3000/api/health"]` | Grafana のヘルス API が応答する |
| `control-center` | `["CMD", "curl", "-fsSL", "http://127.0.0.1:9021/"]` | リダイレクトを含め、Web UI が応答する |
| `taskmanager` | `["CMD", "pgrep", "-f", "[o]rg.apache.flink.runtime.taskexecutor.TaskManagerRunner"]` | TaskManager プロセスが存在する |

**JobManager**

現行の Flink イメージには `curl` と `wget` がないため、Bash で `/overview` を取得して HTTP ステータスを確認する。JobManager の `healthcheck.test` を次の値にする。

```yaml
      test:
        - CMD
        - bash
        - -c
        - >-
          exec 3<>/dev/tcp/127.0.0.1/8081 &&
          printf 'GET /overview HTTP/1.0\r\n\r\n' >&3 &&
          read -r protocol status rest <&3 &&
          test "$$status" = 200
```

Compose は `$$status` をコンテナ内の Bash に `$status` として渡す。TaskManager のプロセス検査に加え、手順3の `/taskmanagers` でクラスタへの登録を確認する。

#### 依存サービスの準備を待つ

既存の `depends_on` をリスト形式から次の形式に置き換える。これは Schema Registry が Kafka のヘルスチェック成功を待つ例。

```yaml
    depends_on:
      broker:
        condition: service_healthy
```

Grafana も `broker` を待たせる。TaskManager は `jobmanager`、Control Center は `broker` と `schema-registry` をそれぞれ `service_healthy` で待たせる。

両方のプロファイルで構文を確認する。最後のコマンドは、`jq` があれば6サービスに設定されたプローブを一覧表示できる。

```sh
COMPOSE_PROFILES= docker compose config --quiet
docker compose --profile control-center config --quiet
docker compose --profile control-center config --format json |
  jq -r '.services | to_entries[] | [.key, (.value.healthcheck.test // [] | join(" "))] | @tsv'
```

### 3. 基本5サービスを一括で起動して確認する

既存データを使って停止状態から検証する。停止対象はこの Compose プロジェクトのサービス。Kafka と Grafana のボリュームを保持するため、ここでは `stop` を使う。

```sh
COMPOSE_PROFILES= docker compose stop
COMPOSE_PROFILES= docker compose up -d --build --wait --wait-timeout 300
COMPOSE_PROFILES= docker compose ps -a
```

1. `up` が正常終了し、基本5サービスがすべて `healthy` と表示されることを確認する。`--wait` はヘルスチェックのないサービスでは稼働状態だけを判定するため、`ps` の表示も確認する。
2. 次のコマンドで、コンテナ内の Kafka 接続、Schema Registry の応答、Flink の登録状況、Grafana のデータベース状態を確認する。

   ```sh
   docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 --list
   curl -fsS http://127.0.0.1:8081/subjects
   curl -fsS http://127.0.0.1:18081/taskmanagers
   curl -fsS http://127.0.0.1:3000/api/health
   ```

3. Kafka に P1-3 の9トピックがあり、Schema Registry が JSON 配列を返し、Flink に TaskManager が1台登録され、Grafana の `database` が `ok` であることを確認する。Grafana の UI で P1-4 のダッシュボードを開き、Kafka データソースの接続テストも行う。

### 4. プロファイルありの起動と障害時の確認

1. オプション込みの起動を確認する。

   ```sh
   docker compose --profile control-center up -d --wait --wait-timeout 300
   docker compose --profile control-center ps -a
   curl -fsSL -o /dev/null http://127.0.0.1:9021/
   ```

   基本5サービスに加え、Control Center が `healthy` になり、UI で Kafka クラスタとトピック一覧を開けることを確認する。
2. `unhealthy` やタイムアウトが出たら、次のコマンドの `<サービス>` を該当名に置き換え、アプリのログとヘルスチェックの直近の結果を確認する。

   ```sh
   docker compose --profile control-center logs --tail=100 <サービス>
   docker inspect --format '{{json .State.Health}}' \
     "$(docker compose --profile control-center ps -aq <サービス>)"
   ```

   `ps` の `(health: starting)` は起動待ち、`(unhealthy)` はプローブの連続失敗を示す。`Up` の横にヘルス状態が表示されない場合は、展開済み Compose と再作成後のコンテナに `healthcheck` が反映されているか確認する。`.State.Health.Log` の `ExitCode` と `Output` で失敗理由を確認する。

   Control Center が `Exited (137)` の場合は `docker inspect --format '{{.State.OOMKilled}}' control-center` でメモリ不足による停止かを調べる。`true` なら Colima のメモリ割り当てと P1-2 の管理モード設定を確認する。

   `_schemas` の保持ポリシーが原因なら P1-2 の復旧手順を使う。Flink のビルドが失敗する場合は JAR のファイル名とビルドコンテキストを確認する。Grafana が起動しない場合はプラグイン取得とプロビジョニングファイルの読み込みログを確認する。
3. 基本5サービスの一括起動と疎通に加え、プロファイル有効時の Control Center の起動も確認できたら、`docs/todo.md` の 1-6 にチェックを入れる。
