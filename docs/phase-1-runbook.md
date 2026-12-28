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
