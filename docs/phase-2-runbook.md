# Phase 2 シミュレータの実施手順

Phase 2 の各タスクの実施手順と確認方法は、このファイルに追記する。進捗は [todo.md](todo.md#phase-2-シミュレータpython) で管理し、実行環境とイメージの調達方針は [design.md](design.md) の第2章に従う。コマンドはリポジトリルートで実行する。

## P2-1 シミュレータ用の Dockerfile を作る

対応項目は [Phase 2 の「2-1. シミュレータ用の Dockerfile を作る」](todo.md#phase-2-シミュレータpython)。ここでは Python と Kafka クライアントを含むイメージを単体でビルドし、非 root で実行できることを確認する。Avro スキーマの定義・登録は P2-2 で行う。

### 1. Docker の接続先とベースイメージを確認する

1. `docker context show` と `docker info --format '{{.Architecture}}'` で接続先とアーキテクチャを確認する。設計書の想定は Colima の arm64。Colima を使う場合は `colima status` も確認する。
2. Docker Hub の Ubuntu 公式イメージから、対象アーキテクチャに対応するバージョン付きタグを選ぶ。以下では Ubuntu 24.04 LTS を例にする。同じベースイメージを再取得できるように、pull 時に表示されるダイジェストも控える。

   ```sh
   docker pull docker.io/library/ubuntu:24.04
   ```

[Docker Hub の Ubuntu 公式イメージ](https://hub.docker.com/_/ubuntu/)

### 2. Dockerfile に Python と実行ユーザーを設定する

以下では既存の `Dockerfile.flink` に合わせ、リポジトリ直下の `Dockerfile.simulator` を作業例とする。

1. `FROM` に手順1で確認した固定参照を `docker.io/library/ubuntu:24.04@sha256:…` の形式で指定する。ビルド時に同じレイヤーで APT のパッケージ一覧を更新し、`python3`、`python3-venv`、`ca-certificates` を導入してから `/var/lib/apt/lists/` 配下の一覧を削除する。
2. `python3 -m venv /opt/venv` で仮想環境を作り、`/opt/venv/bin/python -m pip` で採用バージョンを固定した `confluent-kafka` をインストールする。対象の Python と Linux arm64 向けの wheel を選び、ビルド時と実行時の Python をそろえる。
3. 実行時の作業ディレクトリを設定し、最終イメージの `USER` に 0 以外の UID を指定する。作業ディレクトリはその UID で読み取り・移動できるようにし、書き込み権限は実行時に必要なパスに付ける。アプリのファイルをコピーする設定や起動コマンドは、シミュレータの実装時に追加する。

### 3. イメージをビルドして実行を確認する

手順2で作った仮想環境の Python を直接起動する。Ubuntu 24.04 の例で確認する Python のバージョンは 3.12。

```sh
docker build -f Dockerfile.simulator -t oee-simulator:p2-1 .
docker image inspect oee-simulator:p2-1 \
  --format '{{.Os}}/{{.Architecture}} user={{.Config.User}}'
docker run --rm --network none --entrypoint /opt/venv/bin/python \
  oee-simulator:p2-1 -c 'import os, sys, confluent_kafka; print(sys.version); print("UID:", os.getuid()); print("confluent-kafka:", confluent_kafka.__version__); sys.exit(os.getuid() == 0)'
```

1. ビルドが成功し、イメージのアーキテクチャが Docker の接続先と一致することを確認する。Colima の arm64 環境では `linux/arm64` が期待値。
2. 実行コマンドが終了コード 0 で終わり、Python と `confluent-kafka` のバージョンが採用した値と一致し、UID が 0 以外であることを確認する。`--entrypoint` で Python を直接起動しても、Dockerfile の `USER` が適用される。
3. Python パッケージのインストールに失敗した場合は、ビルドログで Python のバージョンと対象アーキテクチャに対応する wheel が取得できたかを確認する。実行時に権限エラーが出た場合は、イメージの `USER` と作業ディレクトリの権限を照合する。
4. ビルドと単体実行の確認が通ったら、[todo.md の 2-1](todo.md#phase-2-シミュレータpython) にチェックを入れる。

## P2-2 Avro スキーマを定義して Schema Registry に登録する

対応項目は [Phase 2 の「2-2. Avro スキーマを定義し、Schema Registry に登録する」](todo.md#phase-2-シミュレータpython)。[設計書の第4章](design.md#4-kafka-トピック設計)と[第5章](design.md#5-イベントスキーマ案) に沿って、3つの入力トピックの値スキーマを定義する。

### 1. Kafka と Schema Registry を確認する

ホスト側に `curl` と `jq` を用意し、Kafka と Schema Registry を起動する。

```sh
docker compose up -d --wait --wait-timeout 300 broker schema-registry
docker compose exec -T broker kafka-topics --bootstrap-server broker:29092 --list
curl -fsS http://127.0.0.1:8081/subjects
```

手順2の3トピックが一覧にあり、Schema Registry が JSON 配列を返すことを確認する。トピックが足りない場合は [P1-3](phase-1-runbook.md#p1-3-kafka-トピック作成スクリプトを用意する) の手順で作成する。登録コマンドはホストから `http://127.0.0.1:8081` に接続する。後続のシミュレータからは Compose ネットワーク上の `http://schema-registry:8081` を使う。

### 2. 3つの値スキーマを作成する

リポジトリ直下の `schemas/` に、次の名前で Avro の record 定義を保存する。値の subject 名は `TopicNameStrategy` の `<topic>-value` にそろえる。メッセージキーは設計書どおり `machine_id` とし、この手順では値の subject を登録する。

| トピック | ファイル | subject |
| --- | --- | --- |
| `oee.machine.heartbeat` | `schemas/heartbeat.avsc` | `oee.machine.heartbeat-value` |
| `oee.machine.state` | `schemas/state.avsc` | `oee.machine.state-value` |
| `oee.production` | `schemas/production.avsc` | `oee.production-value` |

1. record 名は例として `MachineHeartbeat`、`MachineStateTransition`、`Production` とし、namespace を `oee.events` にそろえる。全 record に `line_id` と `machine_id` を `string`、`event_time` を `long` の論理型 `timestamp-millis` として定義する。
2. `heartbeat` には `state` と `reason_code` を追加する。`state` は `RUN`、`STOP`、`SETUP`、`STARVED`、`BLOCKED` をシンボルに持つ Avro enum とする。`reason_code` は `["null", "string"]` でデフォルトを `null` にし、STOP 時に使う。
3. `state` は `heartbeat` と同じフィールドに `prev_state` を加える。同じファイル内で最初に使うフィールドで enum を定義し、もう一方のフィールドはその型名を参照する。各ファイルは単体で登録できるよう、必要な enum 定義をファイル内に持たせる。
4. `production` には `cycle_time_sec` を `double`、`is_good` を `boolean`、`defect_code` を `["null", "string"]` で追加する。`defect_code` のデフォルトは `null` とし、不良時に使う。理由コードを設定する条件は、後続タスクでイベントを生成する側に実装する。

`mkdir -p schemas` を実行し、以下の JSON をそれぞれ見出しのパスに保存する。

#### `schemas/heartbeat.avsc`

```json
{
  "type": "record",
  "name": "MachineHeartbeat",
  "namespace": "oee.events",
  "fields": [
    {"name": "line_id", "type": "string"},
    {"name": "machine_id", "type": "string"},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "state", "type": {"type": "enum", "name": "MachineState", "symbols": ["RUN", "STOP", "SETUP", "STARVED", "BLOCKED"]}},
    {"name": "reason_code", "type": ["null", "string"], "default": null}
  ]
}
```

#### `schemas/state.avsc`

```json
{
  "type": "record",
  "name": "MachineStateTransition",
  "namespace": "oee.events",
  "fields": [
    {"name": "line_id", "type": "string"},
    {"name": "machine_id", "type": "string"},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "state", "type": {"type": "enum", "name": "MachineState", "symbols": ["RUN", "STOP", "SETUP", "STARVED", "BLOCKED"]}},
    {"name": "reason_code", "type": ["null", "string"], "default": null},
    {"name": "prev_state", "type": "MachineState"}
  ]
}
```

#### `schemas/production.avsc`

```json
{
  "type": "record",
  "name": "Production",
  "namespace": "oee.events",
  "fields": [
    {"name": "line_id", "type": "string"},
    {"name": "machine_id", "type": "string"},
    {"name": "event_time", "type": {"type": "long", "logicalType": "timestamp-millis"}},
    {"name": "cycle_time_sec", "type": "double"},
    {"name": "is_good", "type": "boolean"},
    {"name": "defect_code", "type": ["null", "string"], "default": null}
  ]
}
```

### 3. 登録し、同じ定義を引けることを確認する

以下をひとまとまりで実行する。`jq --rawfile` でファイル全体を API が受け取る JSON 文字列に変換し、`POST /subjects/<subject>/versions` で登録する。その後、同じリクエスト本文を使って `POST /subjects/<subject>` で登録済みの定義を照会する。

```sh
(
  set -eu
  registry_url=http://127.0.0.1:8081

  register_schema() {
    subject=$1
    schema_file=$2
    payload=$(jq -n --rawfile schema "$schema_file" '{schemaType: "AVRO", schema: $schema}')

    registration=$(curl -fsS -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --data "$payload" "$registry_url/subjects/$subject/versions")
    schema_id=$(printf '%s\n' "$registration" | jq -e '.id | numbers')

    registered_schema=$(curl -fsS -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --data "$payload" "$registry_url/subjects/$subject")
    printf '%s\n' "$registered_schema" |
      jq -e --arg subject "$subject" --argjson id "$schema_id" \
        'select(.subject == $subject and .id == $id) | {subject, version, id}'
  }

  register_schema oee.machine.heartbeat-value schemas/heartbeat.avsc
  register_schema oee.machine.state-value schemas/state.avsc
  register_schema oee.production-value schemas/production.avsc
)
```

1. 3件すべてで `subject`、`version`、`id` が表示され、コマンドが終了コード 0 で終わることを確認する。初回登録の `version` は各 subject で `1`。同じ定義の再登録では既存の ID とバージョンが返る。
2. 途中で失敗した場合は、表示された HTTP ステータスと該当ファイルを確認する。`422` なら enum の参照名やフィールドの型を確認する。`409` なら該当 subject の `/subjects/<subject>/versions/latest` を取得し、既存定義との差分と互換性を見直す。修正後は同じコマンドを再実行できる。
3. 3つの `.avsc` をバージョン管理の対象に加え、登録と照会が通ったら [todo.md の 2-2](todo.md#phase-2-シミュレータpython) にチェックを入れる。Kafka メッセージの読み戻しは P2-10 で確認する。

[Confluent Platform 7.5 の Schema Registry API](https://docs.confluent.io/platform/7.5/schema-registry/develop/api.html) · [subject の命名規則](https://docs.confluent.io/platform/7.5/schema-registry/fundamentals/serdes-develop/overview.html)

## P2-3 設備 M1〜M3 の状態機械を実装する

1. 設計書の第3章を参照し、M1（加工、理論5秒）、M2（組立、6秒）、M3（検査・包装、5秒）を初期設定に用意する。設備ごとに固有の状態、停止理由、復旧予定時刻、処理中のサイクルを管理する。
2. 通常運転の開始時は `RUN` とし、故障で `STOP`、段取り開始で `SETUP` に遷移させる。復旧または段取り完了後は固有状態を `RUN` に戻す。ライン依存で決まる `STARVED` と `BLOCKED` は P2-4 で反映する。公開する停止理由は `STOP` のときに設定し、復旧時に解除する。
3. 経過時間の判定には単調増加時計、イベントの `event_time` には壁時計を使う。復旧時刻までの待機中も、他設備の処理やハートビートの送信を進められるようにする。
4. 時刻と故障条件を固定し、`RUN → STOP → RUN` と `RUN → SETUP → RUN`、停止理由の解除を設備ごとに確認したら TODO の 2-3 にチェックを入れる。

#### Python の実装例

以下を一時ファイルに保存し、Python で実行する。時刻を引数で渡し、復旧予定時刻の直前と到達時の状態を待機なしで確認する。

```python
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class State(str, Enum):
    RUN = "RUN"
    STOP = "STOP"
    SETUP = "SETUP"


@dataclass
class Machine:
    machine_id: str
    ideal_cycle_sec: float
    state: State = field(default=State.RUN, init=False)
    reason_code: str | None = field(default=None, init=False)
    resume_at: float | None = field(default=None, init=False)

    def stop(self, now: float, duration_sec: float, reason_code: str) -> None:
        if not reason_code:
            raise ValueError("STOP requires a reason code")
        self._pause(State.STOP, now, duration_sec, reason_code)

    def start_setup(self, now: float, duration_sec: float) -> None:
        self._pause(State.SETUP, now, duration_sec, None)

    def _pause(
        self,
        state: State,
        now: float,
        duration_sec: float,
        reason_code: str | None,
    ) -> None:
        if self.state != State.RUN:
            raise ValueError(f"{self.machine_id} is already stopped or in setup")
        if duration_sec <= 0:
            raise ValueError("Duration must be positive")
        self.state = state
        self.reason_code = reason_code
        self.resume_at = now + duration_sec

    def advance(self, now: float) -> None:
        if self.resume_at is not None and now >= self.resume_at:
            self.state = State.RUN
            self.reason_code = None
            self.resume_at = None


if __name__ == "__main__":
    machines = (Machine("M1", 5.0), Machine("M2", 6.0), Machine("M3", 5.0))
    for machine in machines:
        assert machine.state == State.RUN
        machine.stop(now=10.0, duration_sec=5.0, reason_code="TEST_FAULT")
        machine.advance(now=14.9)
        assert (machine.state, machine.reason_code) == (State.STOP, "TEST_FAULT")
        machine.advance(now=15.0)
        assert (machine.state, machine.reason_code) == (State.RUN, None)

        machine.start_setup(now=20.0, duration_sec=3.0)
        machine.advance(now=22.9)
        assert (machine.state, machine.reason_code) == (State.SETUP, None)
        machine.advance(now=23.0)
        assert (machine.state, machine.reason_code) == (State.RUN, None)
        print(f"{machine.machine_id}: STOP と SETUP からの復帰を確認")
```

実運転のループでは、反復ごとに `time.monotonic()` を一度取得して全設備の `advance()` と、その時点で発生した停止・段取りの処理に渡す。この例では `RUN` 中に停止・段取りを開始する。ライン依存は P2-4 で反映し、処理中のサイクルと完了は P2-7 で扱う。

## P2-4 直列ラインの依存を実装する

1. M1 → M2 → M3 をバッファなしでつなぐ。各設備の固有状態を更新してから、同じ時点のスナップショットで設備間の依存を計算し、イベントに出す状態を決める。影響を受けた設備が処理を完了する条件も、この状態と整合させる。
2. 単独停止時は下表の状態になることを確認する。同時停止時は設備自身の `STOP` や `SETUP` を保持し、上流待ちと下流待ちが重なる場合の優先順を決めて確認ケースに加える。

| 停止設備 | M1 | M2 | M3 |
| --- | --- | --- | --- |
| M1 | STOP | STARVED | STARVED |
| M2 | BLOCKED | STOP | STARVED |
| M3 | BLOCKED | BLOCKED | STOP |

3. 停止設備の復旧後、他に制約がなければ3台とも `RUN` に戻ることを確認する。残存する停止の影響、処理中の品目を再開または再処理する際の二重計上も確認し、TODO の 2-4 にチェックを入れる。

#### 実装例

この例は `simulator/line.py` に置く。設備自身の状態を優先し、上流待ちと下流待ちが重なる設備は `STARVED` とする。返り値は設備 ID から公開状態への対応表。

```python
from __future__ import annotations

from simulator.machine import Machine, State


def line_states(
    machines: tuple[Machine, ...],
    forced_stops: set[str] | None = None,
) -> dict[str, str]:
    forced_stops = forced_stops or set()
    intrinsic = [
        State.STOP.value if machine.machine_id in forced_stops else machine.state.value
        for machine in machines
    ]
    unavailable = [state != State.RUN.value for state in intrinsic]
    states = {}
    for index, machine in enumerate(machines):
        state = intrinsic[index]
        if state == State.RUN.value:
            if any(unavailable[:index]):
                state = "STARVED"
            elif any(unavailable[index + 1:]):
                state = "BLOCKED"
        states[machine.machine_id] = state
    return states
```

呼び出し側は M1、M2、M3 の順に渡す。各反復で3台の `advance(now)` を先に実行し、その後に `line_states(machines)` を1回呼ぶ。例えば M2 だけを停止した結果は `{"M1": "BLOCKED", "M2": "STOP", "M3": "STARVED"}`。P2-9 では強制停止中の設備 ID も渡す。

## P2-5 1秒ハートビートを出力する

1. P2-1 のイメージにアプリの起動設定と P2-2 のスキーマを組み込む。Python クライアントで Avro シリアライザーを使えるよう、採用した `confluent-kafka` の Avro 用依存も追加する。Compose 内では Kafka に `broker:29092`、Schema Registry に `http://schema-registry:8081` で接続する。
2. 実時間で1秒ごとに、3台それぞれの状態を `oee.machine.heartbeat` に送る。キーは UTF-8 の `machine_id`、値は `heartbeat.avsc` を使い、Schema Registry 対応の Avro 形式でシリアライズする。状態が変わらない秒も送る。配信結果を処理し、送信エラーをログで確認できるようにする。
3. P2-10 の読み戻し方法で、各設備が約1秒間隔で1件ずつ届き、`event_time`、状態、停止理由が設計どおりであることを確認する。STOP 中も送信が続くことを確認して TODO の 2-5 にチェックを入れる。

#### 実装例

次の共通送信処理を `simulator/events.py` に置く例。イメージには `confluent-kafka[avro]==2.16.2` を入れ、同じ作業ディレクトリから `simulator/` と `schemas/` を読めるようにする。起動モジュールを追加したら、リポジトリルート相当の作業ディレクトリから `python -m simulator.main` で起動する。

```python
import logging
from collections.abc import Mapping
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

from .machine import Machine

HEARTBEAT = "oee.machine.heartbeat"
STATE = "oee.machine.state"
PRODUCTION = "oee.production"
SCHEMAS: dict[str, str] = {
    HEARTBEAT: "heartbeat.avsc",
    STATE: "state.avsc",
    PRODUCTION: "production.avsc",
}


class HeartbeatEvent(TypedDict):
    line_id: str
    machine_id: str
    event_time: datetime
    state: str
    reason_code: str | None


class EventPublisher:
    def __init__(self, bootstrap_servers: str, registry_url: str) -> None:
        self.producer: Producer = Producer({"bootstrap.servers": bootstrap_servers})
        registry = SchemaRegistryClient({"url": registry_url})
        self.serializers: dict[str, AvroSerializer] = {
            topic: AvroSerializer(
                registry,
                (Path("schemas") / filename).read_text(encoding="utf-8"),
                conf={"auto.register.schemas": False},
            )
            for topic, filename in SCHEMAS.items()
        }

    def send(self, topic: str, event: Mapping[str, object]) -> None:
        machine_id = event["machine_id"]
        if not isinstance(machine_id, str):
            raise TypeError("machine_id must be a string")
        context = SerializationContext(topic, MessageField.VALUE)
        self.producer.produce(
            topic,
            key=machine_id.encode("utf-8"),
            value=self.serializers[topic](event, context),
            on_delivery=report_delivery,
        )


def report_delivery(error: KafkaError | None, message: Message) -> None:
    if error is not None:
        logging.error("Kafka delivery failed for %s: %s", message.topic(), error)


def heartbeat(
    line_id: str,
    machine: Machine,
    state: str,
    forced_reason: str | None = None,
) -> HeartbeatEvent:
    return {
        "line_id": line_id,
        "machine_id": machine.machine_id,
        "event_time": datetime.now(timezone.utc),
        "state": state,
        "reason_code": (forced_reason or machine.reason_code) if state == "STOP" else None,
    }
```

##### `simulator/main.py` の起動例

P2-3 の `machine.py`、P2-4 の `line.py`、上の `events.py` と同じディレクトリに置く。`time.monotonic()` は送信間隔の判定に使う。各反復で設備の状態を更新してからハートビートを送る。1秒以上遅れた場合は、過去分をまとめて送らず次の周期から再開する。

```python
import logging
import os
import time

from .events import HEARTBEAT, EventPublisher, HeartbeatEvent, heartbeat
from .line import line_states
from .machine import Machine


def main() -> None:
    line_id: str = "L1"
    machines: tuple[Machine, ...] = (Machine("M1", 5.0), Machine("M2", 6.0), Machine("M3", 5.0))
    publisher: EventPublisher = EventPublisher(
        os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        os.environ.get("SCHEMA_REGISTRY_URL", "http://127.0.0.1:8081"),
    )
    next_heartbeat: float = time.monotonic()

    try:
        while True:
            now: float = time.monotonic()
            for machine in machines:
                machine.advance(now)
            states: dict[str, str] = line_states(machines)

            if now >= next_heartbeat:
                for machine in machines:
                    event: HeartbeatEvent = heartbeat(line_id, machine, states[machine.machine_id])
                    publisher.send(HEARTBEAT, event)
                next_heartbeat += int(now - next_heartbeat) + 1

            publisher.producer.poll(0)
            time.sleep(0.05)
    except KeyboardInterrupt:
        logging.info("Stopping simulator")
    finally:
        remaining: int = publisher.producer.flush(5)
        if remaining:
            logging.error("%d Kafka messages were not delivered", remaining)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
```

P2-2 のスキーマ登録を済ませ、ホストの Python 環境に Avro 用依存を入れたら、リポジトリルートから `python3 -m simulator.main` で起動する。既定値はホスト用の接続先。Compose ネットワーク内では `KAFKA_BOOTSTRAP_SERVERS=broker:29092` と `SCHEMA_REGISTRY_URL=http://schema-registry:8081` を環境変数で渡す。ホストで Ctrl+C を押すと、送信キューに残ったメッセージの配信を最大5秒待って終了する。

[Confluent Python API](https://docs.confluent.io/platform/current/clients/confluent-kafka-python/html/index.html)

##### コンテナをビルドして動作を確認する

1. `Dockerfile.simulator` の pip インストール行で、パッケージ指定を Avro 用の追加依存込みに変更する。Ubuntu の固定参照と `CONFLUENT_KAFKA_VERSION` のビルド引数を使う。

   ```dockerfile
   RUN test -n "$CONFLUENT_KAFKA_VERSION" \
     && python3 -m venv /opt/venv \
     && /opt/venv/bin/python -m pip install --no-cache-dir --only-binary=:all: \
       "confluent-kafka[avro]==${CONFLUENT_KAFKA_VERSION}"
   ```

2. Dockerfile の `WORKDIR` から末尾の `CMD` までを次の内容に置き換える。ビルドコンテキストはリポジトリルート。ファイルを `/app` 以下の元と同じ相対パスに配置するため、`python -m simulator.main` と `Path("schemas")` がどちらも解決できる。

   ```dockerfile
   WORKDIR /app
   COPY simulator/*.py /app/simulator/
   COPY schemas/*.avsc /app/schemas/

   USER 10001:10001
   CMD ["python", "-m", "simulator.main"]
   ```

3. イメージをビルドし、Kafka と Schema Registry を立ち上げる。初回やスキーマ変更後は P2-2 に従って3件を登録・照会する。既存の `scripts/register-schemas.sh` を使う場合はリポジトリルートから実行する。

   ```sh
   docker build -f Dockerfile.simulator \
     --build-arg CONFLUENT_KAFKA_VERSION=2.16.2 \
     -t oee-simulator:p2-5 .
   docker compose up -d --wait --wait-timeout 300 broker schema-registry
   bash scripts/register-schemas.sh
   ```

4. 別ターミナルでハートビートの読み戻しを開始し、その後で手順5のシミュレータを起動する。直近の出力を確認するため、手順5の前にコンシューマーの起動を待つ。

   ```sh
   docker compose exec -T schema-registry kafka-avro-console-consumer \
     --bootstrap-server broker:29092 --topic oee.machine.heartbeat \
     --property schema.registry.url=http://schema-registry:8081 \
     --property print.key=true \
     --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer
   ```

5. 稼働中の `broker` のラベルから Compose プロジェクト名を取得し、そのデフォルトネットワークでイメージを起動する。現行の `compose.yaml` は既定ネットワークを使用している。シミュレータへの受信ポートの公開は不要。

   ```sh
   (
     set -eu
     broker_id=$(docker compose ps -q broker)
     test -n "$broker_id"
     project=$(docker inspect --format '{{index .Config.Labels "com.docker.compose.project"}}' "$broker_id")
     test -n "$project"
     docker run --rm -it --network "${project}_default" \
       -e KAFKA_BOOTSTRAP_SERVERS=broker:29092 \
       -e SCHEMA_REGISTRY_URL=http://schema-registry:8081 \
       oee-simulator:p2-5
   )
   ```

6. 読み戻したイベントで、M1〜M3 各設備のキーと `machine_id` が一致し、各設備の `event_time` が約1秒ずつ進むことを確認する。検証を終えたらシミュレータとコンシューマーをそれぞれ Ctrl+C で停止する。停止中にも送信が続くことは、P2-5 の停止ケースまたは P2-9 の障害注入で確認する。

## P2-6 状態遷移イベントを出力する

1. P2-4 で確定した状態を直前の状態と比較し、変化した設備だけを `oee.machine.state` に送る。キーは `machine_id`、値は `state.avsc` を使い、`prev_state` に遷移前、`state` に遷移後の状態を入れる。起動直後は初期状態を比較の基準にする。
2. M2 を停止・復旧させ、M2 本体に加えて M1 と M3 の派生状態もそれぞれ1回ずつ通知されることを確認する。同じ状態が続く間は遷移イベントが増えず、ハートビートは継続することを確認して TODO の 2-6 にチェックを入れる。

#### 実装例

起動時に `previous_states = line_states(machines)` を設定する。以下をハートビートの周期に関係なく各反復で呼ぶ。P2-9 を組み込む際は、強制停止中の理由も `heartbeat()` に渡す。

```python
def publish_transitions(publisher, line_id, machines, states, previous_states):
    for machine in machines:
        machine_id = machine.machine_id
        previous = previous_states[machine_id]
        current = states[machine_id]
        if current == previous:
            continue
        event: dict[str, object] = {
            **heartbeat(line_id, machine, current),
            "prev_state": previous,
        }
        publisher.send(STATE, event)
        previous_states[machine_id] = current
```

M2 を停止・復旧させたとき、停止側と復旧側でそれぞれ3件が出る。状態を変えずにもう一度呼んでも件数は増えない。
