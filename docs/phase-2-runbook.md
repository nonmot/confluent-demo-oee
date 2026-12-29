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
