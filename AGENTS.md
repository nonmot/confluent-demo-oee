# AGENTS.md

This file provides guidance to agents when working with code in this repository.

## プロジェクトの状態と基本ルール
- 設計段階のデモ(Confluent 研究会向けの Kafka + Flink SQL + Grafana による OEE ダッシュボード)。存在するのは `docs/` と `slides/` のみで、シミュレータ、Compose、Flink SQL、ダッシュボードはまだ書かれていない。
- 実装コードはオーナー本人が書く。明示的に頼まれない限り、シミュレータ/Compose/SQL/ダッシュボードのコードを生成しない。設計書、スライド、レビューは可。
- `docs/design.md` がトピック、計算式、ウィンドウ、シナリオの正本。スライドはこれと整合させる。未確定事項は同書の第11章にある。
- `docs/todo.md` は意図的に未コミット。`.agents/` と `skills-lock.json` も未追跡のままにする。
- ドキュメントとスライドは日本語で書く。
- コミットは小さく、Conventional Commits 風にする(`chore:`、`docs:`、`feat(slides):`)。

## 構成を左右するセキュリティ制約
- 公開イメージは registry.redhat.io を原則とする。Confluent(`cp-*`)と Grafana のイメージは例外として扱い、README に明記する。バージョンは固定し(`latest` は使わない)、ポートは `127.0.0.1` にバインドし、コンテナは非 root で動かす。
- `.gitignore` はファイル書き込みツールで編集できない(無視ルールでブロックされる)。シェルで編集する。

## スライド(`slides/`、Marp + pnpm)
- `slides/` で実行する。`pnpm run preview`(ポートは **8087**。8086 は別プロジェクトの Marp サーバが使用中)と `pnpm run build`(出力は `dist/`、git 管理外。`src/assets` は存在するときだけコピーされる)。
- `.marprc.yaml` で `html: true` を設定している。テーマは `src/theme.css`(`my-theme`)で、独自クラス(`image`、`gallery`、`split`、`columns`、`divider`、`title`、`closing`)がある。Google Fonts をネットワーク経由で読み込む。
- Mermaid は、`src/index.md` の末尾にある CDN の `<script type="module">` で表示時に描画する(ネットワークが必要。バージョンは `@11` で固定されていない)。図は `<pre class="mermaid">` に書き、中に空行を入れない。
- Mermaid は、外部とつながるサブグラフの `direction TB` を無視するため、図が非常に横長で小さくなる。サブグラフの代わりに、Kafka のトピック群を `<br/>` 区切りの複数行ノード1つで表す。
- 日本語の文章では、閉じの `**` が `)` などの記号の直後で、そのあとに文字が続くと `**太字**` が描画されない。太字の範囲は文字で終える(例: `**失われた時間**(秒)`)。
- 1ページ目はほぼ満杯で、1行足すとシナリオ表がページ番号に重なる。編集後はレイアウトを確認する。
- 見た目の確認: `pnpm exec marp src/index.md --theme-set ./src/theme.css --html --images png -o .tmp/s.png` を実行し、`.tmp/s.00N.png` を読む(出力先はワークスペース内にする必要がある)。確認後は `.tmp` を削除する。書き出し中も Mermaid の CDN のためにインターネット接続が必要。

## サブエージェントの呼び出し
タスクに応じてサブエージェントを呼び出してください。呼び出しの際は herdr を使ってください。 `herdr --skill` を実行して skill を読んでから始めてください。
一つのタスクで一つの Tab を開いてください。一つのタスクで複数のサブエージェントを呼び出す場合は Pane を分けてください。タスクが終わったら Tab を閉じてください。
- ドキュメント・文章を書く時: OpenCode (Gemini) に依頼すること
- レビューをさせる時: Codex に依頼すること
