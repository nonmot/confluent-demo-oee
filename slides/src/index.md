---
marp: true
theme: my-theme
paginate: true
lang: ja
---

## Kafka + Flink で OEE をリアルタイム可視化
### Confluent 研究会 ― デモの概要と流れ

**OEE**(設備総合効率)= 稼働率 A (Availability) × 性能 P (Performance) × 良品率 Q (Quality)

- **概要**: 1ライン・3設備(加工 → 組立 → 検査・包装)の OEE を Flink SQL で算出し、Grafana で表示
- **見せたいこと**: OEE が下がった原因を、A/P/Q と「失われた時間」に分解して、その場で特定できる
- **比較**: ストリーミング版(1分窓・5秒更新)とバッチ相当版(5分窓)の反応の差

| # | シナリオ | 時間 | 下がる指標 | 原因が分かるパネル |
|---|---|---|---|---|
| 1 | 通常運転 | 約2分 | なし(OEE 80% 台) | ライン OEE |
| 2 | M2 の停止 | 約3分 | Availability | ロス積み上げ、状態タイムライン |
| 3 | M1 の速度低下 | 約3分 | Performance | ロス積み上げ(速度ロス) |
| 4 | M3 の不良急増 | 約3分 | Quality | 不良理由パレート |
| 5 | まとめ | 約2分 | ― | ストリーミング版とバッチ相当版の差 |

---

## アーキテクチャ

<pre class="mermaid">
flowchart LR
  CLI["障害注入<br/>(oee.control)"]
  SIM["Simulator<br/>Python<br/>M1 → M2 → M3"]
  IN["<b>Kafka(入力)</b><br/>oee.machine.heartbeat<br/>oee.machine.state<br/>oee.production<br/>oee.control"]
  FLINK["Flink SQL<br/>HOP 1分 / 5秒<br/>TUMBLE 5分"]
  OUT["<b>Kafka(出力)</b><br/>oee.out.machine.stream<br/>oee.out.machine.coarse<br/>oee.out.line.stream<br/>oee.out.loss"]
  GF["Grafana<br/>Kafka datasource<br/>plugin"]
  SR["Schema Registry"]
  CLI -.-> SIM
  SIM --> IN
  IN --> FLINK
  FLINK --> OUT
  OUT --> GF
  SR -.- IN
  SR -.- FLINK
  classDef sim fill:#eef2ff,stroke:#6366f1,stroke-width:2px,color:#14213d
  classDef kafka fill:#f0fdfa,stroke:#0d9488,stroke-width:2px,color:#14213d
  classDef flink fill:#fffbeb,stroke:#f59e0b,stroke-width:2px,color:#14213d
  classDef graf fill:#fff1f2,stroke:#f43f5e,stroke-width:2px,color:#14213d
  classDef misc fill:#f8fafc,stroke:#64748b,stroke-width:2px,color:#14213d
  class SIM sim
  class IN,OUT kafka
  class FLINK flink
  class GF graf
  class SR,CLI misc
</pre>

<p class="small">入力は Avro + Schema Registry(oee.control のみ JSON)、出力は JSON。すべてローカルの Docker Compose で動作する。</p>

<!-- Put this script at the end of Markdown file. -->
<script type="module">
import mermaid from 'https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.esm.min.mjs';
mermaid.initialize({ startOnLoad: true, flowchart: { nodeSpacing: 30, rankSpacing: 35 } });
</script>
