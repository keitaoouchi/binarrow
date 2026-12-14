# binflow ｜ Codexへの引き継ぎ

2026-12-14 ・ 正式実装の開始前 ・ Advanced B 採用済み

このディレクトリは仕様とテスト資産。ターゲットリポジトリに docs/binflow-handoff/ として配置するか、Codexにディレクトリの場所を指定する。api/binflow は型検査専用。製品パッケージと同じ import path に置かない。

## Codexへの最初の依頼文

> この資料の START_HERE.md、IMPLEMENTATION_PLAN.md、DECISIONS.md を読み、対象リポジトリの既存構成、AGENTS.md、未コミット変更を確認した上で、binflowの正式実装を開始してください。最初の作業範囲は B00 と B01。まず同梱の型・契約テストを別環境で再実行し、製品向けの最小ワークスペースを作成してください。次に選択したMySQLクライアントで、イベント長の上限をバッファ拡張前に適用でき、圧縮を展開前に拒否できるかを調べ、対象コードの場所と再現テストを残してください。既存APIで不足する場合は小さいアダプター変更案を比較し、未解決ならライブ経路を未完了と明記してください。テストを通すために受け入れ条件を弱めず、パッケージ公開や外部サービスへの変更は行わないでください。最後に変更ファイル、実行コマンド、結果、未検証事項、次に着手できるIDを報告してください。

## 資料の読み方

| ファイル | 用途 |
|---|---|
| IMPLEMENTATION_PLAN.md | 実装順、依存、受け入れ条件、レビュー単位 |
| DECISIONS.md | 仕様の差分、初版の判断、未確定事項 |
| backlog.csv | 同じタスクをチケット化するための一覧。先行IDはすべてAND条件 |
| api/README.md、api/binflow/*.pyi | 利用者向けの契約と型。binflowは仮称 |
| context/architecture.md | Advanced Bの責務、トランザクション、メモリ制御 |
| validation/Binflow_Test_Strategy_v0.1.md | テストID・ベンチマーク・CIの基準 |
| validation/oracle.py | 実ChangeSetの順序と値を照合するテスト用リーダー |
| context/spike.md、context/competition.md | 実験の条件と企画背景。試作コードは含まない |

## 実装前の確認

展開先のこのディレクトリでCPython 3.12を使用する。以下はLinux / macOS用。製品をビルドせずに実行できる。

```bash
python3.12 -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python api/verify.py
.venv/bin/python -m unittest discover -s validation -v
```

期待値はmypy strict成功、誤用8件の拒否、Arrow検証成功、モデルテスト11件成功。validation/results.txtは以前の単独実行記録。今回の再検証はPREFLIGHT.txtを参照。これらの成功だけで製品タスクを完了扱いにしない。

## 次回以降の依頼文

> backlog.csvと実際の差分・テスト記録を照合し、先行条件を満たす最小の未完了タスクを1件選んで完了してください。最初に落ちるテストを示し、製品コード経由で通してください。受け入れ条件ごとに証拠を残し、未実行のものは区別してください。既存APIの変更が必要になった場合は理由と互換性への影響を記録してください。
