# MySQL CDC → Apache Arrow　アーキテクチャ設計書

**RFC 001 ｜ 2026-12-14 ｜ v0.2 ｜ Advanced B 採用**  
対象は Python プロセスに組み込む Rust 製 CDC ライブラリ。名称は未決定。以下では仮称 binflow を使う。対象リリースは最初の技術プレビュー。API・上限値は提案であり、実装済みの仕様ではない。

## 1. 採用した設計方針

1. **配信単位を ChangeSet にする。** 完了したトランザクションを1件以上含み、途中では分割しない。多数の小さなコミットを1回でPythonに渡す。
2. **データをテーブル別に、処理順を別のArrow配列に保存する。** 同じテーブルが何度登場しても、行ごとのPythonオブジェクトを作らずに元の順序を復元できる。
3. **コアが再開候補を発行し、利用者または任意のPipelineが保存する。** 下流の永続化が成功してから位置を進める。保存済み位置からの再開と必要なログの保持を前提にat-least-onceを目指す。
4. **最初は同期pull型の単一コンシューマー。** Pythonが次を要求するまで次のChangeSetを作らない。明示的な無制限キューを設けない。
5. **高速化は行デコードに集中する。** mysql_asyncの接続機能、mysql_commonのイベント解析、arrow-rsのBuilderを活用する。行APIは主に差分テストに使う。

### 根拠

実DBの8.4.13で32,768行を一括取得した探索では、Rustの行API経由25.15 ms、直接変換1.86 ms。2 KB級BLOBでは15.33 msと7.04 ms。対応型と行数が既知の試作であり、本設計の性能保証ではない。特に今回加える順序インデックス・メモリ制限・エラー処理を含めて再測定する。

## 2. Advanced B の公開APIと責務

ライブラリの中心は単独で使えるEmbedded CDC Engine。PythonのPipelineは同じ公開APIを使う薄いオプションとする。インストール時に外部の状態管理サービスやクラウドSDKを要求しない。

| 利用方法 | 利用者が用意するもの | ライブラリが担うもの |
|---|---|---|
| Pipeline | 接続、購読、初回位置、出力先と保存先の選択 | 読み出し、Sink呼び出し、成功後の位置保存、エラー時の停止 |
| ChangeSetイテレーター | 出力と位置保存の処理、必要なら共通のDBトランザクション | コミット済み変更、順序、スキーマ、再開候補 |
| 低レベルReader（将来） | トランザクション、バッチ、再開、出力 | 個別イベントの公開。初版では内部API |

### 2.1 ローカルで使うPipeline

```python
import binflow
from binflow.checkpoint import SQLiteStore
from binflow.sinks import ParquetSink

pipeline = binflow.Pipeline(
    source=binflow.MySQL(dsn=dsn, server_id=431),
    subscription=binflow.Subscription(tables={"shop.orders": ["id", "status"]}),
    initial_start=binflow.FilePosition("bin.000042", 4),
    sink=ParquetSink("./orders"),
    checkpoint=SQLiteStore("./state.db", key="orders-v1"),
)
pipeline.run()
```

起動時に一度loadする。未保存を示すNoneの場合だけinitial_startを使う。破損・アクセス失敗・購読不一致・ログ消失を未保存扱いしない。購読ごとに保存キーと出力先を分け、単一ライターで実行する。

### 2.2 既存バックエンドの接続

```python
from typing import Protocol
from binflow import ChangeSet

class CheckpointStore(Protocol):
    def load(self) -> bytes | None: ...
    def save(self, checkpoint: bytes) -> None: ...

class Sink(Protocol):
    def write(self, changes: ChangeSet) -> None: ...
```

継承や登録は不要。CheckpointStoreのインスタンスは1購読に対応する。saveは単一のトークンをアトミックに置き換え、同じ値の再保存を許す。Sink.writeはDDLも含めて対象の出力が永続化された後に正常終了する。キューへの投入だけで戻る実装はこの契約を満たさない。空の進捗通知も受け取り、行がなければ出力を省略できる。未対応のDDLは例外で停止する。

### 2.3 Pipelineの状態遷移

各ChangeSetについて、write → save → 次の取得を直列に行う。saveには直前のwriteに渡したChangeSetのnext_checkpointだけを渡す。先読みや並列適用、暗黙のリトライは初版に含めない。

| 障害点 | 動作 | 再開時 |
|---|---|---|
| load失敗 | ソースを開かず例外を返す | 保存先の復旧後に再読込 |
| 読み取り・デコード失敗 | 未配信分を破棄し停止 | 最後の永続位置から再取得 |
| write失敗・結果不明 | saveせず停止 | 部分的な副作用が残る場合がある |
| write成功後、saveの前に停止 | 旧位置のまま | 同じ変更を再送し得る |
| save失敗・結果不明 | 次を取得せず停止 | loadし直し、保存先の確定値を使う |
| save成功 | 次の取得を許可 | 保存した境界の直後から再開 |

例外は呼び出し側へ伝播し、ストリームを閉じる。closeで位置を保存しない。副作用の冪等性、重複排除、複数の出力先の整合性は利用者が決める。出力と位置保存をまとめてコミットする場合は2.5のイテレーターを使う。

### 2.4 同梱アダプターの範囲

- SQLiteStoreを標準例にする。購読キーごとに1レコードをトランザクション更新する。FileStoreは同一ディレクトリ内の一時ファイルとアトミックな置換を使い、対応OSでの永続性を検証してから公開する。
- ParquetSinkはローカルの追記型変更履歴を出力する。試行ごとに独立したディレクトリへデータ、transactions、spansを書き、参照先とスキーマを記したマニフェストを最後に公開する。DDLは専用の記録として残す。読者は公開済みマニフェストだけを対象とする。未完のファイルを拾う単純な再帰globは利用しない。
- マニフェスト公開とSQLite更新は別の操作。再送により公開済みデータが重複し得る。トランザクション識別子と元の行順を出力に保持する。任意の再バッチングで変わるファイル名を重複排除キーに使わない。
- GCS、S3、PostgreSQLなどは外部実装または将来のextras候補。コアからは依存しない。組み込みの分散ロック、専用サービス、汎用分散トランザクションは提供しない。

### 2.5 既存のトランザクションを使う場合

以下は提案API。sinkはアプリケーション側の抽象化。例ではチェックポイントを出力と同じDBトランザクションに含める。

```python
import binflow

source = binflow.MySQL(dsn=dsn, server_id=431)
subscription = binflow.Subscription(
    tables={"shop.orders": ["id", "status"], "shop.items": ["id", "order_id"]},
)
saved = sink.load_checkpoint("orders-v1")
start = saved if saved is not None else binflow.FilePosition("bin.000042", 4)

with source.open(subscription, start=start) as stream:
    for changes in stream:
        with sink.transaction() as tx:
            if changes.ddl is not None:
                tx.handle_ddl(changes.ddl)
            else:
                tx.apply_ordered(changes.batches, changes.spans, changes.transactions)
            tx.save_checkpoint("orders-v1", changes.next_checkpoint)
```

- start は必須。初回はファイル先頭の位置4または本ライブラリが発行したチェックポイントを指定する。任意の行位置や暗黙の最新位置からは開始しない。
- 通常のイテレーション、close、タイムアウトはいずれも自動保存しない。下流失敗時はループを抜け、永続化済みの位置で新しいストリームを開く。未保存の変更を飛ばして後続の位置を保存してはならない。
- 保存先を分ける場合、出力→位置保存の順を守る。間で落ちると再送される。永続的な重複排除キーまたは冪等な適用処理を用意する。位置を先に保存すると欠落が起きる。
- 1つの購読に対する並行ライターの排他は利用者の責務。必要ならリースと世代番号、または前回の位置を条件にした更新を使う。
- 初期スナップショット取得は対象外。既存データとの整合した開始点は呼び出し側が確保する。

## 3. データモデル

| ChangeSetの要素 | 型の案 | 契約 |
|---|---|---|
| batches | tuple[TableBatch, ...] | テーブル・スキーマごとに1個以上のRecordBatch。配列添字がbatch_id |
| transactions | RecordBatch | コミット順。tx_key、first_span、span_countを持つ。購読対象外だけのコミットもspan_count=0で記録 |
| spans | RecordBatch | tx_index、batch_id、offset、length。元の連続する変更を表す。トランザクションやバッチをまたがない |
| ddl | DDLまたはNone | DDL単独のChangeSetに設定。既定DB、元SQLのバイト列、文字コード情報、イベント位置を保持 |
| next_checkpoint | bytes | ChangeSetの末尾まで永続化された場合に使える、不透明な再開トークン |

TableBatchはdatabase、table、schema_id、dataを持つ。dataの列はop:uint8、before:nullable struct、after:nullable struct。opは1=INSERT、2=UPDATE、3=DELETE。INSERTはbefore全体がNULL、DELETEはafter全体がNULL。UPDATEは両方を持つ。struct自体のNULLと、存在するstruct内のSQL NULLを区別する。主キー変更時には旧キーと新キーを両方渡す。投影から主キーを落とす場合は開く時または最初のTableMapでエラーにする。主キーのないテーブルは変更履歴としてのみ扱い、upsert可能とはみなさない。

### 順序の例

T1で注文A1、明細B1、注文A2の順に変更。T2で注文A3を変更。物理バッチはorders=[A1,A2,A3]、items=[B1]。次の4つのspanをたどると順序を復元できる。

| tx_index | batch_id | offset | length | 対象 |
|---:|---:|---:|---:|---|
| 0 | 0 | 0 | 1 | A1 |
| 0 | 1 | 0 | 1 | B1 |
| 0 | 0 | 1 | 1 | A2 |
| 1 | 0 | 2 | 1 | A3 |

transactionsはT1=(first_span 0, count 3)、T2=(3,1)。T1とT2を同じChangeSetに入れた場合、保存候補はT2の末尾だけ。バッチ単位の追記で十分ならspansの走査を省略できる。順序が必要なsinkにはRustでspanを走査しArrow sliceを返す補助APIを検討する。交互更新ではspan数が行数に近づくので、メタデータのメモリも予算に含める。

tx_keyは初版ではソース識別子・ログ世代・ファイル名・トランザクション終端位置から構成する。購読を固定した重複排除には、購読IDとtx_key、当該トランザクション内での出力順を使う。バッチ番号、ChangeSet番号、バッチ内オフセットは再送時に変わり得る。

## 4. Rustの責務と処理順

| 境界 | 入力 → 出力 | 責務 |
|---|---|---|
| Source | 接続情報・位置 → binlogイベント | TLS、レプリケーション、ファイル名、切断検知。ファイル再生とライブ受信に共通のイベント表現を提供 |
| Event validation | 受信データ → 検証済みイベント | サイズ、ヘッダー、CRC、対応イベントの確認。異常時は位置を進めない |
| Transaction tracker | 検証済みイベント → 開始・変更・完了 | GTID関連の前置イベント、BEGIN、XID、DDL、ROTATEを区別。物理位置を管理 |
| Schema / DecodePlan | TableMap・購読定義 → 列別命令 | 型、符号、列名、NULL、文字コード、長さ、投影、Arrow型を事前解決 |
| Arrow builders | 行バイト列・命令 → 配列 | before/afterを直接append。除外列は境界と長さだけ検証してスキップ |
| Assembler | 配列・コミット境界 → ChangeSet | テーブル別バッチ、順序、制限、再開候補を一体で確定 |
| Python | ChangeSet → PyArrow | PyO3でI/O・デコード中にGILを解放。Arrow C Data Interface経由で所有権を移す |

最初はRustのcore、MySQLアダプター、Pythonバインディングの3 crate。coreはPyO3とネットワークに依存しない。Arrowはcoreの主要な出力型とする。テスト用ファイル入力はアダプター内。将来の互換APIのために全行を共通DTOへ変換しない。

### Sourceで最初に検証する制約

探索で確認したmysql_async 0.37.1の公開ストリームは、圧縮イベントを呼び出し側へ返す前に展開処理に入る。mysql_commonのイベント読み出しにも長さに基づく確保と途中切断でpanicし得る経路があった。返却後の検査だけではメモリ制限や破損時の停止を保証できない。

そのため、最初の検証項目はパケット再構成・展開・イベント解析より前に上限を適用できるか。既存APIで足りなければアダプター内に受信部分の小さな変更を隔離し、上流への提案も検討する。実現するまではライブ入力に対する厳密なメモリ保証をうたわない。サーバーの現在設定だけで過去のログを安全と判定しない。

## 5. コミットと再開

| 状態または入力 | 処理 | 配信候補への追加 |
|---|---|---|
| 接続開始・再開 | ソース、購読、ログ世代、ファイル存在を確認。マップを空にする | なし |
| トランザクション開始 | 開始位置を保持。未確定状態に移る | なし |
| TableMap / Rows | マップ更新。未確定のBuilderとspanに追加 | なし |
| XID | 検証後にトランザクションを閉じ、物理終端位置を記録 | 可 |
| 購読対象外だけのXID | 空のトランザクションとして進捗を保持 | 可 |
| 対応する独立DDL | 直前の変更を分離し、DDLを単独配信。マップを破棄 | DDLの終端まで |
| ROTATE | ファイルを切り替え、マップを破棄。接続直後の疑似ROTATEは保存候補にしない | 単独では不可 |
| 切断、破損、未対応イベント | 未配信のBuilderを破棄し例外で終了 | なし |

- 同じBuilderへ複数トランザクションをappendする。次のトランザクション開始前にソフト上限を調べる。途中で閾値を越えてもXIDまで配信しない。正常なROLLBACKを実際に受けた場合は未確定部分を捨てる。切り戻し不能なら未配信全体を破棄して再開を要求する。
- 明示的なBEGINのない独立DDLは許可リストで判定。判定不能なQuery、XA、非トランザクショナルな書き込みはエラー。DDLは除外テーブルへの影響を安全に判定できないため全件通知する。この設定では購読外のSQLが見えることを利用者に明示し、ログには出さない。
- 再開トークンに形式バージョン、ソースUUID、運用側が指定するログ世代、購読定義のハッシュ、境界種別、ファイル名、次のイベント位置を含める。ログのリセット時は世代の更新が必要。UUIDのみで同一サーバーのログ再作成を検知できるとは限らない。期限切れ、世代違い、購読変更時は停止する。
- 最初の再開方式はfile/position。GTID有効環境でも自動フェイルオーバーは対象外。将来のGTID再開は処理済み集合を使う。圧縮に対応する場合は外側のイベント末尾を保持し、内側のXIDと全データの検証後に確定する。

## 6. リソースとバックプレッシャー

以下は検証開始値。ベンチマーク後に変更できる。しきい値が再送時の行IDに影響してはならない。

| パラメータ | 初期案 | 動作 |
|---|---:|---|
| target_rows | 8,192 | 完了時に到達したら返す |
| target_bytes | 8 MiB | Builderと順序データを含めて判定 |
| target_transactions | 1,024 | 全件フィルタされた場合も進捗を返す |
| linger | 100 ms | 最初の完了からの待ち時間。次のトランザクションを処理中なら完了まで延びる |
| max_event_bytes | 64 MiB | 再構成時に超過するイベントを拒否する目標。受信APIでの実現を要検証 |
| max_builder_bytes | 256 MiB | 未配信の全Builderの確保容量の上限。超過前に停止 |

ハード上限の判定には次の確保量を使う。内部で自動拡張するBuilderは事前の容量検査か制御可能な確保方式が必要。単一トランザクションが大き過ぎる場合はTransactionTooLarge。複数件の合計で超過した場合はBatchBudgetExceededと区別し、直前の永続位置からtarget_transactions=1で再試行できるようにする。勝手にトランザクションを分割しない。ディスク退避は将来の選択肢。

初版はストリームごとに専用Rustワーカー1つを置き、Pythonのnext要求1件につき応答1件。closeで受信待ちをキャンセルし、ワーカーを終了する。待機中の読み取りをタイマーで中断する場合、途中のパケット状態を失わないよう受信処理の状態を保持する。下流が遅く切断された場合は永続位置から再開する。ライブラリ外で保持されたArrow配列、受信バッファ、ランタイム、メモリアロケーターを含むRSSに対する固定上限ではない。

## 7. スキーマと対応範囲

- 初版はMySQL 8.0・8.4のInnoDB、ROW、binlog_row_image=FULL、binlog_row_metadata=FULL、CRC32、非圧縮。探索時のバージョンは8.0.46と8.4.13。全マイナーバージョンの互換性は未保証。
- TableMapから物理レイアウトと論理スキーマを解決。table_idは一時的な参照とし、再利用時には必ず差し替える。schema_idはDB・テーブル・列順・名前・型・符号・精度・文字コード・NULL許可・主キーを正規化したハッシュ。DecodePlanのキーに投影と変換ポリシーも含める。現在のinformation_schemaで過去の値を推測しない。
- 最初の縦断テストはINT UNSIGNED、BLOB、NULL。技術プレビューでは符号付き・なしの整数、バイナリ、utf8mb4のVARCHARを優先し、照合情報から文字列とバイナリを区別できない場合はエラー。未知型のスキップはバイト長を立証できる場合に限る。
- DECIMAL、日時、JSON、ENUM、SET、生成列は型ごとのテスト後に追加する。暗黙のfloat変換、タイムゾーン推測、不正文字の置換は行わない。MINIMAL、PARTIAL_JSON、圧縮は対象外として明示停止する。
- 投影した列が消えたり改名された場合はSchemaMismatch。DDLの直後に処理を止め、DDLを処理済みのトークンを保存する。新しい購読には別IDを付け、明示的な移行APIでそのDDL直後の位置を引き継ぐ。移行APIはDDL境界のトークンだけを受け付け、旧定義と新定義を記録する。互換性のない変更を自動承認しない。

## 8. 観測と検証

通常のメトリクスはイベント数、入力バイト、デコード行数、除外行数、出力バイト、Builderの最大容量、未完了トランザクション時間、最後に配信した位置。利用者の永続化済み位置は自動的には分からない。例外にファイル、位置、イベント種別、列番号を含める。DSN、行データ、SQL本文を既定のログへ送らない。

### 設計時のモデル検査

テーブルA・B・除外行の1〜3変更からなるトランザクション39種と独立DDLの計40種。3単位の全組み合わせを、バッチ目標1・2・4行で検査した。192,000ケースでテーブル別の行とspanから順序を復元できた。バッチ内の各出力直後と開始前を含む延べ1,473,728地点で、直前の位置から再送し、元のトランザクションと行順に基づくIDで重複排除すると期待列に一致した。

これは小さな論理モデルの検査。出力の重複自体は許容する。モデルはバッチに加える前に次のトランザクションの行数が分かる設定で、実装のソフト上限とはバッチ境界が異なり得る。実DB、メモリ、並行性、永続化処理の検証は別に行う。

### 実装に進む際の検証順

| 順序 | 検証対象 | 合格条件 |
|---|---|---|
| 1 | 受信APIの制約 | 圧縮と過大イベントを展開・過大確保前に拒否できる経路を決定。途中切断でプロセスを落とさない |
| 2 | 実ファイル → ChangeSet | A→B→A、同じ主キーの反復更新、主キー変更、NULL、フィルタ、空コミット、DDLで順序と全値が合う |
| 3 | 障害時の再送 | すべてのイベント境界、出力中、位置保存前後で停止。再送後に欠落なし。CRC不一致、XID欠落で先に進まない |
| 4 | PythonとArrow | Rust側解放後・GC後の全値、バッファ共有、読み取り待機中のclose、並行next拒否を確認 |
| 5 | ライブ接続 | 8.0と8.4、TLS、17 MiB行、ローテーション、切断、ログ消失、遅いsink、上限超過で想定どおり継続または明示停止 |
| 6 | 性能の再評価 | 同じ出力・検証条件で標準行APIと比較。rows/s、MiB/s、CPU、ピークRSS、配信p50/p99、順序データ量を記録 |

### Advanced B の追加受け入れ条件

1. コア単体で、保存先やSinkを初期化せずにChangeSetを取得できる。
2. 既存クラスを継承なしで接続し、DDL、空の進捗、通常の変更で順序を確認する。
3. 各障害点に例外とプロセス停止を注入し、失敗したwriteの先へ保存位置が進まないことを確認する。
4. SQLiteの再オープン、FileStore置換中の停止、未公開Parquetの無視、公開直後の再送をテストする。
5. 同梱Pipelineと手書きループで同一入力の変更順、再開位置、出力スキーマが一致する。

### 今回決めないもの

互換API、asyncio、スナップショット、MariaDB、完全なDDLパーサー、クラウド製品ごとのアダプター、JIT、複数ソースの順序統合。最初の技術プレビューでは、コミット済みの変更を順序どおりに復元し、欠落なく再開できるところまでを一つの成果とする。

## 参考資料

- [探索実装の実測値と条件](https://chatgpt.com/library?file_id=libfile_fde3_f-b8229ef71f008191a2c923be3eceecfc_62e8fdec99f481918520fe802bfb9042&account_id=personal)
- [Apache Arrow PyCapsule Interface](https://arrow.apache.org/docs/format/CDataInterface/PyCapsuleInterface.html)
- [mysql_async 0.37.1 のソース](https://docs.rs/crate/mysql_async/0.37.1/source/src/conn/binlog_stream/mod.rs)
- [mysql_common 0.37.3 のソース](https://docs.rs/crate/mysql_common/0.37.3/source/src/binlog/events/mod.rs)
