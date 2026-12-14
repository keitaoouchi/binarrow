# binflow  |  MySQLの変更をPythonでArrowとして受け取る

**公開API設計案 0.1 ・ Advanced B ・ 2026-12-14**

MySQLのbinlogをRustでデコードし、Pythonでコミット済みの変更を受け取る。行ごとのdictを作らず、テーブル別のArrowバッチと変更順を一緒に渡す。パッケージ名は仮称。本資料は実装前の契約案で、配布可能なライブラリは含まない。

| 目的 | 入口 | 位置を保存する主体 |
|---|---|---|
| ローカルに変更履歴を残す | Pipeline + ParquetSink + SQLiteStore | Pipeline |
| 既存の書き込み処理を接続する | Pipeline + 独自のSinkとStore | Pipeline |
| 出力と位置を同じトランザクションで確定する | MySQL.open → Stream | アプリケーション |

## 1. 接続と購読を定義する

以下の例はこの共通設定を使う。MySQL 8.0 / 8.4、InnoDB、ROW、row imageとmetadataはFULL、CRC32、非圧縮を想定する。対象は変更履歴。初期スナップショットは呼び出し側で用意する。

```python
import os
import binflow as bf
from binflow.checkpoint import SQLiteStore
from binflow.sinks import ParquetSink

source = bf.MySQL(
    dsn=os.environ["MYSQL_DSN"],
    server_id=431,
    log_epoch="shop-prod-01",
)
orders = bf.Subscription(tables={
    "shop.orders": ["id", "status"],
    "shop.items": ["id", "order_id"],
})
first = bf.FilePosition("bin.000042", 4)
```

- server_idには環境内で一意な正の32ビット整数を使う。TLSはサーバー証明書とホスト名を検証する設計。tls_ca省略時はシステムの信頼ストアを使う。DSNをログに出さない。
- log_epochにはソースのログ世代を示す固定文字列を与える。通常の再起動・ローテーションで変えず、ログ履歴を作り直したときに更新する。旧世代のトークンは拒否する。
- 初回は読みたいファイルの先頭4を指定する。任意の行位置、暗黙の最新位置、存在しないファイルへのフォールバックは許さない。次回は保存済みのbytesをそのまま渡す。
- tablesのキーはdatabase.table形式。列指定は非空のlistまたはtuple。Noneなら全列。投影順は指定順、全列はTableMap順。定義は構築時にコピーする。主キーの一部でも欠けた投影、重複列、未知列は拒否する。初版は識別子にドットを含む名前を対象外とする。

## 2. 変更履歴をParquetへ保存する

```python
pipeline = bf.Pipeline(
    source=source,
    subscription=orders,
    initial_start=first,
    sink=ParquetSink("./history/orders-v1"),
    checkpoint=SQLiteStore("./state.db", key="orders-v1"),
)
pipeline.run()
```

runは同期的に待機する。StoreがNoneを返した初回だけinitial_startを使う。以後は1件ずつ、**ChangeSet取得 → write成功 → save成功 → 次の取得**。出力とSQLiteの間で停止すると再送が起きる。再開時は同じ購読と保存先で新しいPipelineを作る。

ParquetSinkは履歴用。各試行のデータ、順序、トランザクション情報を保存し、最後にマニフェストを公開する。読者は公開されたマニフェストだけを読む。途中ファイルを含む再帰globは使わない。DDLは記録のみ。ソースDBのSQLを出力先で自動実行しない。

## 3. 既存のバックエンドを接続する

継承や登録は不要。既存クラスのメソッド名が違う場合は小さなアダプターで合わせる。

```python
from collections.abc import Callable

class ExistingWriter:
    def __init__(self, persist: Callable[[bf.ChangeSet], None]) -> None:
        self.persist = persist

    def write(self, batch: bf.ChangeSet) -> None:
        self.persist(batch)

def run_custom(writer: ExistingWriter, store: bf.CheckpointStore) -> None:
    bf.Pipeline(
        source=source, subscription=orders, initial_start=first,
        sink=writer, checkpoint=store,
    ).run()
```

| 契約 | 正常終了の意味 |
|---|---|
| Sink.write(changes) → None | 対象の出力が永続化済み。DDLと空の進捗も受け取る。未対応なら例外 |
| CheckpointStore.load() → bytes または None | 保存済みのトークン、または未保存。破損・接続失敗は例外 |
| CheckpointStore.save(token) → None | 1購読の位置をアトミックに置換済み。同じトークンの再保存を許す |

writeとsaveの引数は位置引数で渡す。既存クラスの引数名は自由。別スレッドのキューに入れただけでwriteから戻ると、永続化に先行して位置が進む。キューだけの実装はこの契約を満たさない。

## 4. 既存DBのトランザクションに組み込む

出力と位置保存をアトミックに行う例。以下のRepositoryとTransactionはアプリケーション側の型。applyは後述するspansの順序を守り、DDLと空の進捗を処理する。

```python
from contextlib import AbstractContextManager
from typing import Protocol

class Transaction(Protocol):
    def apply(self, changes: bf.ChangeSet) -> None: ...
    def save_position(self, token: bytes) -> None: ...

class Repository(Protocol):
    def load_position(self) -> bytes | None: ...
    def transaction(self) -> AbstractContextManager[Transaction]: ...

def consume(repo: Repository) -> None:
    saved = repo.load_position()
    start = first if saved is None else saved
    with source.open(orders, start=start) as stream:
        for changes in stream:
            with repo.transaction() as tx:
                tx.apply(changes)
                tx.save_position(changes.next_checkpoint)
```

例外時にロールバックし、例外を握りつぶさないDBトランザクションを使う。外部APIへの送信などDB外の副作用には別途冪等性が必要。streamを進めてもcloseしても位置は保存されない。

## 5. ChangeSetを読む

```python
def describe(changes: bf.ChangeSet) -> None:
    if changes.ddl is not None:
        print("DDL", changes.ddl.filename, changes.ddl.end_position)
        return
    print("transactions", changes.transactions.num_rows)
    for batch in changes.batches:
        print(batch.database, batch.table, batch.data.num_rows)
```

| フィールド | 型 | 意味 |
|---|---|---|
| batches | tuple[TableBatch, ...] | テーブル・スキーマ別のデータ。添字がbatch_id |
| transactions | pyarrow.RecordBatch | コミット順。空の進捗にも行がある |
| spans | pyarrow.RecordBatch | 行の変更順を復元する連続区間 |
| ddl | DDL または None | DDLは単独で配信。batchesは空、両インデックスは0行 |
| next_checkpoint | bytes | 全体の処理が成功した場合だけ保存できる次回位置 |

通常の変更はtransactionsが1行以上でddlがNone。対象外の変更だけならbatchesとspansが空でも位置を保存する。DDLはdatabase、sqlの生バイト列、charset_id、filename、end_positionを持つ。購読対象外のSQLが含まれ得るため、SQL本文はログに出さない。

### TableBatch.data

TableBatchはdatabase、table、schema_id、primary_key、dataを持つ。主キーなしならprimary_keyは空tuple。schema_idは物理スキーマの識別子で、大小比較に使わない。異なる投影間でArrowスキーマを比較する際にはdata.schemaも確認する。

| op（uint8、非NULL） | before（nullable struct） | after（nullable struct） |
|---|---|---|
| 1 INSERT | NULL | 新しい行 |
| 2 UPDATE | 変更前 | 変更後 |
| 3 DELETE | 削除した行 | NULL |

beforeとafterの子フィールドは同じ投影。structがNULLならその行イメージ自体がない。structが有効で子だけがNULLならSQL NULL。主キーを変更したUPDATEでは旧キーと新キーを両方使う。初期の型対応案は符号付き・なしの整数、BLOB、utf8mb4 VARCHAR。未対応値は暗黙変換しない。

### 順序を復元する

全フィールドは非NULL。offsetはバイト数ではなく0始まりの行番号。区間は半開区間で表す。

| RecordBatch | 列と型 |
|---|---|
| transactions | tx_key: binary、first_span: uint64、span_count: uint64 |
| spans | tx_index: uint64、batch_id: uint32、offset: uint64、length: uint64 |

たとえばT1で注文A1 → 明細B1 → 注文A2、T2で注文A3と変更する。物理配置はbatch 0がA1・A2・A3、batch 1がB1。transactionsの区間はT1が[0,3)、T2が[3,4)。

| tx_index | batch_id | offset | length | 取り出す行 |
|---:|---:|---:|---:|---|
| 0 | 0 | 0 | 1 | A1 |
| 0 | 1 | 0 | 1 | B1 |
| 0 | 0 | 1 | 1 | A2 |
| 1 | 0 | 2 | 1 | A3 |

spansを先頭から読み、対象バッチのdata.slice(offset, length)を順に適用する。1つのspanはトランザクション境界をまたがない。span_count=0のトランザクションには適用する行がない。重複排除のキーは固定の購読ID、tx_key、トランザクション内の出力行番号を組み合わせる。再送時にはバッチ境界が変わり得るため、batch_idやoffsetだけでは識別できない。

## 6. 運用上の契約

- BatchPolicyの初期値はtarget_rows=8192、target_bytes=8 MiB、target_transactions=1024、linger_ms=100。コミット途中では返さない。lingerは最初のコミットから測る目安。上限はmax_event_bytes=64 MiB、max_builder_bytes=256 MiBを提案。RSS全体の上限ではない。
- Streamは単一コンシューマー向け。並行nextはRuntimeError。closeは複数回呼べる。待機中のnextを解除し、終了後のnextはStopIteration。Pipeline.stopは他スレッドから停止を要求し、実行中のwriteが成功すればsaveまで終えて戻る。runは1インスタンス1回。失敗を停止成功として扱わない。
- write失敗時はsaveしない。save失敗時は次の変更を取得しない。双方で利用者の例外を伝播する。完了が不明な場合も再起動時にloadし直す。単一ライターの排他は利用者が確保する。
- 初版のトークンはソース、ログ世代、購読内容に結び付く。投影変更時は自動流用しない。DDL境界での明示移行APIは別途設計する。初版の公開APIに移行機能は含めない。

| 例外 | 呼び出し側の対応 |
|---|---|
| SourceError | 接続とログ保持を確認し、永続化済み位置から再開 |
| CheckpointError | 破損、期限切れ、世代・購読違いを確認。初期位置に自動で戻さない |
| UnsupportedEvent / InvalidEvent / SchemaMismatch | イベント、CRC、型、投影を調査。未処理の位置を飛ばさない |
| BatchBudgetExceeded | 同じ位置からtarget_transactions=1で再試行 |
| TransactionTooLarge | 単一トランザクションのサイズか上限を再検討 |

## 7. レビュー対象

[Advanced B 設計書 v0.2](https://chatgpt.com/library?file_id=libfile_fde3_f-21b870f9285481919d4e7e1e88cfda93_62e8fdec99f481918520fe802bfb9042&account_id=personal)からの具体化は、log_epochの必須化、Arrowインデックスの整数幅、空の進捗とDDLの形、停止時の扱い。生イベントReader、非同期API、クラウド固有のアダプターは今回の範囲外。

付属の型スタブと検証スクリプトでは、READMEの例を連結して型検査し、誤用例が拒否されることを確認する。Arrowの例は合成データで動く。MySQL接続やPipelineの実行は正式実装後の検証対象。

### 付属資料の検証手順

ZIPを展開し、Python 3.12の仮想環境で次を実行する。

```bash
python -m pip install -r requirements-check.txt
python verify.py
```

検証時はPyArrow 26.0.1、型情報はpyarrow-stubs 20.0.0.20260819を使用。型情報と実行ライブラリの対象バージョンは異なる。verify.pyはテスト用の小さな入力をPythonオブジェクトに変換して期待値と比較する。本番のホットパスにこの変換は含めない。
