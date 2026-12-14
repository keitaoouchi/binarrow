# MySQL binlog を読む Python ライブラリの競合調査

- 調査日：2026年12月14日
- 目的：Rust で実装し、Python から使える高速な MySQL binlog（CDC）ライブラリを新しく作る場合に、既存の競合と空いている領域を把握する

---

## 1. 結論

- Rust で実装され、Python からそのまま使える MySQL binlog ライブラリで、実用段階のものは見つからなかった。
- ネイティブ実装の直接の競合は 2 つある。C++ 製の **mysql-event-stream** と、Cython 製の **asyncmy** である。
- 事実上の標準である **python-mysql-replication** は純 Python 実装であり、遅さへの対処策は「PyPy で動かす」以外に用意されていない。
- 狙える領域は、次の 4 点である。
  1. python-mysql-replication と互換の API
  2. MySQL 8.0 系への対応
  3. GTID を使わない運用と DDL の追跡
  4. Arrow 形式でのバッチ出力

---

## 2. 競合の一覧

| 名前 | 実装言語 | Python からの利用 | 対応 DB | 成熟度・規模 | 主な制約 |
|---|---|---|---|---|---|
| python-mysql-replication | 純 Python | ネイティブ | MySQL 5.5〜5.7、8.0.14 以降、MariaDB 10.6 | 最新 1.0.17（2026年8月）。GitHub スター約 2,400 | 遅い。高速化の手段は PyPy のみ |
| mysql-event-stream | C++17 | ctypes 経由 | MySQL 8.4 以降、MariaDB 10.11 以降 | Alpha。作者 1 名。スター 0（2026年9月時点） | 8.0 系は非対応。DDL 追跡なし。GTID が必須 |
| asyncmy | Cython | ネイティブ（asyncio） | MySQL、MariaDB | 本業はドライバーで、binlog は付属機能 | API が asyncio 前提で、python-mysql-replication と互換ではない |
| pydbzengine | Java（Debezium）＋ Python | JPype でプロセス内に JVM を起動 | Debezium の全コネクタ | スター 37 | JVM が必須 |
| Pathway（pw.io.mysql） | 非公開 | ネイティブ | MySQL | 商用 | 有償ライセンス（Scale / Enterprise）でのみ利用可能 |

---

## 3. 各競合の詳細

### 3.1 python-mysql-replication（置き換えの対象）

- PyMySQL の上に構築された、MySQL レプリケーションプロトコルの純 Python 実装。INSERT、UPDATE、DELETE の各イベントを、行データとともに受け取れる。
- 2026年8月6日に 1.0.17 が出ており、メンテナンスは継続している。
- 検証対象は、v0.45 までが MySQL 5.5〜5.7、v1.0 以降が MySQL 8.0.14 と MariaDB 10.6。MySQL 8.0.14 以降では、`binlog_row_metadata` と `binlog_row_image` を `FULL` に設定するよう求めている。
- 性能に関して公式が記載しているのは、「PyPy で動かすと標準の CPython よりかなり速い」という一点だけである。
- 利用者の声：
  - 処理時間の大半が binlog のデコードに費やされ、並列化も難しいため、一部のインスタンスを PyPy で動かしてようやく遅延なく処理できた、という報告がある。
  - Meltano のフォーラムでは、タップ側の処理がソース DB に追いつかず CPU 使用率が 100% に張り付く、という相談が出ている。原因は binlog の逐次デコードが CPU を占有することだと分析されている。

### 3.2 mysql-event-stream（最も近い直接の競合）

- 構成：C++17 のコアを C ABI で公開し、Node.js 向けには N-API アドオン、Python 向けには ctypes パッケージを提供している。libmysqlclient は不要で、依存は OpenSSL のみ。
- 対応 DB：MySQL 8.4 以降と MariaDB 10.11 以降。`binlog_format=ROW` と `binlog_row_image=FULL` が前提で、`BinlogClient` を使う場合は GTID モードが必須。
- 機能：
  - ストリーミング処理、変更前と変更後の行の値、メタデータ接続による列名の解決、自動再接続（待ち時間を一定量ずつ延ばす方式）
  - 毎秒 10 万イベント超の処理性能をうたっている
- 欠けている機能：
  - DDL イベントを出さず、スキーマ履歴も追跡しない。列名は「現在の」スキーマから引くため、過去の binlog を再生するとずれる可能性がある。
  - python-mysql-replication との比較ベンチマークは公開されていない。
- 配布形態：Linux（x86_64、aarch64）と macOS（ARM64）向けの wheel のみ。Windows 向けの wheel とソース配布はない。Python 3.11 以降が必要。
- 成熟度：PyPI 上の分類は Alpha。1.0.0 は2026年3月26日に公開され、その後 1.8.1 まで更新されている。GitHub はスター 0、フォーク 0（2026年9月時点の取得結果）。もとは mygram-db の binlog 層として作られたもので、ライセンスは Apache-2.0。

### 3.3 asyncmy

- asyncio 向けの MySQL / MariaDB ドライバー。プロトコル処理の中核を Cython で書いて高速化している。
- binlog レプリケーション（`BinLogStream`）に対応しており、python-mysql-replication を参考に作られている。
- ただし、本業はあくまでドライバーで、binlog は付属機能という位置づけ。API は asyncio 前提のため、python-mysql-replication のコードをそのまま移すことはできない。

### 3.4 pydbzengine

- Python から Debezium Engine を使うためのライブラリ。JPype で Python プロセス内に JVM を起動し、同梱した Debezium の JAR を動かす。
- 変更イベントはまとめて Python 側のハンドラーに渡される。Iceberg や dlt に書き出すハンドラーが組み込まれている。
- Debezium そのものなので、機能は揃っている。その代わり、実行環境に JVM が必要になる。GitHub スターは 37。

### 3.5 Pathway（pw.io.mysql）

- `mode="streaming"`（既定値）では、テーブルのスナップショットを読んだあと binlog を追い続け、INSERT、UPDATE、DELETE をすべて届ける。
- この機能が使えるのは、有償の Pathway Live Data Framework Scale または Enterprise ライセンスだけである。
- binlog を読む部分の内部実装は、公開ドキュメントには書かれていない。

---

## 4. 土台として流用できる Rust の crate

以下はいずれも Python バインディングを持たない。

| crate | 種別 | 状況・制約 |
|---|---|---|
| mysql_cdc | レプリケーションクライアント（MySQL / MariaDB） | 最終リリースは2023年7月の 0.2.1。SSL に非対応。16MB 以上に分割されたパケットを扱えない。認証は mysql_native_password と caching_sha2_password のみ |
| mysql_binlog（EasyPost 製） | binlog ファイルのパーサー | 行ベースのイベント処理が主目的。MySQL 5.7 の JSONB 型にも対応。検証環境は 5.6 と 5.7。go-mysql や python-mysql-replication より桁違いに速いとしている |
| mysql-binlog-connector-rust | 非同期 I/O のレプリケーションクライアント | README で検証済みとしているのは MySQL 5.6 と 5.7（テスト手順には 8.0.31 の例もある） |
| faucet-source-mysql-cdc | CDC ソース（faucet-stream の一部） | 読み出し位置を「ファイル名と位置」または「GTID セット」で保持して再開できる。TLS の設定を持つ。比較的新しい |
| mysqlbinlog（mysqlbinlog-rs） | binlog ファイルのパーサー | Python バインディングを持つが、最終リリースは2018年で、実質的に放置されている |

---

## 5. 差別化の候補

1. **python-mysql-replication との API 互換**
   import を書き換えるだけで速くなる形にすれば、移行の手間を最小にできる。この方向を取っている競合はない。
2. **MySQL 8.0 系への対応**
   mysql-event-stream は 8.4 以降に限られる。Aurora MySQL 3 のような 8.0 互換の環境が空いている。
3. **GTID を使わない運用と DDL の追跡**
   ファイル名と位置による再開と、スキーマ履歴の追跡は、どちらも mysql-event-stream にない機能である。Debezium を使った CDC の開発経験を直接活かせる。
4. **Arrow 形式でのバッチ出力**
   1 行ごとに Python の dict を作ると、Rust と Python の境界をまたぐコストで速度の利点が消える。イベントをまとめて Arrow の RecordBatch で渡せば、Polars や DuckDB に直接流せる。

---

## 6. 次のステップ案

1. mysql_cdc と faucet-source-mysql-cdc のコードを読み、どちらを土台にするか決める（8.0 系の型対応、TLS、GTID の扱いを比較する）。
2. python-mysql-replication の主要 API（`BinLogStreamReader` と各行イベントのクラス）のうち、互換にする範囲を決める。
3. 同じ binlog ファイルを使って、python-mysql-replication、mysql-event-stream、試作品の 3 つでデコード速度を測るベンチマークを用意する。

---

## 出典

- python-mysql-replication（PyPI）：https://pypi.org/project/mysql-replication/
- python-mysql-replication（GitHub の統計）：https://awesome.ecosyste.ms/projects/github.com%2Fjulien-duponchelle%2Fpython-mysql-replication
- PyPy で処理した事例：https://www.libhunt.com/compare-python-mysql-replication-vs-python-mysql-replicati
- Meltano フォーラムでの CPU 100% の相談：https://discuss.meltano.com/t/16276279/very-related-to-this-parallel-execution-i-am-using-the-tap-m
- mysql-event-stream（PyPI）：https://pypi.org/project/mysql-event-stream/
- mysql-event-stream（GitHub）：https://github.com/libraz/mysql-event-stream
- asyncmy：https://github.com/long2ice/asyncmy
- pydbzengine：https://github.com/memiiso/pydbzengine
- pydbzengine の仕組み：https://memiiso.github.io/pydbzengine/how-it-works
- Pathway pw.io.mysql：https://pathway.com/developers/api-docs/pathway-io/mysql
- mysql_cdc：https://lib.rs/crates/mysql_cdc
- mysql_binlog（EasyPost）：https://github.com/EasyPost/rust-mysql-binlog
- mysql-binlog-connector-rust：https://docs.rs/crate/mysql-binlog-connector-rust/0.3.3/source/README.md
- faucet-source-mysql-cdc：https://docs.rs/faucet-source-mysql-cdc/latest/faucet_source_mysql_cdc/
- mysqlbinlog-rs：https://lib.rs/crates/mysqlbinlog
