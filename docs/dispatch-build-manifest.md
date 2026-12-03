# DDS実装の組合せと検証範囲

- Jogasaki: `project-tsurugi/jogasaki` の `distributed-shuffle-dds`
- Tateyama: 既存版 `4dcc7508` を使用。`distributed-shuffle-dds` は同じ基点へ戻し、DDS固有の差分はゼロ。
- proto/scheduler: `YoshiakiNishimura/tsurugi-dispatch-scheduler` の `distributed-shuffle-control`

制御・転送protoはscheduler側の `proto/` が正本。転送の `experimental.v1.ScratchpadTransfer` は相手との協議用の案であり、実Scratchpadとの互換性を保証しない。

## 実装した処理

`experimental/dispatch` はgRPC制御受付を持つ。SQL実行本体は `src/jogasaki/dispatch` に置く。

1. 配布解析の接続部分から、SQL本体・宛先シンボル・出力列番号によるpartition/sort指定を受け取る。
2. `jogasaki_backend::analyze` が既存databaseの `prepare` と `resolve` を呼ぶ。実際のSQLコンパイラが表・列・型を検査する。結果メタデータからArrow Schemaを作り、未対応型・不正なキーを受信準備前に拒否する。
3. ExecuteでJogasakiの読取り専用トランザクションを開始する。
4. 既存 `executor::execute_async` にrecord_channelを渡す。SQL実行結果の `record_ref` を型・NULL情報に従って読み、Arrow RecordBatchに変換する。全結果を溜めず、1024行または概算1MiBを目安にバッチを送る（単一行はこの目安を超え得る）。
5. Arrow IPCストリームをgRPC client-streamingで送る。最初にticket、以降は最大64KiBの断片を送る。全断片を連結して一つのIPCストリームとして扱う。
6. SQL完了、Arrow EOS出力、受信側RPC成功を確認してからcommitする。commit・トランザクション解放まで成功した場合だけDDS Completeを返す。
7. エラー・取消時はSQL終了を待ってからabort・トランザクション解放を行う。実行中SQLへ並行してabortしない。明示取消は既存SQL取消の照会先に接続し、ブロック中のgRPC送信はClientContextの取消で解除する。

実レコードの現在の対応型はINT4/INT8/FLOAT4/FLOAT8/CHARACTER/OCTET。NULLに対応する。その他は解析時に拒否する。この一覧は実装済み範囲であり、共通Arrow仕様の最終合意ではない。

初動は宛先一つ・転送一つ。DDSはpartition/sortの再編を行わず、キーを受信側へ渡す。`sorted=false` とし、並び順を保証したと偽らない。受信成功後でもcommit失敗・取消によりジョブは失敗し得る。完成データを自動削除せず、Schedulerの両完了判定に従う。自動再配送はしない。

## 本体内部の流れ

```mermaid
flowchart TD
    A[配布解析provider: 未接続境界] -->|SQL本体・宛先・キー| B[jogasaki_backend::analyze]
    B --> C[database::prepare / resolve]
    C -->|statement_handle・record_meta| D[sql_plan: 計画とArrow Schemaを保持]
    D --> E[create_transaction_async: RTX]
    E --> F[executor::execute_async]
    F -->|record_ref・external_record_meta| G[arrow_channel / record_writer]
    G -->|RecordBatchからIPCストリーム| H[grpc_transfer]
    H -->|ticket・IPC断片| I[Scratchpad: 試験ではダミー]
    I -->|RPC成功| J[commit_async / destroy_transaction]
    J --> K[DDS Complete]
```

SQL失敗・出力失敗・取消ではCompleteに進まず、SQL完了後にabort・解放を行って制御側へ失敗または取消を返す。

## 配布SQLコンパイラとの未接続境界

現行MizugakiにはDISPATCH構文がない。DDS独自の代替パーサーを作らず、`distribution_analyzer` を接続境界にする。最終API確定時はこの境界を差し替える。最終APIとの差分ゼロを保証するものではない。

本番登録は実 `jogasaki_backend` を使うが、配布解析providerが未接続のため、現時点のサービスはAnalyzeで明示エラーにする。試験だけで配布指定を固定するproviderを渡す。SQL本体のprepare/resolve・実行・TX・Arrow化・送信はダミーにしない。本番設定から試験providerを選ぶ仕組みはない。

認証/TLS・TXオプションは未接続。公開運用不可。

## ビルド

通常のJogasaki依存と既存Tateyamaをbuild/installする。DDS専用のTateyama拡張は不要。その上でJogasakiのconfigureに以下を追加する。

```sh
-DENABLE_EXPERIMENTAL_DISPATCH=ON
-DDISPATCH_PROTO_ROOT=/path/to/tsurugi-dispatch-scheduler/proto
-DBUILD_TESTS=ON
```

Arrow 23以降でC++20が必要な環境では `-DFORCE_CXX20_ARROW_OBJS=ON` も指定する。

Tsurugi設定では既存 `[grpc_server]` を有効にし、次を設定する。

```ini
[data_dispatch]
enabled=true
dds_id=dds-1
```

起動側が `configuration::whole` に渡す既定設定にも `[data_dispatch]`（`enabled=false`、`dds_id=`）を登録する必要がある。既存Tateyamaの `get_section()` は既定設定に存在するセクションだけを公開するため、利用者のINIに上記を追加するだけではDDSは有効にならない。起動側の既定設定への組込みは未実施であり、今回のbridge試験ではこの既定設定を明示している。Tateyamaの設定機構自体は変更しない。

bridgeは開始済みdatabaseをprovider経由で渡す。DDSとTsurugiは同一プロセスで終了する。専用の停止通知・完遂・復旧・データ片付け保証は追加しない。

## 試験

- `dds_arrow_test`: 実レコードレイアウトからIPCへ変換し、Arrow readerで値・NULL・日本語・複数バッチ・空結果を検査する。
- `dds_transfer_test`: 実gRPCの送信先にダミーScratchpadを置き、ticket、断片、受信拒否、明示取消を検査する。
- `dds_backend_test`: 実Jogasaki DBに表・行を作り、SELECTの絞込み結果をgRPC越しに受信して値を検査する。ダミーは配布指定providerと受信側のみ。
- Scheduler側の25件: 制御・失敗・取消・HB・完了集約を検査する。これはSQL実行試験とは別。

全体ビルド環境で `dds_backend_test` をビルド・実行する。コンポーネント単独の検証は `tools/test_dds_components.py --help` を参照。単独検証成功を実SQL試験成功と読み替えない。

### 実DB試験の実行例

依存ライブラリを用意した環境で実行する。`memory` は試験用ストレージで、Shirakamiの耐久性・競合制御の検証を代替しない。

```sh
cmake -S . -B build-dds \
  -DCMAKE_PREFIX_PATH=/path/to/dependencies \
  -DSHARKSFIN_IMPLEMENTATION=memory \
  -DENABLE_EXPERIMENTAL_DISPATCH=ON \
  -DDISPATCH_PROTO_ROOT=/path/to/tsurugi-dispatch-scheduler/proto \
  -DBUILD_TESTS=ON -DFORCE_CXX20_ARROW_OBJS=ON
cmake --build build-dds --target dds_backend_test dds_arrow_test dds_transfer_test dds_bridge_test -j 4
ctest --test-dir build-dds -R 'dds_(backend|arrow|transfer|bridge)_test' --output-on-failure
```

### Claudeとの協議

担当外の配布解析をprovider一か所に残す方針、SQL・writer・TXの寿命、受信成功後のcommit失敗を協議した。出力メタデータは型とNULL許容の安全性を検証し、列名差だけでは拒否しない。実APIがvoidを返すTX開始処理に、存在しない受付戻り値の検査は追加しない。初動1:1の取消通知先を複数登録する機構や、自動再配送・停止保証は追加しない。

### 検証用コンパイラ・ストレージAPIの版

- takatori: `c6fe484cd9733e33433f6db315cdc975b1c59831`
- yugawara: `2632ea911d8269b960df13d4aa5bdfc6b3476c9c`
- mizugaki: `da687e39d2ed1e5f7b231c95b2e7cec7a4ca837a`
- sharksfin: `6a75652f1c07e1d57f297847f6fd63ffccc0655c`

### 検証結果（2026-12-04）

Jogasaki本体とDDS試験を全体リンクし、`dds_arrow_test` 5件、`dds_transfer_test` 4件、`dds_backend_test` 6件、`dds_bridge_test` 3件の計18件が成功した。実Jogasakiのmemory DBを使用し、DDS制御RPC→SQL実行→Arrow IPC→gRPC受信まで値を検証した。SQLパラメーターがない場合も空のparameter_setを渡す。Scheduler側の既存制御試験25件も成功した。

これはTsurugiサーバープロセス起動、Shirakami、正式DISPATCHコンパイラ、実Scratchpadとの結合を検証したものではない。本番登録経路の配布解析providerは未接続のため、現時点ではAnalyzeを明示エラーとする。

### 排他制御の範囲

Arrow出力は `max_writer_count() == 1` とJogasaki既存のwriter_poolに従い、独自mutexを持たない。SQL完了callbackを待ってからIPCを終了する。共有利用・読取りと削除の競合を保証するロックや永続管理は追加しない。

残すmutexは、DDS制御RPCの並行callbackと処理完了が触る通信状態用の1個のみ。backend呼出し中には保持しない。bridgeのDB参照受渡しも既存の開始・停止とRPCの並行アクセスに対するatomic操作に限定する。共有利用や停止時の完遂保証を追加するものではない。

### L3：既存の非同期処理に従う

- 解析はJogasaki既存の `create_request_context` / `create_custom_task` / `submit_teardown` で実行する。gRPCのreaction内ではコンパイルせず、解析中もHBと取消を受け付ける。
- 実行はTX開始→SQL完了→IPC/転送終了→commit完了のcallbackでつなぐ。DDS独自の実行待ちthread・promise/future待ち・joinを置かない。
- TX・出力channel・転送の所有権は処理完了まで保持する。制御RPCがOnDoneになっても外部callbackがreturnするまでセッションを保持し、JogasakiのSQL完了前にTXを破棄しない。
- 転送ClientContextはジョブ生成時に1個固定する。取消通知先の登録・解除、汎用callbackレジストリ、そのためのmutexは不要。SQL側は既存の取消照会に接続する。
- Arrow出力とgRPC転送は既存writerの同期write契約に従う。独自送信キューや流量制御executorを新設しない。

L2は共有・復旧・停止時の保証範囲を定める。既存の直列化を確認せずArrow側にlockを重ね、非同期APIを独自threadで待つ構成を採った問題はL3・実装側の判断にある。「L2で共有保証なし」はプロセス内のデータ競合を許容する意味ではない。再発防止はL3の所有権・処理順序・既存機構の利用方針に記載し、L2へmutex数の制約を押し込まない。

Claudeへ修正前後のコードを渡して協議した。解析をgRPC reactionで同期実行する案はHBを妨げるため採用せず、既存スケジューラーへ委譲する。実DB試験では解析providerを停止させてもHB応答が届くことと、解析中に制御RPCを取り消した後の終了を検証する。

### Cleanup

未接続backendの試験fixtureはテストサーバー内に限定し、本体APIから除外した。未使用のshared_from_this継承と応答オブジェクトの重複保持を削除し、必要な標準ヘッダーを明示した。取消状態の読取りはconst、転送の設定・開始は非const参照とし、mutable宣言は使用しない。backend・計画・取消状態は完了callbackまで保持し、SQLのwriter解放後に転送資源を解放する。

### Tateyama既存方式への統一

Tateyamaに追加したshared_ptr版add_serviceとowned_servicesは撤去した。既存の分散クエリadapterと同様、Jogasakiのresource bridgeがDDS serviceを所有し、既存add_service(Service*)へ借用ポインターを登録する。setup再実行では所有済みserviceを再登録しない。data_dispatch.enabled=trueにはgrpc_server.enabled=trueを必須とする。

既存のgRPCリスナーがShutdown/Waitとthread joinを行い、その間はframework repositoryがbridgeを保持する。bridgeのshutdownではserviceを破棄せず、DDS専用停止通知や停止時の完遂保証を追加しない。dds_bridge_testはgRPC無効/未設定、リスナーresource欠如、setup再実行と既存リスナーの起動・停止を検証する。これは実SQLを含むTsurugi全プロセス試験ではない。
