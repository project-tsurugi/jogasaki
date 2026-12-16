# コミット処理の到達点と前後関係

2026-12-16 kurosawa

## 本文書について

jogasaki のコミット要求 (`executor::commit_async`) の処理を、いくつかの「到達点」に分けて列挙し、それらの間でどの順序が保証され、どの順序が保証されないかを整理する。

コミット処理は、コミットタスク、cc engine (shirakami) 内部のスレッド、応答タスク、durability callback、teardown タスクなど複数の実行主体にまたがる。
そのため「ある時点でどこまで終わっているか」が分かりにくく、ジョブの寿命、teardown の投入タイミング、クライアントへの通知タイミングに関する変更でしばしば問題になる。
本文書はその判断材料をまとめることを目的とする。

トランザクションの状態遷移は [tx-state.md](tx-state.md)、コミット/アボート要求の並行処理は [concurrent_end_tx.md](concurrent_end_tx.md)、`transaction_context` の所有権は [transaction_lifecycle.md](transaction_lifecycle.md) を参照。

## 前提

コミット処理は、OCC/LTX、AVAILABLE/STORED、`direct_commit_callback` などの動作モードに関わらず、次の要件を満たす必要がある。
後述の到達点の順序は、これらの要件を満たすように組み立てられている。

### クライアントへの通知

- 1 つのコミット要求に対して、クライアントへの最終的な応答 (成功、エラー、キャンセルのいずれか) はちょうど 1 回だけ返す
- AVAILABLE (ACCEPTED) の成功通知は、cc engine がコミットを受け入れたこと (precommit callback で成功が通知されたこと) を確認してから返す
  - ログの書き出しや永続化を待つ必要はない。通知後にクラッシュした場合、そのトランザクションの更新は失われうる
- STORED の成功通知は、トランザクションのコミットが durable になったこと (durability callback で通知された marker がトランザクションの marker 以上になったこと) を確認してから返す
- エラー通知は、コミットが成功しないことが確定してから返す
  - 終了要求の受付時の失敗 (他の終了要求との競合、実行中のタスクあり) か、cc engine によるコミットの拒否

### cc engine の呼出し

- 1 つのトランザクションに対して cc engine の API を同時に呼べるのは 1 スレッドだけである。そのため、コミットは他の終了要求と競合せず、トランザクション内で実行中のタスクがないことを確認してから cc engine に要求する ([concurrent_end_tx.md](concurrent_end_tx.md))
- cc engine の callback の中から cc engine の API (`shirakami::leave()` など) を呼んではならない (再入は cc engine の API で保証されていない)
  - そのため、callback が捕捉しているオブジェクト (request context、transaction context) の最後の解放を callback の中で起こしてはならない

### ジョブとオブジェクトの寿命

- コミットのジョブは、ちょうど 1 回だけ完了 (`finish_job()`) させる
- ジョブの完了は、そのジョブの request context を参照しうるものがすべて終わってから行う
  - ジョブに属するタスク (コミットタスク、応答タスク) がすべて終了していること
  - cc engine が callback を解放していること
- ジョブを完了できないまま放置してはならない (データベース停止時を除く)。放置するとクライアントやセッションの終了処理が進まない

## 実行主体

| 実行主体 | 内容 | 主なコード |
|---|---|---|
| 要求スレッド | コミット要求を受け、ジョブとコミットタスクを作成する | `executor.cpp` `commit_async()` |
| コミットタスク | 終了要求の受付判定と cc engine の commit 呼出しを行う non-sticky タスク | `executor.cpp` `commit_async()` 内のラムダ |
| cc engine | commit 処理。precommit callback を呼び、ログを書き出す | sharksfin `Transaction::commit()`、shirakami |
| 応答タスク | クライアントへの応答 (成功/エラー) を出す non-sticky タスク | `process_commit_callback()` 内の `body`、`durability_common.cpp` `submit_commit_response()` |
| durability callback | durable marker の進行を受け、STORED 待ちのトランザクションに応答を出す | `durability_callback.cpp`、`durability_manager.cpp` |
| teardown タスク | ジョブ完了可能かを判定し、可能なら `finish_job()` する | `flat_task.cpp` |

## 到達点

以下、到達点を記号で呼ぶ。

| 記号 | 記号の由来 | 到達点 | 内容 |
|---|---|---|---|
| REQ | **REQ**uest | 要求受付 | `request_context` と `commit_context` を作成し、コミットタスクを投入する。ジョブの `completion_readiness` (後述 CBR) をここで設定する |
| GTC | **G**oing **T**o **C**ommit | 終了要求の受付確定 | コミットタスクで `try_set_going_to_commit()` が成功し、トランザクションが閉塞される。失敗時はエラー応答を出して直接 teardown を投入し、以降の到達点には進まない (`handle_error`) |
| CCS | **CC** (cc engine) commit **S**tart | cc engine commit 呼出し | `transaction_context::commit(cb)` を呼ぶ。状態は `cc_committing` |
| PCB | **P**recommit **C**all**B**ack | precommit callback | cc engine がコミットの成否を決め、callback を呼ぶ (`process_commit_callback()`)。durability marker の記録、応答タスクの投入または waitlist 登録を行う。成功時に `auto_dispose` オプションが指定されていれば、クライアントの dispose 要求と同様にハンドルの表からトランザクションを外す (`database::destroy_transaction()`) |
| AVL | **AV**ai**L**able | ACCEPTED/AVAILABLE 応答 | 応答タスクで `on_response(accepted)` を呼び、クライアントへ通知する |
| LOG | **LOG** flushed | ログの書き出し完了 | cc engine がコミットのログを書き出す (fsync を含みうる) |
| CCR | **CC** (cc engine) commit **R**eturned | commit 呼出しから戻る | コミットタスクで `commit()` が戻る。ここでコミットタスクは teardown 待ちのカウンタを 1 減らす (`arrive_for_teardown()`) |
| DUR | **DUR**able | durable 通知 | durability callback で通知された marker がトランザクションの marker 以上になる |
| STO | **STO**red | STORED 応答 | 応答タスクで `on_response(stored)` を呼び、クライアントへ通知する |
| RSP | **R**e**SP**onse side arrival | 応答側の到着 | 最後の応答 (AVL, STO, エラー応答, キャンセル応答のいずれか) を出した応答タスクが、teardown 待ちのカウンタを 1 減らす (`arrive_for_teardown()`) |
| TDS | **T**ear**D**own **S**ubmit | teardown 投入 | teardown 待ちのカウンタ (初期値 2) を 0 にした側、つまり CCR と RSP のうち後の方が `submit_teardown()` する |
| CTE | **C**ommit **T**ask **E**nd | コミットタスク終了 | コミットタスクの本体が戻り、ジョブの `task_count` が減る |
| CBR | **C**all**B**ack **R**eleased | cc engine が callback を解放 | cc engine が保持する callback (rctx を捕捉している) が破棄され、`completion_readiness` (`wrctx.use_count() <= 1`) が真になる |
| FIN | **FIN**ish job | ジョブ完了 | teardown タスクで `ready_to_finish()` が真になり、`finish_job()` が実行される。job callback の解放で rctx の参照が消える |
| LEV | **LE**a**V**e | cc engine セッション解放 | `transaction_context` の最後の参照が消え、sharksfin の Transaction/Session が破棄されて `shirakami::leave()` が呼ばれる |

## 前後関係

### 要点

OCC/LTX、AVAILABLE/STORED に関わらず、次の原則が成り立つ。

- 要求の受付から cc engine の commit 呼出し、precommit callback (コミットの成否の決定) までは順に進む。ただし commit 呼出しから戻るのと precommit callback との前後は決まっていない (OCC では通常 callback が先、LTX が先行トランザクションを待つ場合は戻るのが先)
- クライアントへの応答は precommit callback から派生する別タスクで行うため、コミットタスク側の処理 (ログの書き出し、commit 呼出しからの戻り、タスク終了) とは非同期で、互いに順不同
- teardown は、応答の完了とコミットタスクの commit 呼出しからの戻りの両方がそろったところで、後に到着した側が投入する。ジョブの完了はさらに、コミットタスクの終了と cc engine による callback の解放を待つ
- cc engine セッションの解放は、ジョブの完了とクライアントによるトランザクションの dispose の遅い方で決まり、常にクライアントへの応答より後になる

### 保証される順序

- REQ → GTC → CCS → PCB
- PCB → AVL、PCB → STO
  - 応答は precommit callback の中で投入される (STORED で待つ場合は waitlist 経由)
- LOG → DUR
  - durable はログが永続化されたことを意味する
- CCR → CTE
  - `task_count` の減算はタスク本体が戻った後に行われる
- CCR → TDS かつ RSP → TDS
  - `commit_context::arrive_for_teardown()` のカウンタ (初期値 2) により、両方が到着して初めて teardown を投入する
- TDS → FIN かつ CTE → FIN かつ CBR → FIN
  - teardown は `task_count` が 0 で、かつ `completion_readiness` が真になるまで `finish_job()` しない (`ready_to_finish()`)
- FIN → LEV
  - コミットジョブの rctx が `transaction_context` を参照しているため、FIN より前に LEV は起きない
  - ただし `transaction_context` はクライアントのトランザクションハンドル (並列ハッシュマップのエントリ) からも参照されるため、LEV は FIN の直後とは限らず、FIN とハンドルの表から外れる時点の遅い方になる
    - `auto_dispose` 指定時は、ハンドルの表からの参照が PCB で外れるので、LEV は FIN の直後になる
    - 指定なし (tsubakuro の既定) では、クライアントの dispose 要求 (tsubakuro では `Transaction.close()`) を待つ

### 保証されない順序

- AVL と LOG、AVL と CCR
  - AVAILABLE ではログの書き出しを待たずに応答する。これは意図した動作で、AVAILABLE のレイテンシが小さい理由である
  - OCC の既定構成では PCB は `commit()` の中で呼ばれ、その後同じスレッドでログを書き出してから `commit()` が戻る。応答タスクは別ワーカで実行されるため、AVL が LOG, CCR より前になることが多い
- RSP と CCR
  - どちらが先でもよい。後に来た側が teardown を投入する
  - `direct_commit_callback=true` の AVAILABLE では応答を PCB の中で直接出すため、必ず RSP → CCR
  - LTX が先行トランザクションを待つ場合は `commit()` が先に戻り、PCB は後で cc engine 内部の別スレッドから呼ばれるため、CCR → PCB → RSP となる
- CTE と TDS
  - CCR が後の到着だった場合、teardown はまだ実行中のコミットタスクの中から投入されるため TDS → CTE となる。この間に teardown タスクが実行されると `task_count` が残っているので resubmit されるが、待つのはタスクの後処理の時間だけである
- CBR の位置
  - CBR は cc engine の実装に依存する。PCB より後であることだけが確かである。jogasaki は CBR を直接観測せず、`completion_readiness` でポーリングする

## response kind と経路ごとの流れ

代表的な経路での到達順を示す。`|` は順序が保証されないことを示す。

| 経路 | 到達順 |
|---|---|
| OCC, AVAILABLE | REQ → GTC → CCS → PCB → (AVL → RSP) \| (LOG → CCR → CTE) → TDS → FIN |
| OCC, AVAILABLE, `direct_commit_callback=true` | REQ → GTC → CCS → PCB → AVL → RSP → LOG → CCR → TDS → CTE → FIN |
| OCC, STORED (PCB の時点で既に durable) | REQ → GTC → CCS → PCB → (STO → RSP) \| (LOG → CCR → CTE) → TDS → FIN |
| OCC, STORED (durable を待つ) | REQ → GTC → CCS → PCB → LOG → CCR → CTE → DUR → STO → RSP → TDS → FIN |
| LTX 先行トランザクション待ち | REQ → GTC → CCS → CCR → CTE → PCB → (AVL または DUR → STO) → RSP → TDS → FIN |
| cc engine が commit を拒否 | REQ → GTC → CCS → PCB → エラー応答 → RSP \| CCR → TDS → FIN |
| GTC での失敗 (他の終了要求と競合、実行中タスクあり) | REQ → エラー応答 → TDS (カウンタを通らない) → FIN |
| durable 待ちのキャンセル | REQ → GTC → CCS → PCB → CCR → (待機中にキャンセル検出) → キャンセル応答 → RSP → TDS → FIN |

補足:

- 「OCC, STORED (durable を待つ)」で CCR → CTE → DUR としているのは、OCC の既定構成ではログ書き出し後に `commit()` が戻り、durable 通知はその後の epoch 進行で来るためである。厳密には DUR と CCR の順序はコードでは保証されないが、カウンタによりどちらが先でも正しく扱われる
- GTC での失敗では cc engine の commit を呼ばないため precommit callback は来ない。応答側は到着しないので、`handle_error` はカウンタを通らずに直接 teardown を投入する
- データベース停止中は `process_commit_callback()` が何もせず戻るため、RSP が来ず、ジョブは完了しない (停止処理に委ねる)

## teardown の投入をカウンタで制御する理由

teardown タスクは `ready_to_finish()` が偽のあいだ、backoff なしで自分を resubmit する。
resubmit されたタスクは `select_worker` により現在のワーカのローカルキューに戻るため、そのワーカは teardown を回し続ける間 steal しない。

以前は応答側 (RSP) で teardown を投入していたため、AVAILABLE では AVL の直後から CCR (ログ書き出し完了) までの間、teardown タスクがポーリングを続けていた。
ログ書き出しに fsync を伴う環境ではこの区間が長く、1 トランザクションあたり数百回の resubmit が発生し、CPU サイクルの浪費と、他の non-sticky タスク (コミット、応答) の steal による実行の遅れを招いていた。

現在は CCR と RSP の両方の到着を待って teardown を投入するため、teardown タスクが待つのは CTE と CBR だけになる。

## 到達点の関係から導かれる性質

- AVAILABLE は durable を待たず、waitlist にも入らない (DUR と無関係に進む) が、ジョブの完了 (FIN) と cc engine セッションの解放 (LEV) はそのトランザクション自身のログの書き出し (LOG) を待つ。FIN には CCR → CTE が必要で、OCC の既定構成では CCR は LOG の後になるためである (PCB → AVL と並行して PCB → LOG → CCR → (CTE, TDS) → FIN → LEV)。STORED で durable を待つ場合と比べて早いのは DUR → STO → RSP を待たない分だけである。`auto_dispose` は LEV を FIN の直後に寄せるだけで、FIN の時点は変えない
- AVAILABLE ではクライアントへの通知 (AVL) が cc engine セッションの解放 (LEV) より前になる。そのためクライアントは前のトランザクションのセッションが残っているうちに次のトランザクションを開始でき、同時に保持される cc engine セッション数はクライアント数を超えうる。cc engine のセッション数上限に達すると、トランザクション開始が `TRANSACTION_EXCEEDED_LIMIT` (SQL-02037) で失敗する
- LEV を PCB の直後へ前倒しすることは、OCC の既定構成ではできない。PCB は `commit()` の中から呼ばれる (再入になる) うえ、PCB の後でセッションのログバッファを使ってログを書き出すためである
- STORED の応答 (STO) は LOG の後であることが保証される (LOG → DUR → STO)

## 近い将来の更新予定

以下の変更が予定されており、実施時には本文書の到達点と前後関係を見直す必要がある。

### AVAILABLE 以降の状態追跡 ([tsurugi-issues#346](https://github.com/project-tsurugi/tsurugi-issues/issues/346))

- トランザクションの状態取得 (GetTransactionStatus) は実装済みだが、`commit_response=available` の場合は AVAILABLE の時点で状態の追跡が打ち切られ、その後 durable になったこと (STORED) を確認できない。これを確認できるようにする
- 現状では AVAILABLE のコミットは DUR と無関係に進み、waitlist にも入らない。追跡を続けるには、AVAILABLE の応答 (AVL) の後も DUR を観測して状態を更新する経路が必要になる
- その経路をコミットジョブの中に置くと、FIN と LEV が DUR の後になり、AVAILABLE でも cc engine セッションを保持する期間が延びる (SQL-02037 の観点で不利になる)。ジョブとは独立に状態だけを更新する場合は、ジョブ完了後も `transaction_context` の状態を更新できる仕組み (と、dispose 済みの場合の扱い) が必要になる
- 状態の追跡は `auto_dispose` とは独立である。`auto_dispose` でハンドルが破棄されると以後の状態確認はできないため、成功通知後も状態を確認したい場合は `auto_dispose` を無効にする必要がある

### プレコミット処理中のキャンセル ([tsurugi-issues#1173](https://github.com/project-tsurugi/tsurugi-issues/issues/1173))

- 現状ではコミット要求の後にキャンセル要求をしても機能せず、クライアントは少なくとも PCB まで待たされる。キャンセル要求を受けたら、PCB を待たずに `OPERATION_CANCELED` のエラーをクライアントへ返せるようにする
- 実装案では、コミット要求の受付時に conditional task を作成し、PCB が呼ばれるまで `response::check_cancel()` を定期的に確認する。キャンセルが要求されていればキャンセル応答を返し、PCB が呼ばれるかキャンセル応答を返したら conditional task は終了する
- 本文書の到達点への影響
  - 最終応答が PCB より前に返りうるようになる。キャンセル応答はコミットの失敗を意味しないので、「前提」のエラー通知の要件 (失敗が確定してから返す) の例外となり、トランザクションの状態は追跡されなくなる (UNTRACKED)
  - キャンセル応答と、後から来る PCB による応答の両方が出ないようにする必要がある (最終応答はちょうど 1 回)。どちらが最終応答を出したかに関わらず、RSP は 1 回だけ到着させる必要がある
  - キャンセル応答を返しても cc engine の commit は続くため、ジョブの完了 (FIN) は従来どおり CCR、CTE、CBR を待つ。また、PCB を待っている conditional task もジョブのタスクとして終了を待つ必要がある
