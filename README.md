# gemini-relay

APIキーを使わずに、2つのAIエージェント（Muse と Gemini）が「指示」を自動で往復させるための、小さな郵便受けシステムです。人間がAI同士のやり取りをコピー＆ペーストで中継する作業をなくすために作りました。

- 実装は **Python 標準ライブラリのみの単一ファイル `relay2.py`**（外部パッケージ不要）
- Gemini 側の実行は、公式CLI **Antigravity CLI（agy）を未改変・サンドボックス付き** でサブプロセスとして呼ぶ方式（追加規約で明示的に許可されている使い方です。詳細は後述の注意を参照）
- 人間がやるのは、往復上限（`max_turns`）の設定とセッションの開始だけ

## 仕組み（3つの役）

| 役 | プログラム | 役割 |
|---|---|---|
| 郵便受け | `serve` | セッションとターンを保管するHTTPサーバー。状態の唯一の書き手（Single Writer） |
| 配達員 | `worker` | 郵便受けをポーリングし、自分の番が来たら agy を起動して応答を作り、郵便受けへ返す |
| 司令塔 | （あなたのエージェント等） | セッションを作り、相手の応答を読んで監査し、次の指示を投稿する |

`serve` が状態を一元管理し、停止条件もすべて `serve` が判定します。

- 応答末尾の `[DONE]` で完了、`[NEED_HUMAN]` で人間に回す
- 前回応答との類似度 90% 以上で「堂々巡り」と判定して停止
- `max_turns` 到達、セッションTTL（既定24時間）超過で停止
- ターン投稿はべき等（同じ内容の再送は重複にならない）、競合は HTTP 409
- 状態ファイルは「一時ファイル→原子的に差し替え」で更新し、途中終了でも壊れません
- Bearer トークン認証（トークンはデータフォルダに自動生成）、ペイロード上限 512KB

## 必要なもの

- Python 3
- Gemini 側を使う場合: Antigravity CLI（`agy`）に自分の Google アカウントでサインイン済みであること
- 司令塔側は HTTP で `serve` に届くこと（curl があれば十分です）

## クイックスタート（標準形：1台構成）

`serve` と `worker` を同じマシンでまとめて起動します。

```bash
python3 relay2.py run
# データは ~/gemini-relay-data に作られ、token.txt に認証トークンが自動生成されます
```

別ターミナルからセッションを作ります（`TOKEN` は `~/gemini-relay-data/token.txt` の中身）。

```bash
TOKEN=$(cat ~/gemini-relay-data/token.txt)
curl -X POST -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"session_id":"test1","max_turns":4,"brief":"ここに最初の指示を書く"}' \
  http://127.0.0.1:8765/v1/sessions
```

あとは worker が agy を回して応答を返し、司令塔側が続きを投稿する往復が、`[DONE]` か上限到達まで自動で進みます。指示書（brief）の書き方は `BRIEF_TEMPLATE.md` を参照してください。「成果物は必ず返答本文に書く」ことを brief と worker の固定文の両方で強制するのが、空応答を防ぐ実践上の要点でした。

## 応用形：郵便受けを別のマシンに置く

郵便受けの置き場所はURLで切り替えられます。常時起動のマシン（自宅NAS等）に `serve` だけを置き、手元のPCで `worker` を回す分離構成もできます。

```bash
# NAS側（常駐）
python3 relay2.py serve --host 0.0.0.0 --port 8765 --data /path/to/data

# PC側（worker）。トークンは環境変数か --data の token.txt から読まれます
RELAY_TOKEN=<token> python3 relay2.py worker --base http://<nas-address>:8765
```

## 注意（セキュリティと規約）

- `serve` を `127.0.0.1` 以外にバインドする場合、認証は Bearer トークンのみです。自宅LANや Tailscale のような私設ネットワークの内側での利用を前提としてください
- agy の OAuth トークンを抜き出して公式ランタイムの外で使う、ランタイムを改変する、agy を素のモデルAPIプロキシに転用する、といった使い方は Antigravity の追加規約で禁止されています。本ツールは公式CLIを未改変のままサブプロセスとして呼ぶだけです
- 月額プランには利用上限（時間窓・週次）があります。高頻度の無人バーストではなく、数ターン〜十数ターン程度の往復を肩代わりする用途を想定しています
- 中継する内容に個人情報・認証情報を含めない運用を推奨します

## ファイル

- `relay2.py` — 本体（serve / worker / run の3モード）
- `BRIEF_TEMPLATE.md` — 指示書（brief）の型（データ生成／レビュー／調査）
- `examples/agy-allowlist.json` — agy に読み取り専用コマンドだけを許可する設定例（worker のサンドボックス用）

## ライセンス

MIT License（`LICENSE` を参照）。

設計の背景と構築記は Zenn で公開予定です。
