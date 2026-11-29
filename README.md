# ServerMonitor

## 概要

ServerMonitorは、PythonとDjangoを使用して開発したPC向けシステム監視アプリケーションです。

CPU・メモリ・ディスクなどのシステム情報を取得し、WebSocketを利用してブラウザ上のダッシュボードにリアルタイムで表示します。

また、監視データをSQLiteに保存し、過去の監視履歴をグラフで確認できます。

## 主な機能

- CPU使用率のリアルタイム監視
- メモリ使用率のリアルタイム監視
- ディスク使用率のリアルタイム監視
- ネットワーク送受信量の取得・記録
- WebSocketによるリアルタイムデータ配信
- Chart.jsによるグラフ表示
- SQLiteへの監視履歴保存
- 監視セッションの開始・終了管理
- Heartbeatによるクライアントの死活監視
- 複数ブラウザ接続の管理
- 異常終了した監視セッションの自動復旧

## 使用技術

| 分類 | 技術 |
|---|---|
| 言語 | Python 3.14 |
| Webフレームワーク | Django 6.1 |
| ASGIサーバー | Daphne |
| 非同期通信 | Django Channels / WebSocket |
| データベース | SQLite |
| システム情報取得 | psutil |
| グラフ描画 | Chart.js |
| フロントエンド | HTML / CSS / JavaScript |

## ディレクトリ構成

```text
ServerMonitor/
├── config/
├── monitor/
│   ├── migrations/
│   ├── services/
│   │   ├── collector.py
│   │   ├── live_monitor.py
│   │   ├── session_manager.py
│   │   ├── storage.py
│   │   └── system_info.py
│   ├── static/
│   │   └── monitor/
│   │       ├── css/
│   │       └── js/
│   ├── templates/
│   │   └── monitor/
│   ├── consumers.py
│   ├── models.py
│   ├── routing.py
│   ├── tests.py
│   ├── urls.py
│   └── views.py
├── manage.py
├── requirements.txt
└── README.md
```

## 開発環境の構築

### 1. リポジトリのクローン

```bash
git clone https://github.com/Milin00/ServerMonitor.git
cd ServerMonitor
```

### 2. Python仮想環境の作成

```bash
python -m venv .venv
```

### 3. 仮想環境の有効化

PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

コマンドプロンプト:

```cmd
.\.venv\Scripts\Activate.bat
```

### 4. 依存パッケージのインストール

```bash
pip install -r requirements.txt
```

### 5. データベースのマイグレーション

```bash
python manage.py migrate
```

### 6. サーバーの起動

```bash
python manage.py runserver --noreload
```

### 7. ダッシュボードへのアクセス

http://127.0.0.1:8000/dashboard/

## システムの仕組み

### 1. システム情報の収集

psutilを利用してCPU・メモリ・ディスクなどのシステム情報を取得します。

### 2. リアルタイム通信

Django ChannelsとWebSocketを利用して、取得したシステム情報をブラウザへ配信します。

### 3. データの保存

収集した監視データをSQLiteに保存します。監視セッションと監視データを関連付けることで、セッション単位で履歴を管理します。

### 4. 接続状態の監視

ブラウザから10秒間隔でHeartbeatを送信します。

サーバー側では最終Heartbeat受信時刻を管理し、一定時間応答がないクライアントをタイムアウトとして処理します。

### 5. 異常終了からの復旧

サーバーの強制終了などによって監視セッションが異常な状態で残った場合、次回の監視開始時に復旧処理を実行します。

異常終了したセッションを停止状態に変更し、新しい監視セッションを開始します。

## 今後の改善予定

- 自動テストの拡充
- DB保存・WebSocket通信の例外処理強化
- ネットワーク使用量のグラフ表示
- 監視セッション履歴画面の改善
- 認証・アクセス制御の強化
- UI / UXの改善
