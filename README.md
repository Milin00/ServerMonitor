# ServerMonitor

## 概要

PythonとDjangoを使用したPC向けシステム監視アプリケーションです。

CPU・メモリ・ディスクなどのシステム情報を取得し、WebSocketを利用してリアルタイムにダッシュボードへ表示します。

## 主な機能

- CPU使用率の監視
- メモリ使用率の監視
- ディスク使用率の監視
- WebSocketによるリアルタイムデータ配信
- Chart.jsによるグラフ表示
- SQLiteへの監視履歴保存
- MonitoringSessionによる監視セッション管理
- Heartbeatによるクライアントの死活監視
- 異常終了した監視セッションの自動復旧
- 複数ブラウザ接続の管理

## 使用技術

| 分類 | 技術 |
|---|---|
| 言語 | Python |
| Webフレームワーク | Django |
| ASGIサーバー | Daphne |
| 非同期通信 | Django Channels / WebSocket |
| データベース | SQLite |
| システム情報取得 | psutil |
| グラフ表示 | Chart.js |

## 開発環境の構築

### 1. リポジトリを取得

```bash
git clone <リポジトリURL>
cd ServerMonitor
```

### 2. Python仮想環境を作成

```bash
python -m venv .venv
```

### 3. 仮想環境を有効化

PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

コマンドプロンプト:

```cmd
.\.venv\Scripts\Activate.bat
```

### 4. 依存パッケージをインストール

```bash
pip install -r requirements.txt
```

### 5. データベースのマイグレーション

```bash
python manage.py migrate
```

### 6. サーバーを起動

```bash
python manage.py runserver --noreload
```

### 7. ダッシュボードにアクセス

http://127.0.0.1:8000/dashboard/

## 監視の仕組み

1. ブラウザからWebSocket接続を確立する。
2. サーバー側で監視セッションを開始する。
3. psutilを使用してシステム情報を取得する。
4. WebSocket経由でブラウザへデータを配信する。
5. 一定間隔で監視データをSQLiteに保存する。
6. ブラウザからHeartbeatを送信し、接続状態を維持する。
7. 異常終了したセッションは、次回接続時に復旧処理を実行する。

## 今後の改善予定

- 自動テストの実装
- 例外処理の強化
- ネットワーク使用量の可視化
- 監視履歴画面の改善
- セキュリティ対策の強化
