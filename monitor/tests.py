import json
from django.test import TestCase
from django.utils import timezone
import psutil
import asyncio
from monitor.models import MonitoringSession, SystemMetric
from monitor.services import live_monitor
from monitor.services.storage import save_system_metric
from monitor.services.session_manager import (
    get_active_session,
    start_session,
    stop_session,
    update_heartbeat,
    recover_stale_sessions,
)

from unittest.mock import patch, MagicMock,AsyncMock
from django.test import SimpleTestCase
from monitor.services.collector import SystemCollector

from types import SimpleNamespace
from monitor.services.system_info import (
    get_cpu_info,
    get_memory_info,
    get_disk_info,
    get_network_info,
    get_process_info,
    get_system_info,
)

from unittest.mock import AsyncMock

from channels.routing import URLRouter
from channels.testing import WebsocketCommunicator
from channels.layers import get_channel_layer
from django.urls import path

from monitor.consumers import SystemMonitorConsumer
from channels.db import database_sync_to_async
from django.test import TransactionTestCase

from django.db import connection
from django.urls import reverse


class SessionManagerTests(TestCase):
    """監視セッション管理のテスト"""

    def test_get_active_session(self):
        """実行中の最新セッションを取得できる"""

        session1 = MonitoringSession.objects.create(
            status=MonitoringSession.Status.RUNNING
        )

        session2 = MonitoringSession.objects.create(
            status=MonitoringSession.Status.RUNNING
        )

        result = get_active_session()

        self.assertEqual(result.pk, session2.pk)

    def test_start_session(self):
        """新しい監視セッションを開始できる"""

        session = start_session()

        self.assertIsNotNone(session.pk)
        self.assertEqual(
            session.status,
            MonitoringSession.Status.RUNNING
        )

        self.assertEqual(
            MonitoringSession.objects.count(),
            1
        )

    def test_start_session_reuses_active_session(self):
        """監視中のセッションがあれば再利用する"""

        existing_session = start_session()

        result = start_session()

        self.assertEqual(
            result.pk,
            existing_session.pk
        )

        self.assertEqual(
            MonitoringSession.objects.count(),
            1
        )

    def test_stop_session(self):
        """監視セッションを正常に停止できる"""

        session = start_session()

        result = stop_session(session.pk)

        self.assertIsNotNone(result)

        session.refresh_from_db()

        self.assertEqual(
            session.status,
            MonitoringSession.Status.STOPPED
        )

        self.assertIsNotNone(session.ended_at)

    def test_stop_non_running_session(self):
        """停止済みのセッションは再停止できない"""

        session = MonitoringSession.objects.create(
            status=MonitoringSession.Status.STOPPED
        )

        result = stop_session(session.pk)

        self.assertIsNone(result)

    def test_update_heartbeat(self):
        """Heartbeatを更新できる"""

        session = start_session()

        result = update_heartbeat(session.pk)

        self.assertTrue(result)

        session.refresh_from_db()

        self.assertIsNotNone(session.last_heartbeat)

    def test_update_heartbeat_for_stopped_session(self):
        """停止済みセッションのHeartbeatは更新しない"""

        session = MonitoringSession.objects.create(
            status=MonitoringSession.Status.STOPPED
        )

        result = update_heartbeat(session.pk)

        self.assertFalse(result)

        session.refresh_from_db()

        self.assertIsNone(session.last_heartbeat)

    def test_recover_stale_sessions(self):
        """実行中のセッションを異常終了から復旧する"""

        session1 = MonitoringSession.objects.create(
            status=MonitoringSession.Status.RUNNING
        )

        session2 = MonitoringSession.objects.create(
            status=MonitoringSession.Status.RUNNING
        )

        stopped_session = MonitoringSession.objects.create(
            status=MonitoringSession.Status.STOPPED
        )

        before_recovery = timezone.now()

        count = recover_stale_sessions()

        self.assertEqual(count, 2)

        session1.refresh_from_db()
        session2.refresh_from_db()
        stopped_session.refresh_from_db()

        self.assertEqual(
            session1.status,
            MonitoringSession.Status.STOPPED
        )

        self.assertEqual(
            session2.status,
            MonitoringSession.Status.STOPPED
        )

        self.assertGreaterEqual(
            session1.ended_at,
            before_recovery
        )

        self.assertGreaterEqual(
            session2.ended_at,
            before_recovery
        )

        self.assertEqual(
            stopped_session.status,
            MonitoringSession.Status.STOPPED
        )

    def test_recover_stale_sessions_without_running_sessions(self):
        """実行中のセッションがなければ0を返す"""

        count = recover_stale_sessions()

        self.assertEqual(count, 0)



class StorageTests(TestCase):
    """システム監視データ保存のテスト"""

    def setUp(self):
        self.session = MonitoringSession.objects.create(
            status=MonitoringSession.Status.RUNNING
        )

        self.data = {
            "cpu": {
                "usage": 25.5,
            },
            "memory": {
                "percent": 60.0,
                "used": 8.0,
                "total": 16.0,
            },
            "disk": {
                "percent": 50.0,
                "used": 250.0,
                "total": 500.0,
            },
            "network": {
                "bytes_sent": 100000,
                "bytes_recv": 200000,
            },
        }

    def test_save_system_metric(self):
        """監視データをDBに保存できる"""

        metric = save_system_metric(
            self.data,
            self.session.pk
        )

        self.assertIsNotNone(metric.pk)
        self.assertEqual(SystemMetric.objects.count(), 1)

    def test_saved_metric_values(self):
        """保存された監視データの値が正しい"""

        metric = save_system_metric(
            self.data,
            self.session.pk
        )

        self.assertEqual(metric.cpu_usage, 25.5)

        self.assertEqual(metric.memory_percent, 60.0)
        self.assertEqual(metric.memory_used, 8.0)
        self.assertEqual(metric.memory_total, 16.0)

        self.assertEqual(metric.disk_percent, 50.0)
        self.assertEqual(metric.disk_used, 250.0)
        self.assertEqual(metric.disk_total, 500.0)

        self.assertEqual(metric.bytes_sent, 100000)
        self.assertEqual(metric.bytes_recv, 200000)

    def test_metric_session_relationship(self):
        """監視データとセッションが正しく関連付く"""

        metric = save_system_metric(
            self.data,
            self.session.pk
        )

        self.assertEqual(metric.session, self.session)
        self.assertEqual(
            self.session.metrics.count(),
            1
        )

    def test_save_metric_without_session(self):
        """セッションIDがNoneでも監視データを保存できる"""

        metric = save_system_metric(
            self.data,
            None
        )

        self.assertIsNotNone(metric.pk)
        self.assertIsNone(metric.session)


class SystemCollectorTests(SimpleTestCase):
    """SystemCollectorの単体テスト"""

    def setUp(self):
        self.network_data = {
            "cpu": {"usage": 20.0},
            "memory": {
                "percent": 50.0,
                "used": 8.0,
                "total": 16.0,
            },
            "disk": {
                "percent": 40.0,
                "used": 200.0,
                "total": 500.0,
            },
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_initialize(
        self,
        mock_net,
        mock_cpu,
        mock_process
    ):
        """初期値が正しく設定される"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        with patch(
            "monitor.services.collector.time.monotonic",
            return_value=10.0
        ):
            collector = SystemCollector()

        self.assertEqual(collector.previous_sent, 1000)
        self.assertEqual(collector.previous_recv, 2000)
        self.assertEqual(collector.previous_time, 10.0)

    @patch("monitor.services.collector.get_system_info")
    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_collect_network_speed(
        self,
        mock_net,
        mock_cpu,
        mock_process,
        mock_info
    ):
        """ネットワーク速度を正しく計算する"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        mock_info.return_value = {
            **self.network_data,
            "network": {
                "bytes_sent": 3000,
                "bytes_recv": 6000,
            },
        }

        collector = SystemCollector()

        collector.previous_time = 10.0

        with patch(
            "monitor.services.collector.time.monotonic",
            return_value=12.0
        ):
            result = collector.collect()

        # 送信: (3000 - 1000) / 2 = 1000 B/s
        self.assertEqual(
            result["network"]["upload_speed"],
            1000.0
        )

        # 受信: (6000 - 2000) / 2 = 2000 B/s
        self.assertEqual(
            result["network"]["download_speed"],
            2000.0
        )

    @patch("monitor.services.collector.get_system_info")
    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_collect_negative_network_difference(
        self,
        mock_net,
        mock_cpu,
        mock_process,
        mock_info
    ):
        """通信量が減少した場合は速度を0にする"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        mock_info.return_value = {
            **self.network_data,
            "network": {
                "bytes_sent": 500,
                "bytes_recv": 1000,
            },
        }

        collector = SystemCollector()

        collector.previous_time = 10.0

        with patch(
            "monitor.services.collector.time.monotonic",
            return_value=12.0
        ):
            result = collector.collect()

        self.assertEqual(
            result["network"]["upload_speed"],
            0
        )

        self.assertEqual(
            result["network"]["download_speed"],
            0
        )

    @patch("monitor.services.collector.get_system_info")
    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_collect_zero_elapsed_time(
        self,
        mock_net,
        mock_cpu,
        mock_process,
        mock_info
    ):
        """経過時間が0の場合は速度を0にする"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        mock_info.return_value = self.network_data

        collector = SystemCollector()

        collector.previous_time = 10.0

        with patch(
            "monitor.services.collector.time.monotonic",
            return_value=10.0
        ):
            result = collector.collect()

        self.assertEqual(
            result["network"]["upload_speed"],
            0
        )

        self.assertEqual(
            result["network"]["download_speed"],
            0
        )

    @patch("monitor.services.collector.get_system_info")
    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_collect_updates_previous_values(
        self,
        mock_net,
        mock_cpu,
        mock_process,
        mock_info
    ):
        """次回測定用の前回値が更新される"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        mock_info.return_value = {
            **self.network_data,
            "network": {
                "bytes_sent": 3000,
                "bytes_recv": 6000,
            },
        }

        collector = SystemCollector()

        with patch(
            "monitor.services.collector.time.monotonic",
            return_value=12.0
        ):
            collector.collect()

        self.assertEqual(collector.previous_sent, 3000)
        self.assertEqual(collector.previous_recv, 6000)
        self.assertEqual(collector.previous_time, 12.0)

    @patch("monitor.services.collector.get_system_info")
    @patch("monitor.services.collector.psutil.process_iter")
    @patch("monitor.services.collector.psutil.cpu_percent")
    @patch("monitor.services.collector.psutil.net_io_counters")
    def test_collect_adds_timestamp(
        self,
        mock_net,
        mock_cpu,
        mock_process,
        mock_info
    ):
        """取得日時がISO 8601形式で追加される"""

        mock_net.return_value = MagicMock(
            bytes_sent=1000,
            bytes_recv=2000
        )
        mock_process.return_value = []

        mock_info.return_value = self.network_data

        collector = SystemCollector()

        result = collector.collect()

        self.assertIn("timestamp", result)
        self.assertIsInstance(result["timestamp"], str)
        self.assertIn("T", result["timestamp"])

    
    def test_collect_system_info_failure(self):
        """システム情報の取得に失敗した場合、例外が伝播する"""

        collector = SystemCollector()

        with patch(
            "monitor.services.collector.get_system_info",
            side_effect=OSError("System information unavailable")
        ):
            with self.assertRaisesRegex(
                OSError,
                "System information unavailable"
            ):
                collector.collect()



class SystemInfoTests(SimpleTestCase):
    """システム情報取得機能のテスト"""

    @patch("monitor.services.system_info.psutil.cpu_count")
    @patch("monitor.services.system_info.psutil.cpu_percent")
    def test_get_cpu_info(self, mock_percent, mock_count):
        """CPU情報を取得できる"""

        mock_percent.return_value = 25.5
        mock_count.side_effect = [8, 16]

        result = get_cpu_info()

        self.assertEqual(result["usage"], 25.5)
        self.assertEqual(result["core_count"], 8)
        self.assertEqual(result["logical_count"], 16)

    @patch("monitor.services.system_info.psutil.virtual_memory")
    def test_get_memory_info(self, mock_memory):
        """メモリ情報を取得できる"""

        mock_memory.return_value = SimpleNamespace(
            total=16_000,
            used=8_000,
            available=8_000,
            percent=50.0,
        )

        result = get_memory_info()

        self.assertEqual(result["total"], 16_000)
        self.assertEqual(result["used"], 8_000)
        self.assertEqual(result["available"], 8_000)
        self.assertEqual(result["percent"], 50.0)

    @patch("monitor.services.system_info.psutil.disk_usage")
    @patch("monitor.services.system_info.os.environ.get")
    def test_get_disk_info(self, mock_env, mock_disk):
        """システムドライブの情報を取得できる"""

        mock_env.return_value = "C:"

        mock_disk.return_value = SimpleNamespace(
            total=500_000,
            used=200_000,
            free=300_000,
            percent=40.0,
        )

        result = get_disk_info()

        self.assertEqual(result["total"], 500_000)
        self.assertEqual(result["used"], 200_000)
        self.assertEqual(result["free"], 300_000)
        self.assertEqual(result["percent"], 40.0)

        mock_disk.assert_called_once_with("C:\\")

    @patch("monitor.services.system_info.psutil.net_io_counters")
    def test_get_network_info(self, mock_network):
        """ネットワーク通信量を取得できる"""

        mock_network.return_value = SimpleNamespace(
            bytes_sent=100_000,
            bytes_recv=200_000,
        )

        result = get_network_info()

        self.assertEqual(result["bytes_sent"], 100_000)
        self.assertEqual(result["bytes_recv"], 200_000)

    @patch("monitor.services.system_info.psutil.net_io_counters")
    def test_get_network_info_when_none(self, mock_network):
        """ネットワーク情報がNoneの場合は0を返す"""

        mock_network.return_value = None

        result = get_network_info()

        self.assertEqual(result["bytes_sent"], 0)
        self.assertEqual(result["bytes_recv"], 0)

    @patch("monitor.services.system_info.psutil.process_iter")
    def test_get_process_info(self, mock_process_iter):
        """プロセス情報を取得できる"""

        process = MagicMock()

        process.info = {
            "pid": 1234,
            "name": "test.exe",
            "cpu_percent": 10.5,
            "memory_info": SimpleNamespace(rss=50_000),
        }

        mock_process_iter.return_value = [process]

        result = get_process_info()

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["pid"], 1234)
        self.assertEqual(result[0]["name"], "test.exe")
        self.assertEqual(result[0]["cpu_percent"], 10.5)
        self.assertEqual(result[0]["memory_used"], 50_000)

        mock_process_iter.assert_called_once_with(
            ["pid", "name", "memory_info", "cpu_percent"]
        )

    
    @patch("monitor.services.system_info.psutil.process_iter")
    def test_get_process_info_skips_access_denied(
        self,
        mock_process_iter
    ):
        """アクセス拒否されたプロセスをスキップする"""

        valid_process = MagicMock()
        valid_process.info = {
            "pid": 1234,
            "name": "test.exe",
            "cpu_percent": 10.0,
            "memory_info": SimpleNamespace(rss=50_000),
        }

        # info属性へのアクセス時に例外を発生させる
        class DeniedProcess:
            @property
            def info(self):
                raise psutil.AccessDenied(pid=5678)

        denied_process = DeniedProcess()

        mock_process_iter.return_value = [
            valid_process,
            denied_process,
        ]

        result = get_process_info()

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["pid"], 1234)

    @patch("monitor.services.system_info.get_process_info")
    @patch("monitor.services.system_info.get_network_info")
    @patch("monitor.services.system_info.get_disk_info")
    @patch("monitor.services.system_info.get_memory_info")
    @patch("monitor.services.system_info.get_cpu_info")
    def test_get_system_info(
        self,
        mock_cpu,
        mock_memory,
        mock_disk,
        mock_network,
        mock_process,
    ):
        """全システム情報を統合して取得できる"""

        mock_cpu.return_value = {"usage": 20.0}
        mock_memory.return_value = {"percent": 50.0}
        mock_disk.return_value = {"percent": 40.0}
        mock_network.return_value = {
            "bytes_sent": 1000,
            "bytes_recv": 2000,
        }
        mock_process.return_value = [
            {"pid": 1234, "name": "test.exe"}
        ]

        result = get_system_info()

        self.assertEqual(result["cpu"]["usage"], 20.0)
        self.assertEqual(result["memory"]["percent"], 50.0)
        self.assertEqual(result["disk"]["percent"], 40.0)
        self.assertEqual(result["network"]["bytes_sent"], 1000)
        self.assertEqual(len(result["processes"]), 1)



class SystemMonitorConsumerTests(SimpleTestCase):
    """WebSocket Consumerのテスト"""

    def setUp(self):
        self.application = URLRouter([
            path(
                "ws/monitor/",
                SystemMonitorConsumer.as_asgi()
            )
        ])

    async def test_connect_starts_monitoring(self):
        """WebSocket接続時に監視を開始する"""

        with patch(
            "monitor.consumers.start_monitoring",
            new_callable=AsyncMock
        ) as mock_start:

            mock_start.return_value = 1

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()

            self.assertTrue(connected)
            mock_start.assert_awaited_once()

            await communicator.disconnect()

    async def test_disconnect_stops_monitoring(self):
        """WebSocket切断時に監視停止処理を呼び出す"""

        with patch(
            "monitor.consumers.start_monitoring",
            new_callable=AsyncMock
        ) as mock_start, patch(
            "monitor.consumers.stop_monitoring",
            new_callable=AsyncMock
        ) as mock_stop:

            mock_start.return_value = 1

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()
            self.assertTrue(connected)

            channel_name = mock_start.await_args.args[0]

            await communicator.disconnect()

            mock_stop.assert_awaited_once_with(channel_name)


    async def test_receive_heartbeat(self):
        """Heartbeat受信時に更新処理を呼び出す"""

        import asyncio

        heartbeat_received = asyncio.Event()

        async def heartbeat_side_effect(channel_name):
            heartbeat_received.set()

        with patch(
            "monitor.consumers.start_monitoring",
            new_callable=AsyncMock
        ) as mock_start, patch(
            "monitor.consumers.update_client_heartbeat",
            new_callable=AsyncMock,
            side_effect=heartbeat_side_effect
        ) as mock_heartbeat:

            mock_start.return_value = 1

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()
            self.assertTrue(connected)

            channel_name = mock_start.await_args.args[0]

            await communicator.send_json_to({
                "type": "heartbeat"
            })

            # Consumer側のHeartbeat処理が完了するまで待つ
            await asyncio.wait_for(
                heartbeat_received.wait(),
                timeout=1.0
            )

            mock_heartbeat.assert_awaited_once_with(
                channel_name
            )

            await communicator.disconnect()


    async def test_system_update(self):
        """監視データをJSON形式で送信する"""

        with patch(
            "monitor.consumers.start_monitoring",
            new_callable=AsyncMock
        ) as mock_start, patch(
            "monitor.consumers.stop_monitoring",
            new_callable=AsyncMock
        ):

            mock_start.return_value = 1

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()
            self.assertTrue(connected)

            data = {
                "cpu": {"usage": 25.5},
                "memory": {"percent": 50.0}
            }

            channel_layer = get_channel_layer()

            await channel_layer.group_send(
                "system_monitor",
                {
                    "type": "system.update",
                    "data": data
                }
            )

            result = await communicator.receive_json_from()

            self.assertEqual(result, data)

            await communicator.disconnect()

    async def test_monitor_timeout(self):
        """タイムアウト時にコード4000で切断する"""

        with patch(
            "monitor.consumers.start_monitoring",
            new_callable=AsyncMock
        ) as mock_start, patch(
            "monitor.consumers.stop_monitoring",
            new_callable=AsyncMock
        ):

            mock_start.return_value = 1

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()
            self.assertTrue(connected)

            channel_name = mock_start.await_args.args[0]

            channel_layer = get_channel_layer()

            await channel_layer.send(
                channel_name,
                {
                    "type": "monitor.timeout"
                }
            )

            result = await communicator.receive_output()

            self.assertEqual(result["type"], "websocket.close")
            self.assertEqual(result["code"], 4000)

            await communicator.disconnect()



class LiveMonitorTests(SimpleTestCase):
    """live_monitorの非同期監視処理をテスト"""

    async def wait_forever(self, session_id):
        """キャンセルされるまで監視タスクを待機させる"""
        await asyncio.Future()

    def reset_monitor_state(self):
        """モジュール内の共有状態を初期化する"""
        live_monitor._clients.clear()
        live_monitor._monitor_task = None
        live_monitor._session_id = None
        # テストごとのイベントループに対応するためロックを再生成
        live_monitor._monitor_lock = asyncio.Lock()

    async def test_start_monitoring(self):
        """最初の接続で監視タスクを開始する"""

        self.reset_monitor_state()

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ), patch(
            "monitor.services.live_monitor.start_session",
            return_value=SimpleNamespace(pk=123)
        ) as mock_start, patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ) as mock_loop:

            try:
                result = await live_monitor.start_monitoring(
                    "client-1"
                )

                self.assertEqual(result, 123)

                self.assertIn(
                    "client-1",
                    live_monitor._clients
                )

                mock_start.assert_called_once()

                task = live_monitor._monitor_task

                self.assertIsNotNone(task)

                await asyncio.sleep(0)

                mock_loop.assert_awaited_once_with(123)

            finally:
                await live_monitor.stop_monitoring("client-1")

            self.assertTrue(task.cancelled())
            mock_stop.assert_called_once_with(123)

    async def test_multiple_clients_share_monitor_task(self):
        """複数クライアントで監視タスクを共有する"""

        self.reset_monitor_state()

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ), patch(
            "monitor.services.live_monitor.start_session",
            return_value=SimpleNamespace(pk=123)
        ) as mock_start, patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ) as mock_loop:

            try:
                await live_monitor.start_monitoring("client-1")

                first_task = live_monitor._monitor_task

                await live_monitor.start_monitoring("client-2")

                second_task = live_monitor._monitor_task

                # 監視タスクが共有されている
                self.assertIs(first_task, second_task)

                # セッション開始は1回だけ
                mock_start.assert_called_once()

                await asyncio.sleep(0)

                mock_loop.assert_awaited_once_with(123)

                # 1つ目のクライアントを切断
                await live_monitor.stop_monitoring("client-1")

                # 2つ目が接続中なので監視は継続
                self.assertIs(
                    live_monitor._monitor_task,
                    first_task
                )

                self.assertNotIn(
                    "client-1",
                    live_monitor._clients
                )

                self.assertIn(
                    "client-2",
                    live_monitor._clients
                )

                mock_stop.assert_not_called()

                # 最後のクライアントを切断
                await live_monitor.stop_monitoring("client-2")

                self.assertTrue(first_task.cancelled())

                self.assertIsNone(
                    live_monitor._monitor_task
                )

                self.assertIsNone(
                    live_monitor._session_id
                )

                self.assertEqual(
                    len(live_monitor._clients),
                    0
                )

                mock_stop.assert_called_once_with(123)

            finally:
                # 例外発生時も共有状態を残さない
                if "client-1" in live_monitor._clients:
                    await live_monitor.stop_monitoring("client-1")

                if "client-2" in live_monitor._clients:
                    await live_monitor.stop_monitoring("client-2")

    async def test_last_client_disconnect_stops_monitoring(self):
        """最後のクライアント切断で監視を停止する"""

        self.reset_monitor_state()

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ), patch(
            "monitor.services.live_monitor.start_session",
            return_value=SimpleNamespace(pk=123)
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ) as mock_loop:

            try:
                await live_monitor.start_monitoring("client-1")

                await asyncio.sleep(0)

                task = live_monitor._monitor_task

                self.assertIsNotNone(task)
                self.assertFalse(task.done())

                mock_loop.assert_awaited_once_with(123)

                # 最後のクライアントを切断
                await live_monitor.stop_monitoring("client-1")

                # タスクがキャンセルされている
                self.assertTrue(task.cancelled())

                self.assertIsNone(
                    live_monitor._monitor_task
                )

                self.assertIsNone(
                    live_monitor._session_id
                )

                self.assertEqual(
                    len(live_monitor._clients),
                    0
                )

                mock_stop.assert_called_once_with(123)

            finally:
                if "client-1" in live_monitor._clients:
                    await live_monitor.stop_monitoring("client-1")

    

    async def test_restart_after_monitor_task_finished(self):
        """監視タスク終了後、新しい接続で監視を再起動できる"""

        self.reset_monitor_state()

        # 前回の監視タスクが異常終了した状態を再現
        async def failed_monitor():
            raise RuntimeError("Previous monitor failed")

        previous_task = asyncio.create_task(failed_monitor())

        with self.assertRaises(RuntimeError):
            await previous_task

        live_monitor._monitor_task = previous_task
        live_monitor._session_id = 122

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ) as mock_recover, patch(
            "monitor.services.live_monitor.start_session",
            return_value=SimpleNamespace(pk=123)
        ) as mock_start, patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ) as mock_loop:

            try:
                # 新しいクライアントから監視を開始
                session_id = await live_monitor.start_monitoring(
                    "client-2"
                )

                self.assertEqual(session_id, 123)

                # 古いセッションの復旧確認と新規セッション開始
                mock_recover.assert_called_once()
                mock_start.assert_called_once()

                # 新しい監視タスクが作成された
                new_task = live_monitor._monitor_task

                self.assertIsNot(new_task, previous_task)
                self.assertFalse(new_task.done())

                # 新しいクライアントが登録された
                self.assertIn(
                    "client-2",
                    live_monitor._clients
                )

                await asyncio.sleep(0)

                mock_loop.assert_awaited_once_with(123)

            finally:
                if "client-2" in live_monitor._clients:
                    await live_monitor.stop_monitoring("client-2")

            self.assertTrue(new_task.cancelled())
            mock_stop.assert_called_once_with(123)

        self.reset_monitor_state()

    
    async def test_concurrent_clients_share_single_monitor_task(self):
        """10クライアントが同時接続しても監視タスクは1つだけ作成される"""

        self.reset_monitor_state()

        client_names = [
            f"client-{i}"
            for i in range(10)
        ]

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ) as mock_recover, patch(
            "monitor.services.live_monitor.start_session",
            return_value=SimpleNamespace(pk=123)
        ) as mock_start, patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ) as mock_loop:

            try:
                # 10クライアントから同時に接続
                results = await asyncio.gather(
                    *[
                        live_monitor.start_monitoring(name)
                        for name in client_names
                    ]
                )

                # 全クライアントが同じセッションIDを取得
                self.assertEqual(results, [123] * 10)

                # 全クライアントが登録されている
                self.assertEqual(
                    len(live_monitor._clients),
                    10
                )

                for name in client_names:
                    self.assertIn(
                        name,
                        live_monitor._clients
                    )

                # セッション作成と復旧処理はそれぞれ1回だけ
                mock_recover.assert_called_once()
                mock_start.assert_called_once()

                # 監視タスクが1つだけ作成されている
                task = live_monitor._monitor_task

                self.assertIsNotNone(task)

                await asyncio.sleep(0)

                mock_loop.assert_awaited_once_with(123)

                # すべてのクライアントが同じタスクを共有
                self.assertIs(
                    live_monitor._monitor_task,
                    task
                )

                # 途中のクライアントを切断しても監視は継続
                await live_monitor.stop_monitoring(
                    client_names[0]
                )

                self.assertIs(
                    live_monitor._monitor_task,
                    task
                )

                self.assertFalse(task.done())

                mock_stop.assert_not_called()

            finally:
                # 登録されているクライアントをすべて切断
                for name in client_names:
                    if name in live_monitor._clients:
                        await live_monitor.stop_monitoring(name)

            # 最後の切断で監視タスクとセッションが終了
            self.assertTrue(task.cancelled())

            self.assertIsNone(live_monitor._monitor_task)
            self.assertIsNone(live_monitor._session_id)

            self.assertEqual(len(live_monitor._clients), 0)

            mock_stop.assert_called_once_with(123)

    
    async def test_reconnect_during_stopping(self):
        """監視停止中の再接続で新しいセッションが正常に開始される"""

        self.reset_monitor_state()

        stop_started = asyncio.Event()
        allow_stop = asyncio.Event()

        stop_task = None
        reconnect_task = None

        with patch(
            "monitor.services.live_monitor.recover_stale_sessions",
            return_value=0
        ), patch(
            "monitor.services.live_monitor.start_session",
            side_effect=[
                SimpleNamespace(pk=123),
                SimpleNamespace(pk=456),
            ]
        ) as mock_start, patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=self.wait_forever
        ), patch(
            "monitor.services.live_monitor.database_sync_to_async"
        ) as mock_db_async:

            # DB処理をテスト内で制御する
            def fake_database_sync_to_async(func):

                async def execute(*args, **kwargs):

                    if func is mock_stop:
                        stop_started.set()
                        await allow_stop.wait()

                    return func(*args, **kwargs)

                return execute

            mock_db_async.side_effect = fake_database_sync_to_async

            try:
                # client-1が接続
                session_id = await live_monitor.start_monitoring(
                    "client-1"
                )

                self.assertEqual(session_id, 123)

                old_task = live_monitor._monitor_task

                await asyncio.sleep(0)

                # client-1を切断して停止処理を開始
                stop_task = asyncio.create_task(
                    live_monitor.stop_monitoring("client-1")
                )

                # DBの停止処理に到達するまで待機
                await asyncio.wait_for(
                    stop_started.wait(),
                    timeout=2
                )

                # 停止処理中にclient-2が接続要求
                reconnect_task = asyncio.create_task(
                    live_monitor.start_monitoring("client-2")
                )

                await asyncio.sleep(0)

                # 停止処理中なので接続処理は完了しない
                self.assertFalse(reconnect_task.done())

                # 古いセッションの停止を許可
                allow_stop.set()

                await stop_task

                # 新しいセッションの開始を待つ
                new_session_id = await reconnect_task

                self.assertEqual(new_session_id, 456)

                # セッション開始は2回
                self.assertEqual(mock_start.call_count, 2)

                # 古いセッションだけが停止されている
                mock_stop.assert_called_once_with(123)

                # 新しい監視タスクが作成されている
                new_task = live_monitor._monitor_task

                self.assertIsNotNone(new_task)
                self.assertIsNot(old_task, new_task)

                # 新しいセッションが現在の状態になっている
                self.assertEqual(
                    live_monitor._session_id,
                    456
                )

                self.assertIn(
                    "client-2",
                    live_monitor._clients
                )

            finally:
                # 停止処理が待機したままにならないようにする
                allow_stop.set()

                if stop_task is not None and not stop_task.done():
                    await stop_task

                if reconnect_task is not None and not reconnect_task.done():
                    await reconnect_task

                if "client-2" in live_monitor._clients:
                    await live_monitor.stop_monitoring("client-2")


        
    async def test_old_monitor_exception_does_not_affect_new_session(self):
        """古い監視タスクの異常終了が新しいセッションに影響しない"""

        self.reset_monitor_state()

        stop_started = asyncio.Event()
        allow_stop = asyncio.Event()

        new_task = None
        old_task = None

        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ) as mock_collector, patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=None
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async"
        ) as mock_db_async:

            # 古い監視タスクで例外を発生させる
            mock_collector.return_value.collect.side_effect = (
                RuntimeError("Old monitor failure")
            )

            # DB停止処理を意図的に待機させる
            def fake_database_sync_to_async(func):

                async def execute(*args, **kwargs):

                    if func is mock_stop:
                        stop_started.set()
                        await allow_stop.wait()

                    return func(*args, **kwargs)

                return execute

            mock_db_async.side_effect = fake_database_sync_to_async

            try:
                # 新しい監視タスクを作成
                new_task = asyncio.create_task(
                    self.wait_forever(456)
                )

                live_monitor._monitor_task = new_task
                live_monitor._session_id = 456

                live_monitor._clients["client-new"] = (
                    asyncio.get_running_loop().time()
                )

                await asyncio.sleep(0)

                # 古いSession #123の監視タスクを実行
                old_task = asyncio.create_task(
                    live_monitor.monitor_loop(123)
                )

                # 古いタスクの例外処理がDB停止処理に到達するまで待機
                await asyncio.wait_for(
                    stop_started.wait(),
                    timeout=2
                )

                # 新しいセッションの状態が維持されていることを確認
                self.assertIs(
                    live_monitor._monitor_task,
                    new_task
                )

                self.assertEqual(
                    live_monitor._session_id,
                    456
                )

                self.assertIn(
                    "client-new",
                    live_monitor._clients
                )

                self.assertFalse(new_task.done())

                # 古いセッションの停止を許可
                allow_stop.set()

                await old_task

                # 停止対象は古いSession #123だけ
                mock_stop.assert_called_once_with(123)

                # 古いタスク終了後も新しいセッションは維持
                self.assertIs(
                    live_monitor._monitor_task,
                    new_task
                )

                self.assertEqual(
                    live_monitor._session_id,
                    456
                )

                self.assertFalse(new_task.done())

            finally:
                allow_stop.set()

                if old_task is not None and not old_task.done():
                    await old_task

                if new_task is not None and not new_task.done():
                    new_task.cancel()

                    try:
                        await new_task
                    except asyncio.CancelledError:
                        pass

                self.reset_monitor_state()

    async def test_update_heartbeat_returns_false_for_unknown_client(self):
        result = await live_monitor.update_client_heartbeat(
            "unknown-client"
        )

        self.assertFalse(result)
        self.assertNotIn("unknown-client", live_monitor._clients)






class LiveMonitorLoopTests(SimpleTestCase):
    """monitor_loopのタイムアウト処理をテスト"""

    def reset_monitor_state(self):
        live_monitor._clients.clear()
        live_monitor._monitor_task = None
        live_monitor._session_id = None

    def immediate_database_call(self, func):
        """DB処理をテスト内で即時実行する非同期ラッパー"""
        async def wrapper(*args, **kwargs):
            return func(*args, **kwargs)
        return wrapper

    async def test_monitor_timeout(self):
        """Heartbeatタイムアウト時にクライアントを切断する"""

        self.reset_monitor_state()

        # タイムアウト済みのクライアントを登録
        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
            - live_monitor.HEARTBEAT_TIMEOUT
            - 1
        )

        live_monitor._session_id = 123
        live_monitor._monitor_task = asyncio.current_task()

        # チャネルレイヤーのモック
        mock_channel_layer = MagicMock()
        mock_channel_layer.send = AsyncMock()

        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):

            await live_monitor.monitor_loop(123)

        # クライアントが削除されている
        self.assertNotIn("client-1", live_monitor._clients)

        # タイムアウト通知が送信されている
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # セッションが停止されている
        mock_stop.assert_called_once_with(123)

        # 監視状態がリセットされている
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)
        self.assertEqual(len(live_monitor._clients), 0)

        self.reset_monitor_state()

    async def test_monitor_timeout_notification_failure(self):
        """タイムアウト通知に失敗してもセッションを停止する"""

        self.reset_monitor_state()

        # タイムアウト済みクライアント
        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
            - live_monitor.HEARTBEAT_TIMEOUT
            - 1
        )

        live_monitor._session_id = 123
        live_monitor._monitor_task = asyncio.current_task()

        mock_channel_layer = MagicMock()
        mock_channel_layer.send = AsyncMock(
            side_effect=RuntimeError("Notification failed")
        )

        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):

            await live_monitor.monitor_loop(123)

        # 通知は失敗している
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # 通知失敗後もセッション停止処理が実行される
        mock_stop.assert_called_once_with(123)

        # クライアントと監視状態が整理されている
        self.assertEqual(len(live_monitor._clients), 0)
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()


    async def test_save_metric_every_five_collections(self):
        """監視データを5回取得するごとにDBへ保存する"""

        self.reset_monitor_state()

        # 接続中のクライアントを用意
        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )

        # 5回目のsleep後にクライアントを切断する
        sleep_count = 0

        async def mock_sleep(seconds):
            nonlocal sleep_count
            sleep_count += 1

            if sleep_count == 5:
                live_monitor._clients.clear()

        test_data = {
            "cpu": {"usage": 10.0},
            "memory": {"percent": 40.0},
            "disk": {"percent": 50.0},
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

        mock_channel_layer = MagicMock()
        mock_channel_layer.group_send = AsyncMock()

        mock_collector = MagicMock()
        mock_collector.collect.return_value = test_data

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.save_system_metric"
        ) as mock_save, patch(
            "monitor.services.live_monitor.stop_session"
        ), patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ), patch(
            "monitor.services.live_monitor.asyncio.sleep",
            side_effect=mock_sleep
        ):

            await live_monitor.monitor_loop(123)

        # データ取得は5回
        self.assertEqual(
            mock_collector.collect.call_count, 5
        )

        # DB保存は1回
        mock_save.assert_called_once_with(
            test_data, 123
        )

        # WebSocket配信は5回
        self.assertEqual(
            mock_channel_layer.group_send.await_count, 5
        )

        # sleepも5回
        self.assertEqual(sleep_count, 5)

        self.reset_monitor_state()

    

    async def test_monitor_loop_collector_failure(self):
        """Collectorの例外発生時にセッションを停止する"""

        self.reset_monitor_state()

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )
        live_monitor._monitor_task = asyncio.current_task()
        live_monitor._session_id = 123

        mock_collector = MagicMock()
        mock_collector.collect.side_effect = OSError(
            "System information unavailable"
        )

        mock_channel_layer = MagicMock()
        mock_channel_layer.send = AsyncMock()
        mock_channel_layer.group_send = AsyncMock()

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):

            await live_monitor.monitor_loop(123)

        # Collectorは1回呼び出される
        mock_collector.collect.assert_called_once()

        # WebSocketへのデータ配信は行われない
        mock_channel_layer.group_send.assert_not_awaited()

        # クライアントに切断通知が送信される
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # セッションが停止される
        mock_stop.assert_called_once_with(123)

        # 監視状態がリセットされる
        self.assertEqual(len(live_monitor._clients), 0)
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()

    async def test_session_stop_failure_is_handled(self):
        """異常終了後のセッション停止に失敗しても例外を外部に漏らさない"""

        self.reset_monitor_state()

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )
        live_monitor._monitor_task = asyncio.current_task()
        live_monitor._session_id = 123

        mock_collector = MagicMock()
        mock_collector.collect.side_effect = OSError(
            "System information unavailable"
        )

        mock_channel_layer = MagicMock()
        mock_channel_layer.send = AsyncMock()
        mock_channel_layer.group_send = AsyncMock()

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session",
            side_effect=RuntimeError("Session stop failed")
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):
            await live_monitor.monitor_loop(123)

        # セッション停止処理が実行された
        mock_stop.assert_called_once_with(123)

        # 停止失敗後もクライアントへの通知が実行された
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # 監視状態がリセットされている
        self.assertEqual(len(live_monitor._clients), 0)
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()

    
    async def test_database_save_failure_continues_monitoring(self):
        """DB保存に失敗しても監視を継続する"""

        self.reset_monitor_state()

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )

        mock_collector = MagicMock()
        mock_collector.collect.return_value = {
            "cpu": {"usage": 10.0},
            "memory": {"percent": 40.0},
            "disk": {"percent": 50.0},
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

        mock_channel_layer = MagicMock()
        mock_channel_layer.group_send = AsyncMock()

        sleep_count = 0

        async def mock_sleep(seconds):
            nonlocal sleep_count
            sleep_count += 1

            # 6回目のsleep後に監視を終了させる
            if sleep_count == 6:
                live_monitor._clients.clear()

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.save_system_metric",
            side_effect=OSError("Database write failed")
        ) as mock_save, patch(
            "monitor.services.live_monitor.stop_session"
        ), patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ), patch(
            "monitor.services.live_monitor.asyncio.sleep",
            side_effect=mock_sleep
        ):

            await live_monitor.monitor_loop(123)

        # 6回監視データを取得できた
        self.assertEqual(
            mock_collector.collect.call_count, 6
        )

        # WebSocket配信も6回実行された
        self.assertEqual(
            mock_channel_layer.group_send.await_count, 6
        )

        # 5回目のデータ保存は失敗した
        mock_save.assert_called_once()

        # 6回目まで監視が継続した
        self.assertEqual(sleep_count, 6)

        self.reset_monitor_state()


    async def test_websocket_send_failure_stops_monitoring(self):
        """WebSocket配信に失敗した場合、監視を停止する"""
        self.reset_monitor_state()

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )

        # 現在のタスクを監視タスクとして登録
        live_monitor._monitor_task = asyncio.current_task()
        live_monitor._session_id = 123

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )

        mock_collector = MagicMock()
        mock_collector.collect.return_value = {
            "cpu": {"usage": 10.0},
            "memory": {"percent": 40.0},
            "disk": {"percent": 50.0},
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

        mock_channel_layer = MagicMock()

        # WebSocket配信で例外を発生させる
        mock_channel_layer.group_send = AsyncMock(
            side_effect=OSError("WebSocket send failed")
        )

        # 異常終了時の通知は成功させる
        mock_channel_layer.send = AsyncMock()

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):

            await live_monitor.monitor_loop(123)

        # Collectorは1回実行された
        mock_collector.collect.assert_called_once()

        # WebSocket配信も1回試行された
        mock_channel_layer.group_send.assert_awaited_once()

        # クライアントにタイムアウト通知が送られた
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # セッション停止処理が1回実行された
        mock_stop.assert_called_once_with(123)

        # 接続情報と監視状態がクリアされた
        self.assertEqual(live_monitor._clients, {})
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()

    async def test_disconnect_notification_failure_is_handled(self):
        """異常終了時の切断通知に失敗しても処理を継続する"""

        self.reset_monitor_state()

        live_monitor._clients["client-1"] = (
            live_monitor.time.monotonic()
        )
        live_monitor._monitor_task = asyncio.current_task()
        live_monitor._session_id = 123

        mock_collector = MagicMock()
        mock_collector.collect.return_value = {
            "cpu": {"usage": 10.0},
            "memory": {"percent": 40.0},
            "disk": {"percent": 50.0},
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

        mock_channel_layer = MagicMock()

        # データ配信で異常終了させる
        mock_channel_layer.group_send = AsyncMock(
            side_effect=OSError("WebSocket send failed")
        )

        # 異常終了後の切断通知でも失敗させる
        mock_channel_layer.send = AsyncMock(
            side_effect=RuntimeError("Disconnect notification failed")
        )

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ):

            await live_monitor.monitor_loop(123)

        # データ配信が1回実行された
        mock_channel_layer.group_send.assert_awaited_once()

        # 切断通知も1回試行された
        mock_channel_layer.send.assert_awaited_once_with(
            "client-1",
            {"type": "monitor.timeout"}
        )

        # セッション停止処理が実行された
        mock_stop.assert_called_once_with(123)

        # 通知に失敗しても監視状態は整理されている
        self.assertEqual(live_monitor._clients, {})
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()


    async def test_one_client_timeout_does_not_stop_other_client(self):
        """一方のHeartbeatがタイムアウトしても他方の監視は継続する"""

        self.reset_monitor_state()

        # client-1は正常、client-2は30秒以上Heartbeatがない状態
        live_monitor._clients["client-1"] = 100
        live_monitor._clients["client-2"] = 0

        mock_collector = MagicMock()
        mock_collector.collect.return_value = {
            "cpu": {"usage": 10.0},
            "memory": {"percent": 40.0},
            "disk": {"percent": 50.0},
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

        mock_channel_layer = MagicMock()
        mock_channel_layer.group_send = AsyncMock()
        mock_channel_layer.send = AsyncMock()

        sleep_count = 0

        async def mock_sleep(seconds):
            nonlocal sleep_count
            sleep_count += 1

            if sleep_count == 1:
                # client-1のHeartbeatを更新
                await live_monitor.update_client_heartbeat(
                    "client-1"
                )

            elif sleep_count == 2:
                # テスト終了のためclient-1も切断
                live_monitor._clients.clear()

        with patch(
            "monitor.services.live_monitor.SystemCollector",
            return_value=mock_collector
        ), patch(
            "monitor.services.live_monitor.get_channel_layer",
            return_value=mock_channel_layer
        ), patch(
            "monitor.services.live_monitor.time.monotonic",
            return_value=101
        ), patch(
            "monitor.services.live_monitor.stop_session"
        ) as mock_stop, patch(
            "monitor.services.live_monitor.database_sync_to_async",
            side_effect=self.immediate_database_call
        ), patch(
            "monitor.services.live_monitor.asyncio.sleep",
            side_effect=mock_sleep
        ):

            await live_monitor.monitor_loop(123)

        # client-2だけがタイムアウト通知を受け取る
        mock_channel_layer.send.assert_awaited_once_with(
            "client-2",
            {"type": "monitor.timeout"}
        )

        # client-1が残っている間、監視データを2回配信
        self.assertEqual(
            mock_channel_layer.group_send.await_count,
            2
        )

        self.assertEqual(
            mock_collector.collect.call_count,
            2
        )

        # 最後にclient-1も切断され、監視が終了
        self.assertEqual(sleep_count, 2)
        mock_stop.assert_called_once_with(123)

        self.assertEqual(live_monitor._clients, {})
        self.assertIsNone(live_monitor._monitor_task)
        self.assertIsNone(live_monitor._session_id)

        self.reset_monitor_state()


class DatabaseIntegrityTests(TestCase):
    """監視セッションと監視データのDB整合性テスト"""

    def setUp(self):
        self.data = {
            "cpu": {
                "usage": 25.5,
            },
            "memory": {
                "percent": 60.0,
                "used": 6.0,
                "total": 10.0,
            },
            "disk": {
                "percent": 70.0,
                "used": 350.0,
                "total": 500.0,
            },
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000,
            },
        }

    def test_metric_is_linked_to_correct_session(self):
        """監視データが正しいセッションに紐付くこと"""

        session = start_session()

        metric = save_system_metric(
            self.data,
            session.id
        )

        # 外部キーが正しいこと
        self.assertEqual(metric.session_id, session.id)

        # セッション側から監視データを取得できること
        self.assertEqual(session.metrics.count(), 1)

        self.assertEqual(
            session.metrics.first().id,
            metric.id
        )

    def test_metric_remains_after_session_stopped(self):
        """セッション停止後も監視データが残ること"""

        session = start_session()

        metric = save_system_metric(
            self.data,
            session.id
        )

        stopped_session = stop_session(session.id)

        stopped_session.refresh_from_db()
        metric.refresh_from_db()

        # セッションが停止していること
        self.assertEqual(
            stopped_session.status,
            MonitoringSession.Status.STOPPED
        )

        self.assertIsNotNone(stopped_session.ended_at)

        # 監視データが残っていること
        self.assertTrue(
            SystemMetric.objects.filter(pk=metric.pk).exists()
        )

        # 外部キーの関連付けが維持されていること
        self.assertEqual(
            metric.session_id,
            session.id
        )

    def test_session_deletion_preserves_metric(self):
        """セッション削除後も監視データが残ること"""

        session = start_session()

        metric = save_system_metric(
            self.data,
            session.id
        )

        session.delete()

        metric.refresh_from_db()

        # 監視データが削除されていないこと
        self.assertTrue(
            SystemMetric.objects.filter(pk=metric.pk).exists()
        )

        # SET_NULLにより外部キーがNULLになること
        self.assertIsNone(metric.session_id)




class SystemMonitorIntegrationTests(TransactionTestCase):
    """WebSocketとDBを連携させた統合テスト"""

    def setUp(self):
        self.application = URLRouter([
            path(
                "ws/monitor/",
                SystemMonitorConsumer.as_asgi()
            )
        ])

        live_monitor._clients.clear()
        live_monitor._monitor_task = None
        live_monitor._session_id = None

    async def test_websocket_connection_creates_session(self):
        """WebSocket接続時にDBへ監視セッションを作成する"""

        with patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock
        ) as mock_loop:

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()

            try:
                self.assertTrue(connected)

                # DBからRUNNINGセッションを取得
                def debug_session():
                    from django.db import connection

                    print("検索側DB:", connection.settings_dict["NAME"])

                    sessions = list(
                        MonitoringSession.objects.values("id", "status")
                    )

                    print("DB内のセッション:", sessions)

                    return MonitoringSession.objects.get(
                        pk=live_monitor._session_id
                    )


                session = await database_sync_to_async(debug_session)()


                
                self.assertIsNotNone(session.pk)

                # セッションIDが一致することを確認
                self.assertEqual(
                    live_monitor._session_id,
                    session.pk
                )

                # 監視タスクの開始を確認
                mock_loop.assert_awaited_once_with(
                    session.pk
                )

            finally:
                await communicator.disconnect()

        # 切断後のセッション状態を確認
        session = await database_sync_to_async(
            MonitoringSession.objects.get
        )(pk=session.pk)

        
        self.assertEqual(
            session.status,
            MonitoringSession.Status.STOPPED
        )
        self.assertIsNotNone(session.ended_at)


    async def test_websocket_receives_system_metrics(self):
        """WebSocket経由で監視データを受信できる"""

        expected_data = {
            "cpu_usage": 25.5,
            "memory_percent": 60.0,
            "memory_used": 6.0,
            "memory_total": 10.0,
            "disk_percent": 70.0,
            "disk_used": 350.0,
            "disk_total": 500.0,
            "bytes_sent": 1000,
            "bytes_recv": 2000,
        }

        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ) as mock_collector:

            mock_collector.return_value.collect.return_value = (
                expected_data
            )

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()

            try:
                self.assertTrue(connected)

                # WebSocketからデータを受信
                received_message = await communicator.receive_from(
                    timeout=3
                )

                received_data = json.loads(received_message)

                print("Collector呼び出し回数:",
                mock_collector.return_value.collect.call_count)

                print("受信データ:", received_data)

                # 受信データの内容を検証
                self.assertEqual(
                    received_data,
                    expected_data
                )

                # Collectorが実際に呼び出されたことを確認
                self.assertGreater(
                    mock_collector.return_value.collect.call_count,
                    0
                )

            finally:
                await communicator.disconnect()

    async def test_system_metric_saved_after_five_collections(self):
        """5回のデータ取得後にDBへ1件保存される"""

        expected_data = {
            "cpu": {
                "usage": 25.5
            },
            "memory": {
                "percent": 60.0,
                "used": 6.0,
                "total": 10.0
            },
            "disk": {
                "percent": 70.0,
                "used": 350.0,
                "total": 500.0
            },
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000
            }
        }

        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ) as mock_collector:

            mock_collector.return_value.collect.return_value = (
                expected_data
            )

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()

            try:
                self.assertTrue(connected)

                # 5回分の監視データを受信
                for _ in range(5):
                    received_message = await communicator.receive_from(
                        timeout=3
                    )

                    received_data = json.loads(received_message)

                    self.assertEqual(
                        received_data,
                        expected_data
                    )

                # DB保存件数を確認
                session_id = live_monitor._session_id

                def get_metric_count():
                    return SystemMetric.objects.filter(
                        session_id=session_id
                    ).count()

                metric_count = await database_sync_to_async(
                    get_metric_count
                )()

                self.assertEqual(metric_count, 1)

                self.assertEqual(
                    mock_collector.return_value.collect.call_count,
                    5
                )

                # DBに保存されたデータの内容を確認
                metric = await database_sync_to_async(
                    SystemMetric.objects.get
                )(session_id=session_id)

                self.assertEqual(metric.cpu_usage, 25.5)

                self.assertEqual(metric.memory_percent, 60.0)
                self.assertEqual(metric.memory_used, 6.0)
                self.assertEqual(metric.memory_total, 10.0)

                self.assertEqual(metric.disk_percent, 70.0)
                self.assertEqual(metric.disk_used, 350.0)
                self.assertEqual(metric.disk_total, 500.0)

                self.assertEqual(metric.bytes_sent, 1000)
                self.assertEqual(metric.bytes_recv, 2000)

            finally:
                await communicator.disconnect()

    
    async def test_system_metric_saved_after_ten_collections(self):
        """システム情報を10回取得するとDBに2件保存されることを検証"""

        expected_data = {
            "cpu": {"usage": 25.5},
            "memory": {
                "percent": 60.0,
                "used": 6.0,
                "total": 10.0
            },
            "disk": {
                "percent": 70.0,
                "used": 350.0,
                "total": 500.0
            },
            "network": {
                "bytes_sent": 1000,
                "bytes_recv": 2000
            }
        }

        # Collectorをモック化
        with patch(
            "monitor.services.live_monitor.SystemCollector"
        ) as mock_collector:

            mock_collector.return_value.collect.return_value = expected_data

            communicator = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected, _ = await communicator.connect()
            self.assertTrue(connected)

            session_id = await database_sync_to_async(
                lambda: MonitoringSession.objects.get(
                    status="running"
                ).id
            )()

            # 10回分のデータを受信
            for _ in range(10):
                received = await communicator.receive_json_from(timeout=3)
                self.assertEqual(received, expected_data)

            # DB保存件数を確認
            metric_count = await database_sync_to_async(
                lambda: SystemMetric.objects.filter(
                    session_id=session_id
                ).count()
            )()

            self.assertEqual(metric_count, 2)

            # Collectorの呼び出し回数を確認
            self.assertEqual(
                mock_collector.return_value.collect.call_count,
                10
            )

            # 保存された各レコードの値を確認
            metrics = await database_sync_to_async(
                lambda: list(
                    SystemMetric.objects.filter(
                        session_id=session_id
                    ).order_by("created_at")
                )
            )()

            self.assertEqual(len(metrics), 2)

            for metric in metrics:
                self.assertEqual(metric.cpu_usage, 25.5)

                self.assertEqual(metric.memory_percent, 60.0)
                self.assertEqual(metric.memory_used, 6.0)
                self.assertEqual(metric.memory_total, 10.0)

                self.assertEqual(metric.disk_percent, 70.0)
                self.assertEqual(metric.disk_used, 350.0)
                self.assertEqual(metric.disk_total, 500.0)

                self.assertEqual(metric.bytes_sent, 1000)
                self.assertEqual(metric.bytes_recv, 2000)

            await communicator.disconnect()


    async def test_multiple_websocket_connections_share_monitoring_task(self):
        """複数のWebSocket接続で監視タスクが重複起動しないことを検証"""

        async def fake_monitor_loop(session_id):
            await asyncio.Event().wait()

        with patch(
            "monitor.services.live_monitor.monitor_loop",
            new_callable=AsyncMock,
            side_effect=fake_monitor_loop
        ) as mock_monitor_loop:

            # 1つ目のWebSocket接続
            communicator1 = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected1, _ = await communicator1.connect()
            self.assertTrue(connected1)

            session_id1 = await database_sync_to_async(
                lambda: MonitoringSession.objects.get(
                    status="running"
                ).id
            )()

            # 2つ目のWebSocket接続
            communicator2 = WebsocketCommunicator(
                self.application,
                "/ws/monitor/"
            )

            connected2, _ = await communicator2.connect()
            self.assertTrue(connected2)

            # セッションが共有されていることを確認
            session_id2 = await database_sync_to_async(
                lambda: MonitoringSession.objects.get(
                    status="running"
                ).id
            )()

            self.assertEqual(session_id1, session_id2)

            # 監視タスクが重複起動していないことを確認
            self.assertEqual(mock_monitor_loop.await_count, 1)

            # 接続数が2であることを確認
            self.assertEqual(len(live_monitor._clients), 2)

            # 1つ目を切断
            await communicator1.disconnect()

            # まだ2つ目が接続しているため監視は継続
            self.assertEqual(len(live_monitor._clients), 1)

            session = await database_sync_to_async(
                MonitoringSession.objects.get
            )(id=session_id1)

            self.assertEqual(session.status, "running")
            self.assertIsNone(session.ended_at)

            # 2つ目も切断
            await communicator2.disconnect()

            # 全接続が切断されたことを確認
            self.assertEqual(len(live_monitor._clients), 0)

            session = await database_sync_to_async(
                MonitoringSession.objects.get
            )(id=session_id1)

            self.assertEqual(session.status, "stopped")
            self.assertIsNotNone(session.ended_at)



class MonitorViewTests(TestCase):
    """画面表示・APIのビューをテスト"""

    def create_metric(self, cpu_usage):
        """テスト用の監視データを作成"""
        return SystemMetric.objects.create(
            cpu_usage=cpu_usage,
            memory_percent=60.0,
            memory_used=6.0,
            memory_total=10.0,
            disk_percent=70.0,
            disk_used=350.0,
            disk_total=500.0,
            bytes_sent=1000,
            bytes_recv=2000,
        )

    def test_index_returns_200(self):
        """トップページを正常に表示できる"""

        response = self.client.get(reverse("index"))

        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(response, "monitor/index.html")

    def test_index_displays_metric_history(self):
        """トップページにDBの監視履歴を渡せる"""

        metric1 = self.create_metric(20.0)
        metric2 = self.create_metric(30.0)

        response = self.client.get(reverse("index"))

        self.assertEqual(response.status_code, 200)

        history = response.context["history"]
        chart_data = response.context["chart_data"]

        self.assertEqual(len(history), 2)
        self.assertEqual(
            {metric.pk for metric in history},
            {metric1.pk, metric2.pk},
        )

        self.assertEqual(chart_data["cpu"], [20.0, 30.0])
        self.assertEqual(chart_data["memory"], [60.0, 60.0])
        self.assertEqual(chart_data["disk"], [70.0, 70.0])

    def test_index_does_not_create_new_metric(self):
        """ページ表示だけでは新しい監視データを保存しない"""

        self.create_metric(20.0)

        before_count = SystemMetric.objects.count()

        self.client.get(reverse("index"))

        after_count = SystemMetric.objects.count()

        self.assertEqual(before_count, after_count)

    def test_websocket_test_returns_200(self):
        """WebSocketテスト画面を表示できる"""

        response = self.client.get(reverse("websocket_test"))

        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(
            response,
            "monitor/websocket_test.html",
        )

    def test_dashboard_returns_200(self):
        """ダッシュボードを表示できる"""

        response = self.client.get(reverse("dashboard"))

        self.assertEqual(response.status_code, 200)
        self.assertTemplateUsed(
            response,
            "monitor/dashboard.html",
        )

    def test_metric_history_returns_json(self):
        """監視履歴をJSON形式で取得できる"""

        self.create_metric(25.5)

        response = self.client.get(reverse("metric_history"))

        self.assertEqual(response.status_code, 200)
        self.assertEqual(
            response["Content-Type"],
            "application/json",
        )

        data = response.json()

        self.assertEqual(len(data["metrics"]), 1)
        self.assertEqual(
            data["metrics"][0]["cpu_usage"],
            25.5,
        )

    def test_metric_history_returns_maximum_50_records(self):
        """監視履歴は最大50件まで取得する"""

        for i in range(55):
            self.create_metric(float(i))

        response = self.client.get(reverse("metric_history"))

        data = response.json()

        self.assertEqual(len(data["metrics"]), 50)

        # 最新50件が返されることを確認
        self.assertEqual(
            data["metrics"][0]["cpu_usage"],
            5.0,
        )
        self.assertEqual(
            data["metrics"][-1]["cpu_usage"],
            54.0,
        )