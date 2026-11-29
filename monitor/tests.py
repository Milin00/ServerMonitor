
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

from unittest.mock import patch, MagicMock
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
