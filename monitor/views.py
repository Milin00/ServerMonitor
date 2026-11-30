from django.shortcuts import render
from django.http import JsonResponse

from monitor.models import SystemMetric


def index(request):
    # 直近20件の監視履歴を取得
    history = list(
        SystemMetric.objects.order_by("-created_at")[:20]
    )

    # グラフ表示用に古い順へ並べ替え
    chart_history = list(reversed(history))

    chart_data = {
        "labels": [
            item.created_at.strftime("%H:%M:%S")
            for item in chart_history
        ],
        "cpu": [item.cpu_usage for item in chart_history],
        "memory": [item.memory_percent for item in chart_history],
        "disk": [item.disk_percent for item in chart_history],
    }

    return render(
        request,
        "monitor/index.html",
        {
            "history": history,
            "chart_data": chart_data,
        },
    )


def websocket_test(request):
    return render(request, "monitor/websocket_test.html")


def metric_history(request):
    metrics = SystemMetric.objects.order_by("-created_at")[:50]

    data = [
        {
            "id": metric.id,
            "cpu_usage": metric.cpu_usage,
            "memory_percent": metric.memory_percent,
            "disk_percent": metric.disk_percent,
            "created_at": metric.created_at.isoformat(),
        }
        for metric in reversed(metrics)
    ]

    return JsonResponse({"metrics": data})


def dashboard(request):
    return render(request, "monitor/dashboard.html")