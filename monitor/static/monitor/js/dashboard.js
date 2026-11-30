
console.log("[DEBUG] JavaScript実行開始");

const MAX_POINTS = 30;

// 監視状態管理
const DATA_TIMEOUT = 15000;

let lastDataReceivedAt = null;
let dataStatusTimer = null;

const connectionStatus =
    document.getElementById("connection-status");

const dataStatus =
    document.getElementById("data-status");

const lastUpdate =
    document.getElementById("last-update");

    // ステータス表示の変更
function updateStatus(element, message, statusClass) {
    element.textContent = message;

    element.classList.remove(
        "status-ok",
        "status-warning",
        "status-error",
        "status-waiting"
    );

    element.classList.add("status", statusClass);
}


// データ更新状態を判定
function checkDataStatus() {
    if (lastDataReceivedAt === null) {
        updateStatus(
            dataStatus,
            "データ待機中",
            "status-waiting"
        );
        return;
    }

    const elapsed = Date.now() - lastDataReceivedAt;

    if (elapsed >= DATA_TIMEOUT) {
        updateStatus(
            dataStatus,
            "更新停止",
            "status-warning"
        );
    } else {
        updateStatus(
            dataStatus,
            "更新中",
            "status-ok"
        );
    }
}


function createChart(elementId, label, color) {
    return new Chart(document.getElementById(elementId), {
        type: "line",

        data: {
            labels: [],
            datasets: [{
                label: label + " (%)",
                data: [],

                // 線のデザイン
                borderColor: color,
                backgroundColor: color.replace("1)", "0.12)"),
                borderWidth: 2,
                tension: 0.3,

                // ポイントのデザイン
                pointRadius: 0,
                pointHoverRadius: 4,
                pointHitRadius: 10,
                pointHoverBackgroundColor: color,

                fill: true
            }]
        },

        options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,

            interaction: {
                mode: "index",
                intersect: false
            },

            plugins: {
                // カードのタイトルと重複するため非表示
                legend: {
                    display: false
                },

                // ツールチップ
                tooltip: {
                    backgroundColor: "#0F172A",
                    titleColor: "#F8FAFC",
                    bodyColor: "#CBD5E1",
                    borderColor: "#475569",
                    borderWidth: 1,
                    padding: 12,
                    displayColors: false,

                    callbacks: {
                        label: function(context) {
                            return context.dataset.label + ": "
                                + context.parsed.y.toFixed(1) + "%";
                        }
                    }
                }
            },

            scales: {
                x: {
                    grid: {
                        display: false
                    },
                    ticks: {
                        color: "#94A3B8",
                        maxTicksLimit: 6,
                        maxRotation: 0
                    },
                    border: {
                        color: "#475569"
                    }
                },

                y: {
                    min: 0,
                    max: 100,

                    grid: {
                        color: "rgba(148, 163, 184, 0.12)"
                    },

                    ticks: {
                        color: "#94A3B8",
                        stepSize: 20,
                        callback: function(value) {
                            return value + "%";
                        }
                    },

                    border: {
                        display: false
                    }
                }
            }
        }
    });
}



const cpuChart = createChart(
    "cpuChart",
    "CPU使用率",
    "rgba(56, 189, 248, 1)"
);

const memoryChart = createChart(
    "memoryChart",
    "メモリ使用率",
    "rgba(167, 139, 250, 1)"
);

const diskChart = createChart(
    "diskChart",
    "ディスク使用率",
    "rgba(74, 222, 128, 1)"
);


function addData(chart, label, value) {
    chart.data.labels.push(label);
    chart.data.datasets[0].data.push(value);

    if (chart.data.labels.length > MAX_POINTS) {
        chart.data.labels.shift();
        chart.data.datasets[0].data.shift();
    }

    chart.update("none");
}

// 初期履歴をDBから取得
async function loadHistory() {
    const response = await fetch("/api/metrics/history/");

    if (!response.ok) {
        throw new Error("履歴の取得に失敗しました");
    }

    const result = await response.json();

    result.metrics.forEach(metric => {
        const label = new Date(
            metric.created_at
        ).toLocaleTimeString();

        addData(cpuChart, label, metric.cpu_usage);
        addData(memoryChart, label, metric.memory_percent);
        addData(diskChart, label, metric.disk_percent);
    });
}

// Heartbeat管理
let heartbeatTimer = null;

// WebSocket接続
function connectWebSocket() {
    const protocol =
        window.location.protocol === "https:" ? "wss:" : "ws:";

    const socket = new WebSocket(
        `${protocol}//${window.location.host}/ws/monitor/`
    );

    socket.onopen = () => {
        updateStatus(
            connectionStatus,
            "接続中",
            "status-ok"
        );

        lastDataReceivedAt = null;
        lastUpdate.textContent = "--:--:--";
        checkDataStatus();

        console.log("[WS] 接続成功");

        if (heartbeatTimer !== null) {
            clearInterval(heartbeatTimer);
        }

        sendHeartbeat(socket);

        heartbeatTimer = setInterval(() => {
            sendHeartbeat(socket);
        }, 10000);
    };

    socket.onmessage = (event) => {
        const data = JSON.parse(event.data);

        if (!data.cpu || !data.memory || !data.disk) {
            return;
        }

        // 最終データ受信時刻を更新
        lastDataReceivedAt = Date.now();

        lastUpdate.textContent =
            new Date(lastDataReceivedAt).toLocaleTimeString();

        // データ更新状態を更新
        checkDataStatus();

        const label = new Date(
            data.timestamp
        ).toLocaleTimeString();

        addData(cpuChart, label, data.cpu.usage);
        addData(memoryChart, label, data.memory.percent);
        addData(diskChart, label, data.disk.percent);
    };

    socket.onclose = () => {
        updateStatus(
            connectionStatus,
            "切断：5秒後に再接続します",
            "status-error"
        );

        updateStatus(
            dataStatus,
            "停止",
            "status-error"
        );

        lastDataReceivedAt = null;
        lastUpdate.textContent = "--:--:--";

        if (heartbeatTimer !== null) {
            clearInterval(heartbeatTimer);
            heartbeatTimer = null;
        }

        console.log("[WS] 切断");

        setTimeout(connectWebSocket, 5000);
    };
}

// 1秒ごとにデータ更新状態を確認
dataStatusTimer = setInterval(() => {
    checkDataStatus();
}, 1000);

async function initialize() {
    try {
        await loadHistory();
    } catch (error) {
        console.error(error);
    }

    connectWebSocket();
}

initialize();

function sendHeartbeat(socket) {
    if (socket.readyState !== WebSocket.OPEN) {
        return;
    }

    socket.send(JSON.stringify({
        type: "heartbeat"
    }));

    console.log("[HEARTBEAT] 送信");
}
