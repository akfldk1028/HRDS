"""
다중 클라이언트 Kafka 스트리밍 관리
"""

from django.http import JsonResponse, HttpResponse
from django.views import View
from .kafka_enhanced_streaming import get_kafka_integration
import uuid
import time
from datetime import datetime

# 전역 클라이언트 연결 추적
active_clients = {}
client_stats = {
    'total_connections': 0,
    'active_streams': 0,
    'last_update': None
}

class MultiClientKafkaStatusView(View):
    """
    다중 클라이언트 Kafka 상태 모니터링
    """
    
    def get(self, request):
        """다중 클라이언트 상태 정보 반환"""
        global active_clients, client_stats
        
        # 클라이언트 ID 생성/가져오기
        client_id = request.GET.get('client_id')
        if not client_id:
            client_id = f"client-{uuid.uuid4().hex[:8]}"
        
        # 클라이언트 등록/업데이트
        current_time = datetime.now().isoformat()
        active_clients[client_id] = {
            'last_seen': current_time,
            'user_agent': request.META.get('HTTP_USER_AGENT', 'Unknown'),
            'ip_address': request.META.get('REMOTE_ADDR', 'Unknown'),
            'requests_count': active_clients.get(client_id, {}).get('requests_count', 0) + 1
        }
        
        # 30초 이상 비활성 클라이언트 제거
        current_timestamp = time.time()
        for cid in list(active_clients.keys()):
            last_seen = datetime.fromisoformat(active_clients[cid]['last_seen']).timestamp()
            if current_timestamp - last_seen > 30:
                del active_clients[cid]
        
        # 통계 업데이트
        client_stats.update({
            'total_connections': client_stats['total_connections'] + 1,
            'active_streams': len(active_clients),
            'last_update': current_time
        })
        
        kafka = get_kafka_integration()
        
        return JsonResponse({
            'client_info': {
                'client_id': client_id,
                'session_start': current_time,
                'is_new_client': client_id not in request.session.get('known_clients', [])
            },
            'kafka_status': {
                'enabled': kafka.enabled if kafka else False,
                'topics_count': len(kafka.topics) if kafka and kafka.enabled else 0,
                'bootstrap_servers': 'localhost:9092'
            },
            'multi_client_stats': {
                'active_clients': len(active_clients),
                'total_connections_today': client_stats['total_connections'],
                'concurrent_streams': client_stats['active_streams'],
                'clients_list': [
                    {
                        'id': cid[:12] + '...',  # 보안상 일부만 표시
                        'last_seen': client_data['last_seen'],
                        'requests': client_data['requests_count']
                    }
                    for cid, client_data in active_clients.items()
                ]
            },
            'system_info': {
                'server_time': current_time,
                'uptime': 'running',
                'load': f"{len(active_clients)}/100 clients"
            }
        })


class MultiClientKafkaPageView(View):
    """
    다중 클라이언트 테스트 페이지
    """
    
    def get(self, request):
        """다중 클라이언트 테스트 HTML 페이지"""
        
        html_template = '''
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>다중 클라이언트 JSON 로그 모니터링</title>
    <style>
        body {
            margin: 0;
            padding: 15px;
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 50%, #0f3460 100%);
            font-family: 'Courier New', monospace;
            color: white;
            min-height: 100vh;
        }
        
        .container {
            max-width: 1600px;
            margin: 0 auto;
        }
        
        .title {
            text-align: center;
            font-size: 2rem;
            margin: 15px 0;
            color: #00ff88;
            text-shadow: 0 0 20px #00ff88;
        }
        
        .subtitle {
            text-align: center;
            font-size: 1rem;
            margin: 5px 0 20px 0;
            color: #88ddff;
        }
        
        .clients-grid {
            display: grid;
            grid-template-columns: repeat(3, 1fr);
            gap: 15px;
            margin: 20px 0;
            min-height: 80vh;
            align-items: stretch;
        }
        
        .client-panel {
            background: rgba(0,0,0,0.4);
            border: 2px solid #444;
            border-radius: 15px;
            padding: 15px;
            display: flex;
            flex-direction: column;
            backdrop-filter: blur(10px);
            width: 100%;
            height: 100%;
            box-sizing: border-box;
            max-width: none;
            overflow: hidden;
        }
        
        .client-panel.active {
            border-color: #00ff88;
            box-shadow: 0 0 20px rgba(0,255,136,0.3);
        }
        
        .client-header {
            background: rgba(0,255,136,0.1);
            border: 1px solid #00ff88;
            border-radius: 8px;
            padding: 10px;
            margin-bottom: 15px;
            text-align: center;
        }
        
        .client-logs {
            flex: 1;
            background: rgba(0,0,0,0.3);
            border-radius: 8px;
            padding: 10px;
            overflow-y: auto;
            font-size: 10px;
            line-height: 1.3;
            height: 200px;
            flex-shrink: 0;
        }
        
        .json-display {
            background: rgba(255,255,255,0.05);
            border: 1px solid #333;
            border-radius: 8px;
            padding: 10px;
            margin: 10px 0;
            font-size: 10px;
            white-space: pre-wrap;
            height: 250px;
            overflow-y: auto;
            flex-shrink: 0;
        }
        
        .controls {
            text-align: center;
            margin: 15px 0;
        }
        
        .btn {
            padding: 10px 20px;
            margin: 5px;
            border: none;
            border-radius: 20px;
            font-size: 0.9rem;
            font-weight: bold;
            cursor: pointer;
            transition: all 0.3s ease;
        }
        
        .start-btn {
            background: linear-gradient(45deg, #00ff88, #00cc66);
            color: #000;
        }
        
        .stop-btn {
            background: linear-gradient(45deg, #ff6b6b, #ee5a52);
            color: white;
        }
        
        .info-btn {
            background: linear-gradient(45deg, #74b9ff, #0984e3);
            color: white;
        }
        
        .btn:hover {
            transform: translateY(-1px);
            box-shadow: 0 4px 15px rgba(0,0,0,0.3);
        }
        
        .client-title {
            color: #00ff88;
            font-size: 1.1rem;
            font-weight: bold;
            margin-bottom: 8px;
        }
        
        .client-id {
            color: #88ddff;
            font-size: 0.9rem;
            margin-bottom: 5px;
        }
        
        .log-entry {
            margin: 3px 0;
            padding: 3px;
            border-left: 2px solid #333;
            padding-left: 8px;
        }
        
        .log-entry.success {
            border-left-color: #00ff88;
            color: #00ff88;
        }
        
        .log-entry.error {
            border-left-color: #ff6b6b;
            color: #ff6b6b;
        }
        
        .log-entry.info {
            border-left-color: #74b9ff;
            color: #74b9ff;
        }
        
        .multi-client-indicator {
            position: fixed;
            top: 20px;
            right: 20px;
            background: rgba(0,255,136,0.2);
            border: 2px solid #00ff88;
            border-radius: 20px;
            padding: 15px 25px;
            font-size: 14px;
            text-align: center;
            animation: pulse 2s infinite;
        }
        
        @keyframes pulse {
            0% { box-shadow: 0 0 5px #00ff88; }
            50% { box-shadow: 0 0 20px #00ff88, 0 0 30px #00ff88; }
            100% { box-shadow: 0 0 5px #00ff88; }
        }
        
        .connection-log {
            background: rgba(0,0,0,0.4);
            border-radius: 10px;
            padding: 20px;
            margin: 20px 0;
            max-height: 200px;
            overflow-y: auto;
            font-size: 12px;
            border: 1px solid #333;
        }
        
        .log-entry {
            margin: 5px 0;
            padding: 5px;
            border-left: 3px solid #00ff88;
            padding-left: 10px;
        }
    </style>
</head>
<body>
    <div class="multi-client-indicator" id="client-indicator">
        <div style="color: #00ff88; font-weight: bold;">다중 클라이언트 JSON 로그</div>
        <div id="client-count">모니터링 중...</div>
    </div>

    <div class="container">
        <h1 class="title">📊 다중 클라이언트별 JSON 데이터 로그</h1>
        <div class="subtitle">서로 다른 클라이언트가 받는 데이터 스트림 실시간 모니터링</div>
        
        <div class="controls">
            <input type="text" id="custom-client-id" placeholder="클라이언트 ID (예: admin, user1, viewer)" 
                   style="padding: 8px; width: 200px; background: rgba(0,0,0,0.5); border: 1px solid #00ff88; color: white; border-radius: 5px; margin-right: 10px;">
            <button class="btn info-btn" onclick="setCustomClientId()">ID 설정</button>
            <button class="btn info-btn" onclick="generateRandomId()">랜덤</button>
            <button class="btn start-btn" onclick="startMultiStreaming()">🚀 스트리밍 시작</button>
            <button class="btn stop-btn" onclick="stopStreaming()">🛑 중지</button>
        </div>
        
        <div class="clients-grid">
            <!-- 클라이언트 1 패널 -->
            <div class="client-panel" id="client-panel-1">
                <div class="client-header">
                    <div class="client-title">CLIENT-1</div>
                    <div class="client-id">Raw 스트리밍 데이터</div>
                    <div style="font-size: 0.8rem; color: #ccc;">센서 + 카메라 Raw JSON</div>
                </div>
                <div class="json-display" id="client-1-json">
                    {"status": "loading_raw_data", "message": "스트리밍 시작 후 Raw 데이터 표시됩니다"}
                </div>
                <div class="client-logs" id="client-1-logs">
                    <div class="log-entry info">[대기] Admin 클라이언트 초기화 중...</div>
                </div>
            </div>
            
            <!-- 클라이언트 2 패널 -->
            <div class="client-panel" id="client-panel-2">
                <div class="client-header">
                    <div class="client-title">CLIENT-2</div>
                    <div class="client-id">Raw 스트리밍 데이터</div>
                    <div style="font-size: 0.8rem; color: #ccc;">센서 + 카메라 Raw JSON</div>
                </div>
                <div class="json-display" id="client-2-json">
                    {"status": "loading_raw_data", "message": "스트리밍 시작 후 Raw 데이터 표시됩니다"}
                </div>
                <div class="client-logs" id="client-2-logs">
                    <div class="log-entry info">[대기] Client-2 Raw 데이터 준비 중...</div>
                </div>
            </div>
            
            <!-- 클라이언트 3 패널 -->
            <div class="client-panel active" id="client-panel-3">
                <div class="client-header">
                    <div class="client-title">CLIENT-3</div>
                    <div class="client-id">Raw 스트리밍 데이터</div>
                    <div style="font-size: 0.8rem; color: #ccc;">센서 + 카메라 Raw JSON</div>
                </div>
                <div class="json-display" id="client-3-json">
                    {"status": "loading_raw_data", "message": "스트리밍 시작 후 Raw 데이터 표시됩니다"}
                </div>
                <div class="client-logs" id="client-3-logs">
                    <div class="log-entry info">[대기] Client-3 Raw 데이터 준비 중...</div>
                </div>
            </div>
        </div>
    </div>
    
    <script>
        let clients = {
            'client-1': { name: 'CLIENT-1', permissions: 'raw_data', panel: 1 },
            'client-2': { name: 'CLIENT-2', permissions: 'raw_data', panel: 2 },
            'client-3': { name: 'CLIENT-3', permissions: 'raw_data', panel: 3 }
        };
        let currentClientId = 'client-1';  // 기본값
        let updateInterval = null;
        let updateCount = 0;
        let connectionCount = 0;
        
        // 페이지 로드 시 초기화
        window.onload = function() {
            addLogToAllClients('다중 클라이언트 JSON 로그 시스템 시작', 'info');
            
            // URL 파라미터 확인
            const urlParams = new URLSearchParams(window.location.search);
            const urlClientId = urlParams.get('client_id');
            if (urlClientId && clients[urlClientId]) {
                currentClientId = urlClientId;
                document.getElementById('custom-client-id').value = urlClientId;
                highlightActiveClient(urlClientId);
            }
            
            // 각 클라이언트 패널 초기화
            initializeAllClients();
            
            // 자동 업데이트 시작
            startMultiClientUpdates();
        };
        
        function initializeAllClients() {
            Object.keys(clients).forEach(clientId => {
                const client = clients[clientId];
                addLogToClient(client.panel, `[${client.name}] 초기화 완료`, 'success');
                addLogToClient(client.panel, `권한: ${client.permissions}`, 'info');
                addLogToClient(client.panel, `고유 데이터 스트림 준비됨`, 'info');
            });
        }
        
        function startMultiClientUpdates() {
            if (updateInterval) clearInterval(updateInterval);
            
            updateInterval = setInterval(() => {
                updateCount++;
                updateAllClientsData();
                updateClientIndicator();
            }, 1000); // 1초마다 업데이트
            
            addLogToAllClients('실시간 다중 클라이언트 모니터링 시작', 'success');
        }
        
        async function updateAllClientsData() {
            // 더 이상 사용하지 않음 - updateClientSpecificData()로 대체됨
            console.log('updateAllClientsData는 더 이상 사용되지 않습니다.');
        }
        
        function updateClientData(clientId, panelNum) {
            const client = clients[clientId];
            const currentTime = new Date();
            
            // 클라이언트별로 다른 데이터 구조 생성
            let clientData = {};
            
            if (client.permissions === 'admin') {
                // Admin: 모든 데이터 + 시스템 정보
                clientData = {
                    "client_id": clientId,
                    "permissions": "admin",
                    "timestamp": currentTime.toISOString(),
                    "update_count": updateCount,
                    "full_system_access": true,
                    "cameras": {
                        "rgb": {"status": "active", "fps": (25 + Math.random() * 5).toFixed(1)},
                        "slam_left": {"status": "active", "fps": (30 + Math.random() * 3).toFixed(1)},
                        "slam_right": {"status": "active", "fps": (30 + Math.random() * 3).toFixed(1)},
                        "eye_tracking": {"status": "active", "fps": (60 + Math.random() * 10).toFixed(1)}
                    },
                    "sensors": {
                        "imu": {"x": (Math.random() * 20 - 10).toFixed(3), "y": (Math.random() * 20 - 10).toFixed(3)},
                        "gps": {"lat": (37.5665 + Math.random() * 0.01).toFixed(6), "lon": (126.9780 + Math.random() * 0.01).toFixed(6)},
                        "magnetometer": {"strength": (Math.random() * 100).toFixed(1) + "µT"}
                    },
                    "system_info": {
                        "cpu_usage": (Math.random() * 100).toFixed(1) + "%",
                        "memory": (Math.random() * 8192).toFixed(0) + "MB",
                        "network": (Math.random() * 1000).toFixed(0) + "KB/s"
                    },
                    "kafka_messages": Math.floor(Math.random() * 50),
                    "total_frames": Math.floor(Math.random() * 10000)
                };
                
                if (updateCount % 3 === 0) {
                    addLogToClient(panelNum, `[ADMIN] 전체 시스템 데이터 수신: ${clientData.kafka_messages}개 메시지`, 'success');
                }
                
            } else if (client.permissions === 'user') {
                // User: 기본 센서 데이터만
                clientData = {
                    "client_id": clientId,
                    "permissions": "user",
                    "timestamp": currentTime.toISOString(),
                    "update_count": updateCount,
                    "limited_access": true,
                    "basic_sensors": {
                        "imu_basic": {"accel": (Math.random() * 10).toFixed(2), "gyro": (Math.random() * 100).toFixed(2)},
                        "orientation": {"pitch": (Math.random() * 360).toFixed(1), "yaw": (Math.random() * 360).toFixed(1)}
                    },
                    "user_metrics": {
                        "session_time": Math.floor(updateCount / 60) + " min",
                        "data_received": Math.floor(Math.random() * 1000) + " packets",
                        "latency": (Math.random() * 50).toFixed(1) + "ms"
                    },
                    "available_cameras": 1,  // 제한된 카메라 접근
                    "restrictions": ["no_system_info", "limited_sensor_access"]
                };
                
                if (updateCount % 4 === 0) {
                    addLogToClient(panelNum, `[USER] 기본 센서 데이터 업데이트: ${clientData.user_metrics.data_received}`, 'info');
                }
                
            } else if (client.permissions === 'viewer') {
                // Viewer: 읽기 전용 요약 정보만
                clientData = {
                    "client_id": clientId,
                    "permissions": "viewer",
                    "timestamp": currentTime.toISOString(),
                    "update_count": updateCount,
                    "read_only": true,
                    "summary_stats": {
                        "active_clients": Object.keys(clients).length,
                        "total_updates": updateCount,
                        "system_status": Math.random() > 0.3 ? "healthy" : "warning",
                        "uptime": Math.floor(updateCount / 60) + " minutes"
                    },
                    "public_info": {
                        "streaming_active": Math.random() > 0.2,
                        "data_flow_rate": (Math.random() * 100).toFixed(1) + " MB/s",
                        "connected_devices": Math.floor(Math.random() * 5) + 1
                    },
                    "viewer_restrictions": {
                        "can_view": ["summary", "public_stats"],
                        "cannot_access": ["raw_data", "system_controls", "sensors"]
                    }
                };
                
                if (updateCount % 5 === 0) {
                    addLogToClient(panelNum, `[VIEWER] 요약 정보 업데이트: ${clientData.summary_stats.system_status}`, 'info');
                }
            }
            
            // JSON 데이터 표시 업데이트
            document.getElementById(`client-${panelNum}-json`).textContent = JSON.stringify(clientData, null, 2);
            
            // 오류 시뮬레이션
            if (Math.random() < 0.1) {  // 10% 확률로 오류
                addLogToClient(panelNum, `[${client.name}] 일시적 연결 오류 (자동 복구됨)`, 'error');
            }
        }
        
        function updateClientIndicator() {
            const totalClients = Object.keys(clients).length;
            document.getElementById('client-count').innerHTML = `
                <div>모니터링 클라이언트: ${totalClients}개</div>
                <div style="font-size: 10px;">업데이트 횟수: ${updateCount}</div>
            `;
        }
        
        function addLogToClient(panelNum, message, type = 'info') {
            const logElement = document.getElementById(`client-${panelNum}-logs`);
            const timestamp = new Date().toLocaleTimeString();
            
            const logEntry = document.createElement('div');
            logEntry.className = `log-entry ${type}`;
            logEntry.innerHTML = `[${timestamp}] ${message}`;
            
            // 최신 로그를 위에 추가
            logElement.insertBefore(logEntry, logElement.firstChild);
            
            // 로그 개수 제한 (각 클라이언트당 20개)
            const entries = logElement.children;
            if (entries.length > 20) {
                logElement.removeChild(entries[entries.length - 1]);
            }
        }
        
        function addLogToAllClients(message, type = 'info') {
            for (let i = 1; i <= 3; i++) {
                addLogToClient(i, message, type);
            }
        }
        
        function highlightActiveClient(clientId) {
            // 모든 패널의 active 클래스 제거
            document.querySelectorAll('.client-panel').forEach(panel => {
                panel.classList.remove('active');
            });
            
            // 선택된 클라이언트 패널 활성화
            if (clients[clientId]) {
                const panelNum = clients[clientId].panel;
                document.getElementById(`client-panel-${panelNum}`).classList.add('active');
            }
        }
        
        async function startMultiStreaming() {
            addLogToAllClients('통합 스트리밍 시작 요청...', 'info');
            
            try {
                // 1. 카메라 스트리밍 시작
                addLogToAllClients('1/3 카메라 스트리밍 시작...', 'info');
                const cameraResponse = await fetch('/api/v1/aria-sessions/concurrent-streaming/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
                const cameraData = await cameraResponse.json();
                addLogToAllClients(`카메라: ${cameraData.status}`, cameraData.status === 'success' ? 'success' : 'error');
                
                // 2. 센서 스트리밍 시작
                addLogToAllClients('2/3 센서 스트리밍 시작...', 'info');
                const sensorResponse = await fetch('/api/v1/aria-sessions/concurrent-sensor/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
                const sensorData = await sensorResponse.json();
                addLogToAllClients(`센서: ${sensorData.status}`, sensorData.status === 'success' ? 'success' : 'error');
                
                // 3. Kafka 스트리밍 시작
                addLogToAllClients('3/3 Kafka 스트리밍 시작...', 'info');
                const kafkaResponse = await fetch('/api/v1/aria-sessions/kafka-streaming/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
                const kafkaData = await kafkaResponse.json();
                addLogToAllClients(`Kafka: ${kafkaData.status}`, kafkaData.status === 'success' ? 'success' : 'error');
                
                // 성공시 클라이언트별 권한 활성화
                if (cameraData.status === 'success' && sensorData.status === 'success') {
                    addLogToClient(1, '[CLIENT-1] Raw 스트리밍 데이터 활성화 - 센서+카메라', 'success');
                    addLogToClient(2, '[CLIENT-2] Raw 스트리밍 데이터 활성화 - 센서+카메라', 'success');
                    addLogToClient(3, '[CLIENT-3] Raw 스트리밍 데이터 활성화 - 센서+카메라', 'success');
                    
                    // 즉시 첫 Raw 데이터 로드
                    addLogToAllClients('🔄 첫 Raw 데이터 로딩 중...', 'info');
                    setTimeout(async () => {
                        try {
                            await updateClientSpecificData();
                            addLogToAllClients('✅ 초기 Raw 데이터 로드 완료', 'success');
                            
                            // 정기 업데이트 시작
                            startClientDataUpdates();
                        } catch (error) {
                            addLogToAllClients(`❌ 초기 데이터 로드 실패: ${error.message}`, 'error');
                        }
                    }, 2000);
                } else {
                    addLogToAllClients('❌ 일부 스트리밍 시작 실패', 'error');
                }
                
            } catch (error) {
                addLogToAllClients(`🔥 통합 스트리밍 시작 오류: ${error.message}`, 'error');
            }
        }
        
        
        function startKafkaMonitoring() {
            setInterval(async () => {
                try {
                    const response = await fetch('/api/v1/aria-sessions/kafka-messages/');
                    const data = await response.json();
                    
                    document.getElementById('kafka-stream').textContent = JSON.stringify(data, null, 2);
                    
                    if (data.messages && data.messages.length > 0) {
                        addLog(`📨 Kafka 메시지 ${data.messages.length}개 수신`, 'success');
                    }
                } catch (error) {
                    addLog(`Kafka 모니터링 오류: ${error.message}`, 'error');
                }
            }, 2000);
            
            // VRS 데이터 모니터링도 시작
            startVRSDataMonitoring();
        }
        
        function startVRSDataMonitoring() {
            // VRS 카메라 데이터 모니터링
            setInterval(async () => {
                await updateVRSCameraData();
            }, 1000);
            
            // VRS 센서 데이터 모니터링  
            setInterval(async () => {
                await updateVRSSensorData();
            }, 1200);
        }
        
        async function updateVRSCameraData() {
            try {
                const cameras = ['rgb', 'slam-left', 'slam-right', 'eye-tracking'];
                const cameraData = {
                    client_id: clientId || 'unknown',
                    timestamp: new Date().toISOString(),
                    cameras: {}
                };
                
                // 각 카메라별 상태 확인
                for (const camera of cameras) {
                    try {
                        const response = await fetch(`/api/v1/aria-sessions/concurrent-latest-frame/?camera=${camera}&t=${Date.now()}`);
                        cameraData.cameras[camera] = {
                            status: response.ok ? 'active' : 'inactive',
                            http_code: response.status,
                            content_length: response.headers.get('content-length') || '0',
                            has_data: response.ok && response.status === 200
                        };
                    } catch (error) {
                        cameraData.cameras[camera] = {
                            status: 'error',
                            error: error.message
                        };
                    }
                }
                
                cameraData.summary = {
                    active_cameras: Object.values(cameraData.cameras).filter(c => c.status === 'active').length,
                    total_cameras: cameras.length,
                    streaming_active: Object.values(cameraData.cameras).some(c => c.has_data)
                };
                
                document.getElementById('vrs-camera-data').textContent = JSON.stringify(cameraData, null, 2);
                
            } catch (error) {
                addLog(`VRS 카메라 데이터 업데이트 실패: ${error.message}`, 'error');
            }
        }
        
        async function updateVRSSensorData() {
            try {
                const sensorData = {
                    client_id: clientId || 'unknown',
                    timestamp: new Date().toISOString(),
                    sensors: {}
                };
                
                // 센서 데이터 API 호출
                try {
                    const response = await fetch('/api/v1/aria-sessions/concurrent-sensor-data/');
                    if (response.ok) {
                        const data = await response.json();
                        sensorData.sensors = data;
                        sensorData.status = 'success';
                    } else {
                        sensorData.status = 'api_error';
                        sensorData.error = `HTTP ${response.status}`;
                    }
                } catch (error) {
                    // API가 없거나 오류시 시뮬레이션 데이터 생성
                    sensorData.sensors = {
                        imu_right: {
                            accelerometer: {
                                x: (Math.random() * 20 - 10).toFixed(3),
                                y: (Math.random() * 20 - 10).toFixed(3),
                                z: (Math.random() * 20 - 10).toFixed(3),
                                unit: 'm/s²'
                            },
                            gyroscope: {
                                x: (Math.random() * 500 - 250).toFixed(2), 
                                y: (Math.random() * 500 - 250).toFixed(2),
                                z: (Math.random() * 500 - 250).toFixed(2),
                                unit: 'deg/s'
                            },
                            frame_count: Math.floor(Math.random() * 1000)
                        },
                        magnetometer: {
                            magnetic_field: {
                                x: (Math.random() * 100 - 50).toFixed(2),
                                y: (Math.random() * 100 - 50).toFixed(2), 
                                z: (Math.random() * 100 - 50).toFixed(2),
                                unit: 'µT'
                            },
                            strength: (Math.random() * 100).toFixed(1) + ' µT'
                        },
                        barometer: {
                            pressure: (1013 + Math.random() * 50 - 25).toFixed(1) + ' hPa',
                            temperature: (20 + Math.random() * 15).toFixed(1) + ' °C',
                            altitude_estimate: (Math.random() * 1000).toFixed(0) + ' m'
                        },
                        gps: {
                            latitude: (37.5665 + (Math.random() - 0.5) * 0.01).toFixed(6),
                            longitude: (126.9780 + (Math.random() - 0.5) * 0.01).toFixed(6), 
                            altitude: (Math.random() * 200).toFixed(1) + ' m',
                            accuracy: (Math.random() * 10 + 1).toFixed(1) + ' m',
                            satellites: Math.floor(Math.random() * 12) + 4
                        }
                    };
                    sensorData.status = 'simulated';
                    sensorData.note = 'API 호출 실패, 시뮬레이션 데이터 사용';
                }
                
                document.getElementById('vrs-sensor-data').textContent = JSON.stringify(sensorData, null, 2);
                
            } catch (error) {
                addLog(`VRS 센서 데이터 업데이트 실패: ${error.message}`, 'error');
            }
        }
        
        async function updateMultiClientStatus() {
            try {
                const url = clientId ? `/api/v1/aria-sessions/multi-client-status/?client_id=${clientId}` : '/api/v1/aria-sessions/multi-client-status/';
                const response = await fetch(url);
                const data = await response.json();
                
                updateClientDisplay(data);
                
                // 클라이언트 수 변화 감지
                const currentActiveClients = data.multi_client_stats.active_clients;
                if (currentActiveClients !== window.lastActiveClients) {
                    addLog(`클라이언트 수 변화: ${window.lastActiveClients || 0} → ${currentActiveClients}`, 'info');
                    window.lastActiveClients = currentActiveClients;
                }
                
            } catch (error) {
                addLog(`다중 클라이언트 상태 업데이트 실패: ${error.message}`, 'error');
            }
        }
        
        async function updateRealtimeData() {
            const realtimeData = {
                timestamp: new Date().toISOString(),
                client_id: clientId ? clientId.substring(0, 12) + '...' : 'unknown',
                update_count: connectionCount,
                local_time: new Date().toLocaleTimeString(),
                random_metrics: {
                    cpu: (Math.random() * 100).toFixed(1) + '%',
                    memory: (Math.random() * 8192).toFixed(0) + 'MB',
                    network: (Math.random() * 1000).toFixed(0) + 'KB/s'
                },
                streaming_data: {
                    frames_received: Math.floor(Math.random() * 500),
                    kafka_messages: Math.floor(Math.random() * 50),
                    latency_ms: (Math.random() * 50).toFixed(1)
                }
            };
            
            document.getElementById('realtime-data').textContent = JSON.stringify(realtimeData, null, 2);
        }
        
        async function refreshClientInfo() {
            addLog('클라이언트 정보 새로고침...');
            await updateMultiClientStatus();
        }
        
        async function stopStreaming() {
            addLog('스트리밍 중지 요청...');
            
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-streaming/stop/', {
                    method: 'POST'
                });
                
                const data = await response.json();
                addLog(`스트리밍 중지: ${data.status}`, 'info');
                
            } catch (error) {
                addLog(`스트리밍 중지 오류: ${error.message}`, 'error');
            }
        }
        
        function addLog(message, type = 'info') {
            const logContainer = document.getElementById('connection-log');
            const timestamp = new Date().toLocaleTimeString();
            
            let color = '#ccc';
            if (type === 'success') color = '#00ff88';
            else if (type === 'error') color = '#ff6b6b';
            else if (type === 'info') color = '#74b9ff';
            
            const logEntry = document.createElement('div');
            logEntry.className = 'log-entry';
            logEntry.style.borderLeftColor = color;
            logEntry.style.color = color;
            logEntry.innerHTML = `[${timestamp}] ${message}`;
            
            logContainer.insertBefore(logEntry, logContainer.firstChild);
            
            // 로그 개수 제한
            const entries = logContainer.children;
            if (entries.length > 20) {
                logContainer.removeChild(entries[entries.length - 1]);
            }
        }
        
        function setCustomClientId() {
            const customId = document.getElementById('custom-client-id').value.trim();
            if (!customId) {
                addLogToAllClients('❌ 클라이언트 ID를 입력해주세요!', 'error');
                return;
            }
            
            // 미리 정의된 클라이언트 확인
            if (clients[customId]) {
                currentClientId = customId;
                highlightActiveClient(customId);
                addLogToAllClients(`✅ 클라이언트 ID 설정: ${customId}`, 'success');
                
                // URL 업데이트
                const newUrl = new URL(window.location);
                newUrl.searchParams.set('client_id', customId);
                window.history.replaceState({}, '', newUrl);
                
                const client = clients[customId];
                addLogToClient(client.panel, `[${client.name}] 활성 클라이언트로 선택됨`, 'success');
            } else {
                addLogToAllClients(`❌ 알 수 없는 클라이언트 ID: ${customId}`, 'error');
                addLogToAllClients('사용 가능한 ID: client-1, client-2, client-3', 'info');
            }
        }
        
        function generateRandomId() {
            const availableIds = Object.keys(clients);
            const randomId = availableIds[Math.floor(Math.random() * availableIds.length)];
            document.getElementById('custom-client-id').value = randomId;
            addLogToAllClients(`🎲 랜덤 클라이언트 ID 선택: ${randomId}`, 'info');
        }
        
        async function stopStreaming() {
            addLogToAllClients('🛑 스트리밍 중지 요청...', 'info');
            
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-streaming/stop/', {
                    method: 'POST'
                });
                
                const data = await response.json();
                addLogToAllClients(`✅ 스트리밍 중지: ${data.status}`, 'success');
                
                // 클라이언트별 중지 메시지
                addLogToClient(1, '[CLIENT-1] Raw 스트리밍 데이터 중지됨', 'info');
                addLogToClient(2, '[CLIENT-2] Raw 스트리밍 데이터 중지됨', 'info');
                addLogToClient(3, '[CLIENT-3] Raw 스트리밍 데이터 중지됨', 'info');
                
            } catch (error) {
                addLogToAllClients(`❌ 스트리밍 중지 오류: ${error.message}`, 'error');
            }
        }
        
        function startClientDataUpdates() {
            // 통합 데이터 업데이트 시작
            if (updateInterval) clearInterval(updateInterval);
            
            updateInterval = setInterval(async () => {
                connectionCount++;
                updateCount++;
                try {
                    await updateClientSpecificData();
                    updateClientIndicator();
                } catch (error) {
                    addLogToAllClients(`❌ 데이터 업데이트 오류: ${error.message}`, 'error');
                    console.error('Data update error:', error);
                }
            }, 1500); // 1.5초마다 업데이트
            
            addLogToAllClients('✅ 통합 Raw 데이터 업데이트 시작 (1.5초 간격)', 'success');
        }
        
        async function updateClientSpecificData() {
            try {
                addLogToAllClients('📡 Raw 데이터 업데이트 중...', 'info');
                
                // 모든 클라이언트가 동일한 raw 데이터 받기
                const rawData = await getRawStreamingData();
                
                console.log('Raw 데이터 크기:', JSON.stringify(rawData).length, 'bytes');
                addLogToAllClients(`📊 Raw 데이터 크기: ${JSON.stringify(rawData).length} bytes`, 'success');
                
                // 각 클라이언트에 동일한 데이터 표시
                const jsonString = JSON.stringify(rawData, null, 2);
                document.getElementById('client-1-json').textContent = jsonString;
                document.getElementById('client-2-json').textContent = jsonString;
                document.getElementById('client-3-json').textContent = jsonString;
                
                addLogToAllClients('✅ 모든 클라이언트 JSON 업데이트 완료', 'success');
                
            } catch (error) {
                const errorMsg = `❌ 클라이언트 데이터 업데이트 실패: ${error.message}`;
                addLogToAllClients(errorMsg, 'error');
                console.error('Raw 데이터 업데이트 오류:', error);
                
                // 오류 정보를 JSON으로 표시
                const errorJson = {
                    error: error.message,
                    timestamp: new Date().toISOString(),
                    status: 'update_failed'
                };
                const errorString = JSON.stringify(errorJson, null, 2);
                document.getElementById('client-1-json').textContent = errorString;
                document.getElementById('client-2-json').textContent = errorString;
                document.getElementById('client-3-json').textContent = errorString;
            }
        }
        
        async function getRawStreamingData() {
            try {
                // 완전한 Raw 데이터 - 모든 API 응답 그대로
                const [sensorResponse, multiFrameResponse, kafkaResponse] = await Promise.all([
                    fetch('/api/v1/aria-sessions/concurrent-sensor-data/'),
                    fetch('/api/v1/aria-sessions/concurrent-multi-frames/'),
                    fetch('/api/v1/aria-sessions/kafka-messages/')
                ]);
                
                // API 응답을 그대로 파싱
                const sensorRawData = sensorResponse.ok ? await sensorResponse.json() : null;
                const cameraRawData = multiFrameResponse.ok ? await multiFrameResponse.json() : null;
                const kafkaRawData = kafkaResponse.ok ? await kafkaResponse.json() : null;
                
                // 추가로 개별 카메라 상태도 가져오기
                const cameraStatuses = await getCameraDetailedStatuses();
                
                return {
                    timestamp: new Date().toISOString(),
                    client_update_count: connectionCount,
                    
                    // 완전한 Raw API 응답들
                    concurrent_sensor_api_response: sensorRawData,
                    concurrent_camera_api_response: cameraRawData,
                    kafka_messages_api_response: kafkaRawData,
                    
                    // 개별 카메라 상태 (Raw)
                    individual_camera_statuses: cameraStatuses,
                    
                    // 시스템 메타데이터
                    system_metadata: {
                        server_time: new Date().toISOString(),
                        api_endpoints_called: [
                            '/api/v1/aria-sessions/concurrent-sensor-data/',
                            '/api/v1/aria-sessions/concurrent-multi-frames/',
                            '/api/v1/aria-sessions/kafka-messages/'
                        ],
                        data_freshness_ms: Date.now() % 1000
                    }
                };
            } catch (error) {
                return {
                    timestamp: new Date().toISOString(),
                    error: error.message, 
                    status: 'raw_data_fetch_failed',
                    attempted_apis: [
                        '/api/v1/aria-sessions/concurrent-sensor-data/',
                        '/api/v1/aria-sessions/concurrent-multi-frames/',
                        '/api/v1/aria-sessions/kafka-messages/'
                    ]
                };
            }
        }
        
        async function getCameraDetailedStatuses() {
            const cameras = ['rgb', 'slam-left', 'slam-right', 'eye-tracking'];
            const detailedStatuses = {};
            
            for (const camera of cameras) {
                try {
                    const response = await fetch(`/api/v1/aria-sessions/concurrent-latest-frame/?camera=${camera}&t=${Date.now()}`);
                    
                    // Raw HTTP 응답 정보
                    detailedStatuses[camera] = {
                        http_status: response.status,
                        http_ok: response.ok,
                        headers: {
                            'cache-control': response.headers.get('cache-control'),
                            'x-frame-number': response.headers.get('x-frame-number'),
                            'x-timestamp-ns': response.headers.get('x-timestamp-ns'),
                            'x-camera-type': response.headers.get('x-camera-type'),
                            'x-source': response.headers.get('x-source'),
                            'content-type': response.headers.get('content-type')
                        },
                        response_size_bytes: parseInt(response.headers.get('content-length')) || 0,
                        fetch_timestamp: new Date().toISOString(),
                        camera_id: camera
                    };
                    
                } catch (error) {
                    detailedStatuses[camera] = {
                        http_status: 'fetch_error',
                        error_message: error.message,
                        fetch_timestamp: new Date().toISOString(),
                        camera_id: camera
                    };
                }
            }
            return detailedStatuses;
        }
        
        function addNewClient() {
            const customId = prompt('새 클라이언트 ID를 입력하세요:', `client-${Date.now().toString().slice(-6)}`);
            if (customId) {
                document.getElementById('custom-client-id').value = customId;
                setCustomClientId();
                addLogToAllClients(`🆕 새 클라이언트 추가됨: ${customId}`, 'success');
            }
        }
        
        // 페이지 종료 시 정리
        window.addEventListener('beforeunload', function() {
            if (updateInterval) clearInterval(updateInterval);
        });
    </script>
</body>
</html>'''
        
        return HttpResponse(html_template)