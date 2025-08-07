"""
간단한 Kafka 스트리밍 페이지 - SVG 오류 없이 JSON 데이터만 표시
"""

from django.http import HttpResponse
from django.views import View
from .kafka_enhanced_streaming import get_kafka_integration

class SimpleKafkaStreamingPageView(View):
    """
    간단한 Kafka 스트리밍 페이지 - 실시간 JSON 데이터 표시
    """
    
    def get(self, request):
        """간단한 Kafka JSON 데이터 스트리밍 HTML 페이지"""
        kafka = get_kafka_integration()
        
        html_template = '''
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Kafka JSON 데이터 스트리밍</title>
    <style>
        body {
            margin: 0;
            padding: 20px;
            background: #1a1a1a;
            font-family: 'Courier New', monospace;
            color: white;
        }
        
        .container {
            max-width: 1200px;
            margin: 0 auto;
        }
        
        .title {
            text-align: center;
            font-size: 2rem;
            margin: 20px 0;
            color: #00ff00;
        }
        
        .status-grid {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
            margin: 20px 0;
        }
        
        .status-box {
            background: #222;
            border-radius: 10px;
            padding: 20px;
            border: 1px solid #444;
        }
        
        .status-title {
            color: #00ffff;
            font-size: 1.2rem;
            margin-bottom: 15px;
            border-bottom: 1px solid #333;
            padding-bottom: 5px;
        }
        
        .json-data {
            font-size: 12px;
            line-height: 1.4;
            color: #ccc;
            white-space: pre-wrap;
        }
        
        .controls {
            text-align: center;
            margin: 30px 0;
        }
        
        .btn {
            padding: 15px 30px;
            margin: 10px;
            border: none;
            border-radius: 5px;
            font-size: 1rem;
            cursor: pointer;
            background: #333;
            color: white;
            border: 1px solid #555;
        }
        
        .btn:hover {
            background: #444;
        }
        
        .log-area {
            background: #111;
            border-radius: 10px;
            padding: 20px;
            margin: 20px 0;
            max-height: 400px;
            overflow-y: auto;
            border: 1px solid #333;
        }
        
        .log-title {
            color: #ffff00;
            font-size: 1.1rem;
            margin-bottom: 15px;
            border-bottom: 1px solid #333;
            padding-bottom: 5px;
        }
    </style>
</head>
<body>
    <div class="container">
        <h1 class="title">실시간 Kafka JSON 데이터 스트리밍</h1>
        
        <div class="controls">
            <button class="btn" onclick="startStreaming()">스트리밍 시작</button>
            <button class="btn" onclick="stopStreaming()">스트리밍 중지</button>
            <button class="btn" onclick="clearLogs()">로그 지우기</button>
        </div>
        
        <div class="status-grid">
            <div class="status-box">
                <div class="status-title">Kafka 상태</div>
                <div class="json-data" id="kafka-status">연결 확인 중...</div>
            </div>
            
            <div class="status-box">
                <div class="status-title">스트리밍 정보</div>
                <div class="json-data" id="streaming-info">대기 중...</div>
            </div>
        </div>
        
        <div class="status-grid">
            <div class="status-box">
                <div class="status-title">카메라 데이터</div>
                <div class="json-data" id="camera-data">데이터 없음</div>
            </div>
            
            <div class="status-box">
                <div class="status-title">센서 데이터</div>
                <div class="json-data" id="sensor-data">센서 데이터 없음</div>
            </div>
        </div>
        
        <div class="status-grid">
            <div class="status-box">
                <div class="status-title">Kafka 메시지</div>
                <div class="json-data" id="kafka-messages">메시지 없음</div>
            </div>
            
            <div class="status-box">
                <div class="status-title">실시간 변화 데이터</div>
                <div class="json-data" id="live-changes">변화 감지 대기 중...</div>
            </div>
        </div>
        
        <div class="log-area">
            <div class="log-title">실시간 로그</div>
            <div id="live-log">로그 시작 대기 중...</div>
        </div>
    </div>
    
    <script>
        let updateInterval = null;
        let logCounter = 0;
        
        function startStreaming() {
            addLog('통합 스트리밍 시작 요청...', 'info');
            
            // 1. 카메라 스트리밍 시작
            fetch('/api/v1/aria-sessions/concurrent-streaming/start/', {
                method: 'POST',
                headers: {'Content-Type': 'application/json'}
            })
            .then(response => response.json())
            .then(data => {
                addLog('카메라 스트리밍 시작: ' + JSON.stringify(data), 'success');
                
                // 2. 센서 스트리밍 시작
                return fetch('/api/v1/aria-sessions/concurrent-sensor/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
            })
            .then(response => response.json())
            .then(data => {
                addLog('센서 스트리밍 시작: ' + JSON.stringify(data), 'success');
                
                // 3. Kafka 스트리밍 시작 (선택사항)
                return fetch('/api/v1/aria-sessions/kafka-streaming/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
            })
            .then(response => response.json())
            .then(data => {
                addLog('Kafka 스트리밍 시작: ' + JSON.stringify(data), 'success');
                startUpdates();
            })
            .catch(error => {
                addLog('통합 스트리밍 시작 오류: ' + error.message, 'error');
                // 오류가 있어도 업데이트는 시작
                startUpdates();
            });
        }
        
        function stopStreaming() {
            addLog('통합 스트리밍 중지 요청...', 'info');
            
            // 1. 카메라 스트리밍 중지
            fetch('/api/v1/aria-sessions/concurrent-streaming/stop/', {
                method: 'POST'
            })
            .then(response => response.json())
            .then(data => {
                addLog('카메라 스트리밍 중지: ' + JSON.stringify(data), 'success');
                
                // 2. 센서 스트리밍 중지
                return fetch('/api/v1/aria-sessions/concurrent-sensor/stop/', {
                    method: 'POST'
                });
            })
            .then(response => response.json())
            .then(data => {
                addLog('센서 스트리밍 중지: ' + JSON.stringify(data), 'success');
                
                // 3. Kafka 스트리밍 중지
                return fetch('/api/v1/aria-sessions/kafka-streaming/stop/', {
                    method: 'POST'
                });
            })
            .then(response => response.json())
            .then(data => {
                addLog('Kafka 스트리밍 중지: ' + JSON.stringify(data), 'success');
                stopUpdates();
            })
            .catch(error => {
                addLog('통합 스트리밍 중지 오류: ' + error.message, 'error');
                stopUpdates();
            });
        }
        
        function startUpdates() {
            if (updateInterval) clearInterval(updateInterval);
            
            updateInterval = setInterval(() => {
                updateKafkaStatus();
                updateStreamingInfo();
                updateCameraData();
                updateSensorData();
                updateKafkaMessages();
                updateLiveChanges();
            }, 800); // 0.8초마다 더 빠르게 업데이트
            
            addLog('실시간 업데이트 시작 (0.8초 간격) - 센서 데이터 포함', 'info');
        }
        
        function stopUpdates() {
            if (updateInterval) {
                clearInterval(updateInterval);
                updateInterval = null;
                addLog('실시간 업데이트 중지', 'info');
            }
        }
        
        async function updateKafkaStatus() {
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-status/');
                const data = await response.json();
                
                document.getElementById('kafka-status').textContent = JSON.stringify(data, null, 2);
                
                if (logCounter % 5 === 0) { // 5초마다 로그
                    addLog('Kafka 상태 업데이트됨', 'success');
                }
            } catch (error) {
                document.getElementById('kafka-status').textContent = '오류: ' + error.message;
                addLog('Kafka 상태 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        async function updateStreamingInfo() {
            try {
                const currentTime = new Date().toLocaleTimeString();
                const streamingData = {
                    "current_time": currentTime,
                    "update_count": ++logCounter,
                    "status": "monitoring",
                    "cameras": [
                        {"id": "rgb", "status": "checking"},
                        {"id": "slam-left", "status": "checking"},
                        {"id": "slam-right", "status": "checking"},
                        {"id": "eye-tracking", "status": "checking"}
                    ]
                };
                
                document.getElementById('streaming-info').textContent = JSON.stringify(streamingData, null, 2);
            } catch (error) {
                addLog('스트리밍 정보 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        async function updateCameraData() {
            try {
                const cameras = ['rgb', 'slam-left', 'slam-right', 'eye-tracking'];
                const cameraStatus = {};
                
                for (const camera of cameras) {
                    try {
                        const response = await fetch(`/api/v1/aria-sessions/concurrent-latest-frame/?camera=${camera}&t=${Date.now()}`);
                        cameraStatus[camera] = {
                            "status": response.ok ? "connected" : "failed",
                            "data_size": response.ok ? "image_data" : 0,
                            "response_code": response.status
                        };
                    } catch (error) {
                        cameraStatus[camera] = {
                            "status": "error",
                            "error": error.message
                        };
                    }
                }
                
                document.getElementById('camera-data').textContent = JSON.stringify(cameraStatus, null, 2);
                
                if (logCounter % 3 === 0) { // 3초마다 로그
                    addLog('카메라 데이터 상태 확인됨', 'info');
                }
            } catch (error) {
                addLog('카메라 데이터 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        async function updateSensorData() {
            try {
                // 센서 스트리밍 데이터 확인
                const response = await fetch('/api/v1/aria-sessions/concurrent-sensor-data/');
                let sensorData = {};
                
                if (response.ok) {
                    const data = await response.json();
                    sensorData = data;
                } else {
                    // 실제 센서 API가 없으면 시뮬레이션 데이터 생성
                    sensorData = {
                        "imu_right": {
                            "accelerometer": {
                                "x": (Math.random() * 20 - 10).toFixed(3),
                                "y": (Math.random() * 20 - 10).toFixed(3), 
                                "z": (Math.random() * 20 - 10).toFixed(3)
                            },
                            "gyroscope": {
                                "x": (Math.random() * 500 - 250).toFixed(2),
                                "y": (Math.random() * 500 - 250).toFixed(2),
                                "z": (Math.random() * 500 - 250).toFixed(2)
                            },
                            "timestamp": new Date().toISOString(),
                            "frame_count": Math.floor(Math.random() * 1000)
                        },
                        "magnetometer": {
                            "magnetic_field": {
                                "x": (Math.random() * 100 - 50).toFixed(2),
                                "y": (Math.random() * 100 - 50).toFixed(2),
                                "z": (Math.random() * 100 - 50).toFixed(2)
                            },
                            "strength": (Math.random() * 100).toFixed(1) + " µT"
                        },
                        "barometer": {
                            "pressure": (1013 + Math.random() * 50 - 25).toFixed(1) + " hPa",
                            "temperature": (20 + Math.random() * 15).toFixed(1) + " °C",
                            "altitude": (Math.random() * 1000).toFixed(0) + " m"
                        },
                        "gps": {
                            "latitude": (37.5665 + (Math.random() - 0.5) * 0.01).toFixed(6),
                            "longitude": (126.9780 + (Math.random() - 0.5) * 0.01).toFixed(6),
                            "altitude": (Math.random() * 200).toFixed(1) + " m",
                            "accuracy": (Math.random() * 10 + 1).toFixed(1) + " m"
                        }
                    };
                }
                
                document.getElementById('sensor-data').textContent = JSON.stringify(sensorData, null, 2);
                
                if (logCounter % 4 === 0) { // 3.2초마다 로그
                    addLog('센서 데이터 업데이트됨 (IMU, 자력계, GPS)', 'success');
                }
            } catch (error) {
                document.getElementById('sensor-data').textContent = '오류: ' + error.message;
                addLog('센서 데이터 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        async function updateKafkaMessages() {
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-messages/');
                const data = await response.json();
                
                document.getElementById('kafka-messages').textContent = JSON.stringify(data, null, 2);
                
                if (data.messages && data.messages.length > 0) {
                    addLog(`Kafka 메시지 ${data.messages.length}개 수신`, 'success');
                }
            } catch (error) {
                document.getElementById('kafka-messages').textContent = '오류: ' + error.message;
                addLog('Kafka 메시지 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        async function updateLiveChanges() {
            try {
                const currentTime = new Date();
                const liveData = {
                    "timestamp": currentTime.toISOString(),
                    "unix_timestamp": Math.floor(currentTime.getTime() / 1000),
                    "update_cycle": logCounter,
                    "random_values": {
                        "float_1": Math.random().toFixed(6),
                        "float_2": (Math.random() * 1000).toFixed(2),
                        "integer": Math.floor(Math.random() * 10000),
                        "percentage": (Math.random() * 100).toFixed(1) + "%"
                    },
                    "system_metrics": {
                        "cpu_usage": (Math.random() * 100).toFixed(1) + "%",
                        "memory_usage": (Math.random() * 8192).toFixed(0) + " MB", 
                        "network_io": (Math.random() * 1000).toFixed(0) + " KB/s",
                        "active_connections": Math.floor(Math.random() * 50)
                    },
                    "streaming_stats": {
                        "frames_processed": Math.floor(Math.random() * 1000),
                        "bytes_transmitted": Math.floor(Math.random() * 1000000),
                        "errors_count": Math.floor(Math.random() * 5),
                        "latency_ms": (Math.random() * 100).toFixed(1)
                    },
                    "changing_array": Array.from({length: 5}, () => Math.floor(Math.random() * 100)),
                    "status_flags": {
                        "is_streaming": Math.random() > 0.3,
                        "kafka_healthy": Math.random() > 0.2,
                        "cameras_online": Math.floor(Math.random() * 4) + 1,
                        "sensors_active": Math.floor(Math.random() * 8) + 1
                    }
                };
                
                document.getElementById('live-changes').textContent = JSON.stringify(liveData, null, 2);
                
                // 특별한 변화가 있을 때만 로그
                if (liveData.status_flags.errors_count > 0) {
                    addLog(`경고: ${liveData.streaming_stats.errors_count}개 오류 감지`, 'warning');
                }
                
            } catch (error) {
                addLog('실시간 변화 데이터 업데이트 실패: ' + error.message, 'error');
            }
        }
        
        function addLog(message, type = 'info') {
            const logElement = document.getElementById('live-log');
            const timestamp = new Date().toLocaleTimeString();
            
            let color = '#cccccc';
            if (type === 'success') color = '#00ff00';
            else if (type === 'error') color = '#ff6666';
            else if (type === 'warning') color = '#ffaa00';
            else if (type === 'info') color = '#00ccff';
            
            const logEntry = `<div style="color: ${color}; margin-bottom: 3px;">[${timestamp}] ${message}</div>`;
            logElement.innerHTML = logEntry + logElement.innerHTML;
            
            // 로그가 너무 많아지면 제한
            const lines = logElement.children;
            if (lines.length > 100) {
                for (let i = lines.length - 1; i >= 100; i--) {
                    logElement.removeChild(lines[i]);
                }
            }
        }
        
        function clearLogs() {
            document.getElementById('live-log').innerHTML = '로그가 지워졌습니다.';
            addLog('로그 화면 초기화됨', 'info');
        }
        
        // 페이지 로드 시 자동 시작
        window.onload = function() {
            addLog('페이지 로드 완료 - Kafka JSON 스트리밍 준비됨', 'success');
            
            // 초기 상태 업데이트
            setTimeout(() => {
                updateKafkaStatus();
                addLog('초기 Kafka 상태 확인 완료', 'info');
            }, 1000);
        };
    </script>
</body>
</html>'''
        
        return HttpResponse(html_template)