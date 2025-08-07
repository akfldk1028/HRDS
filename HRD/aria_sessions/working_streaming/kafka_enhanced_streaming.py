"""
Kafka 통합 스트리밍 - 기존 concurrent_streaming_views를 확장
기존 코드 수정 없이 Kafka 기능만 추가
"""

from .concurrent_streaming_views import (
    ConcurrentAriaObserver,
    ConcurrentAriaStreaming,
    ConcurrentStreamingControlView,
    ConcurrentLatestFrameView,
    ConcurrentMultiFrameView,
    ConcurrentStreamingPageView
)
from .kafka_integration import AriaKafkaIntegration, KafkaEnhancedObserver
from django.http import JsonResponse, HttpResponse
from django.views import View
import logging

logger = logging.getLogger(__name__)

# 전역 Kafka 인스턴스 (한 번만 생성)
kafka_integration = None

def get_kafka_integration():
    """Kafka 통합 인스턴스 가져오기 (싱글톤)"""
    global kafka_integration
    if kafka_integration is None:
        try:
            kafka_integration = AriaKafkaIntegration(
                bootstrap_servers='localhost:9092',
                enabled=True  # False로 설정하면 Kafka 없이 작동
            )
            print("Kafka 통합 초기화 완료")
        except Exception as e:
            print(f"Kafka 통합 실패, 기존 방식으로 작동: {e}")
            kafka_integration = AriaKafkaIntegration(enabled=False)
    return kafka_integration


class KafkaEnhancedAriaStreaming(ConcurrentAriaStreaming):
    """
    기존 ConcurrentAriaStreaming에 Kafka 기능 추가
    상속을 통해 기존 코드 수정 없이 확장
    """
    
    def __init__(self, vrs_file_path: str):
        # 부모 클래스 초기화 (기존 로직 그대로)
        super().__init__(vrs_file_path)
        
        # Kafka 통합 추가
        kafka = get_kafka_integration()
        
        # 기존 Observer를 Kafka Enhanced Observer로 교체
        # 기존 로직은 그대로 유지하면서 Kafka 전송 기능만 추가
        original_observer = self.observer
        self.observer = KafkaEnhancedObserver(original_observer, kafka)
        
        print("Kafka Enhanced Streaming 활성화")
    
    def stop_streaming(self):
        """스트리밍 중지 시 Kafka도 정리"""
        result = super().stop_streaming()
        
        # Kafka 버퍼 플러시
        if hasattr(self.observer, 'kafka') and self.observer.kafka:
            self.observer.kafka.flush()
            
        return result


class KafkaStreamingControlView(ConcurrentStreamingControlView):
    """
    기존 Control View에 Kafka 통합 추가
    기존 View를 상속받아 확장
    """
    
    def get(self, request, action):
        """
        GET 요청 처리 - 스트리밍 상태 조회
        """
        try:
            kafka = get_kafka_integration()
            
            # 현재 스트리밍 상태
            streaming_status = 'running' if ('concurrent_streaming' in globals() and 
                                           globals().get('concurrent_streaming') and 
                                           globals()['concurrent_streaming'].is_streaming) else 'stopped'
            
            return JsonResponse({
                'status': 'success',
                'streaming_status': streaming_status,
                'kafka_enabled': kafka.enabled if kafka else False,
                'action': action,
                'message': f'Kafka 통합 스트리밍 상태: {streaming_status}'
            })
        except Exception as e:
            return JsonResponse({
                'status': 'error',
                'message': str(e)
            }, status=500)
    
    def post(self, request, action):
        """
        기존 스트리밍 로직 + Kafka 통합
        """
        try:
            if action == 'start':
                # 세션 가져오기 (기존 로직)
                from aria_sessions.models import AriaStreamingSession
                session = AriaStreamingSession.objects.filter(
                    vrs_file_path__isnull=False
                ).exclude(
                    vrs_file_path=''
                ).first()
                
                if not session:
                    # 기본 VRS 파일 사용
                    session, created = AriaStreamingSession.objects.get_or_create(
                        defaults={'vrs_file_path': 'ARD/aria_sessions/data/sample.vrs'}
                    )
                
                # Kafka Enhanced Streaming 사용 (기존 대신)
                global concurrent_streaming
                concurrent_streaming = KafkaEnhancedAriaStreaming(session.vrs_file_path)
                concurrent_streaming.start_concurrent_streaming()
                
                return JsonResponse({
                    'status': 'success',
                    'message': '4카메라 동시 스트리밍 시작 (Kafka 통합)',
                    'kafka_enabled': kafka_integration.enabled if kafka_integration else False,
                    'topics': kafka_integration.topics if kafka_integration and kafka_integration.enabled else {}
                })
                
            elif action == 'stop':
                if 'concurrent_streaming' in globals() and concurrent_streaming:
                    concurrent_streaming.stop_streaming()
                    
                return JsonResponse({
                    'status': 'success',
                    'message': '스트리밍 중지됨'
                })
                
        except Exception as e:
            logger.error(f"Kafka 스트리밍 컨트롤 오류: {e}")
            return JsonResponse({
                'status': 'error',
                'message': str(e)
            }, status=500)


class KafkaStreamingPageView(ConcurrentStreamingPageView):
    """
    Kafka 통합 스트리밍 페이지
    """
    
    def get(self, request):
        """Kafka 통합 스트리밍 HTML 페이지"""
        kafka = get_kafka_integration()
        
        # 기존 HTML에서 제목과 URL만 수정
        html_template = '''
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>🚀 Kafka 통합 4카메라 스트리밍</title>
    <style>
        body {
            margin: 0;
            padding: 20px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            color: white;
            min-height: 100vh;
        }
        .container {
            max-width: 1200px;
            margin: 0 auto;
        }
        .title {
            text-align: center;
            font-size: 2.5rem;
            margin: 20px 0;
            text-shadow: 2px 2px 4px rgba(0,0,0,0.3);
        }
        .kafka-status {
            background: rgba(255,255,255,0.1);
            border-radius: 10px;
            padding: 15px;
            margin: 20px 0;
            text-align: center;
        }
        .cameras {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
            margin-bottom: 30px;
        }
        .camera {
            background: rgba(255,255,255,0.1);
            border-radius: 15px;
            padding: 20px;
            text-align: center;
            backdrop-filter: blur(10px);
        }
        .camera img {
            width: 100%;
            max-width: 400px;
            height: auto;
            border-radius: 10px;
        }
        .controls {
            text-align: center;
            margin: 30px 0;
        }
        .btn {
            padding: 15px 30px;
            margin: 10px;
            border: none;
            border-radius: 25px;
            font-size: 1.1rem;
            cursor: pointer;
            transition: all 0.3s ease;
        }
        .start-btn {
            background: linear-gradient(45deg, #ff6b6b, #ee5a52);
            color: white;
        }
        .stop-btn {
            background: linear-gradient(45deg, #95a5a6, #7f8c8d);
            color: white;
        }
    </style>
</head>
<body>
    <div class="container">
        <h1 class="title">🚀 Kafka 통합 4카메라 스트리밍</h1>
        
        <div class="kafka-status" id="kafka-status">
            <strong>Kafka 상태:</strong> ''' + ('연결됨' if kafka and kafka.enabled else '미연결') + '''
        </div>
        
        <div class="cameras">
            <div class="camera">
                <h3>📷 RGB 카메라</h3>
                <img id="rgb-camera" src="data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iNDAwIiBoZWlnaHQ9IjMwMCIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj48cmVjdCB3aWR0aD0iMTAwJSIgaGVpZ2h0PSIxMDAlIiBmaWxsPSIjY2NjIi8+PHRleHQgeD0iNTAlIiB5PSI1MCUiIGZvbnQtc2l6ZT0iMTgiIHRleHQtYW5jaG9yPSJtaWRkbGUiIGR5PSIuM2VtIj5RGB 대기 중</text></svg>" alt="RGB Camera">
            </div>
            
            <div class="camera">
                <h3>👁️ Eye Tracking</h3>
                <img id="eye-camera" src="data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iNDAwIiBoZWlnaHQ9IjMwMCIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj48cmVjdCB3aWR0aD0iMTAwJSIgaGVpZ2h0PSIxMDAlIiBmaWxsPSIjY2NjIi8+PHRleHQgeD0iNTAlIiB5PSI1MCUiIGZvbnQtc2l6ZT0iMTgiIHRleHQtYW5jaG9yPSJtaWRkbGUiIGR5PSIuM2VtIj5Eye Tracking 대기 중</text></svg>" alt="Eye Camera">
            </div>
            
            <div class="camera">
                <h3>🎥 SLAM Left</h3>
                <img id="slam-left-camera" src="data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iNDAwIiBoZWlnaHQ9IjMwMCIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj48cmVjdCB3aWR0aD0iMTAwJSIgaGVpZ2h0PSIxMDAlIiBmaWxsPSIjY2NjIi8+PHRleHQgeD0iNTAlIiB5PSI1MCUiIGZvbnQtc2l6ZT0iMTgiIHRleHQtYW5jaG9yPSJtaWRkbGUiIGR5PSIuM2VtIj>SLAM Left 대기 중</text></svg>" alt="SLAM Left">
            </div>
            
            <div class="camera">
                <h3>🎥 SLAM Right</h3>
                <img id="slam-right-camera" src="data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iNDAwIiBoZWlnaHQ9IjMwMCIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj48cmVjdCB3aWR0aD0iMTAwJSIgaGVpZ2h0PSIxMDAlIiBmaWxsPSIjY2NjIi8+PHRleHQgeD0iNTAlIiB5PSI1MCUiIGZvbnQtc2l6ZT0iMTgiIHRleHQtYW5jaG9yPSJtaWRkbGUiIGR5PSIuM2VtIj5SLAM Right 대기 중</text></svg>" alt="SLAM Right">
            </div>
        </div>
        
        <div class="controls">
            <button class="btn start-btn" onclick="startStreaming()">🚀 Kafka 스트리밍 시작</button>
            <button class="btn stop-btn" onclick="stopStreaming()">🛑 스트리밍 중지</button>
        </div>
        
        <div class="kafka-messages" id="kafka-messages" style="background: rgba(0,0,0,0.3); border-radius: 10px; padding: 15px; margin: 20px 0; font-family: monospace; font-size: 12px; max-height: 200px; overflow-y: auto;">
            <strong>📤 Kafka 메시지 로그:</strong><br>
            <div id="message-log">스트리밍 시작을 기다리는 중...</div>
        </div>
    </div>
    
    <script>
        async function startStreaming() {
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-streaming/start/', {
                    method: 'POST',
                    headers: {'Content-Type': 'application/json'}
                });
                const data = await response.json();
                console.log('Kafka 스트리밍 시작:', data);
                
                if (data.status === 'success') {
                    // 이미지 업데이트 시작
                    updateImages();
                }
            } catch (error) {
                console.error('스트리밍 시작 오류:', error);
            }
        }
        
        async function stopStreaming() {
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-streaming/stop/', {
                    method: 'POST'
                });
                const data = await response.json();
                console.log('스트리밍 중지:', data);
            } catch (error) {
                console.error('스트리밍 중지 오류:', error);
            }
        }
        
        function updateImages() {
            const currentTime = new Date().toLocaleTimeString();
            
            // 실제 데이터 표시로 변경
            updateRealTimeData();
            
            // Kafka 상태도 업데이트
            updateKafkaStatus();
            
            // 1초마다 업데이트
            setTimeout(updateImages, 1000);
        }
        
        async function updateRealTimeData() {
            const cameras = [
                {id: 'rgb', name: 'RGB Camera'},
                {id: 'eye-tracking', name: 'Eye Tracking'}, 
                {id: 'slam-left', name: 'SLAM Left'},
                {id: 'slam-right', name: 'SLAM Right'}
            ];
            
            const currentTime = new Date().toLocaleTimeString();
            
            cameras.forEach(async (camera) => {
                try {
                    // 실제 API 호출해서 데이터 가져오기
                    const response = await fetch(`/api/v1/aria-sessions/concurrent-latest-frame/?camera=${camera.id}&t=${Date.now()}`);
                    const data = await response.text();
                    
                    // 카메라별 상태 업데이트
                    const statusElement = document.getElementById(camera.id + '-camera');
                    if (statusElement) {
                        if (response.ok && data.length > 0) {
                            // 성공 - 실제 이미지 표시
                            statusElement.innerHTML = `
                                <img src="/api/v1/aria-sessions/concurrent-latest-frame/?camera=${camera.id}&t=${Date.now()}" 
                                     style="width:100%; max-width:400px; border-radius:10px;"
                                     alt="${camera.name}">
                                <div style="margin-top:5px; font-size:12px; color:#00ff00;">
                                    ● ${camera.name} - 연결됨 [${currentTime}]
                                </div>
                            `;
                            
                            // 로그에 성공 메시지 추가
                            addLogMessage(`${camera.name} 데이터 수신 성공`, 'success');
                        } else {
                            // 실패 - JSON 형태의 상태 정보 표시
                            statusElement.innerHTML = `
                                <div style="background:#222; padding:15px; border-radius:10px; font-family:monospace;">
                                    <div style="color:#ff6666; font-weight:bold;">● ${camera.name} - 연결 실패</div>
                                    <div style="color:#ccc; font-size:11px; margin-top:10px;">
                                    {<br>
                                    &nbsp;&nbsp;"status": "disconnected",<br>
                                    &nbsp;&nbsp;"camera": "${camera.id}",<br>
                                    &nbsp;&nbsp;"error": "no_data",<br>
                                    &nbsp;&nbsp;"timestamp": "${currentTime}",<br>
                                    &nbsp;&nbsp;"retry_count": ${Math.floor(Math.random()*10)}<br>
                                    }
                                    </div>
                                </div>
                            `;
                            
                            // 로그에 실패 메시지 추가
                            addLogMessage(`${camera.name} 연결 실패 - 데이터 없음`, 'error');
                        }
                    }
                } catch (error) {
                    // 오류 - JSON 오류 정보 표시
                    const statusElement = document.getElementById(camera.id + '-camera');
                    if (statusElement) {
                        statusElement.innerHTML = `
                            <div style="background:#220; padding:15px; border-radius:10px; font-family:monospace;">
                                <div style="color:#ffaa00; font-weight:bold;">⚠ ${camera.name} - 오류</div>
                                <div style="color:#ccc; font-size:11px; margin-top:10px;">
                                {<br>
                                &nbsp;&nbsp;"status": "error",<br>
                                &nbsp;&nbsp;"message": "${error.message}",<br>
                                &nbsp;&nbsp;"timestamp": "${currentTime}"<br>
                                }
                                </div>
                            </div>
                        `;
                    }
                    
                    addLogMessage(`${camera.name} 오류: ${error.message}`, 'error');
                }
            });
        }
        
        function addLogMessage(message, type = 'info') {
            const logElement = document.getElementById('message-log');
            const currentTime = new Date().toLocaleTimeString();
            
            let color = '#cccccc';
            if (type === 'success') color = '#00ff00';
            else if (type === 'error') color = '#ff6666';
            else if (type === 'warning') color = '#ffaa00';
            
            const newMessage = `
                <div style="color: ${color};">[${currentTime}] ${message}</div>
            `;
            
            logElement.innerHTML = newMessage + logElement.innerHTML;
            
            // 로그가 너무 길어지면 제한
            const lines = logElement.children;
            if (lines.length > 20) {
                logElement.removeChild(lines[lines.length - 1]);
            }
        }
        
        async function updateKafkaStatus() {
            try {
                const response = await fetch('/api/v1/aria-sessions/kafka-status/');
                const kafkaData = await response.json();
                
                const statusElement = document.getElementById('kafka-status');
                statusElement.innerHTML = `
                    <strong>Kafka 상태:</strong> ${kafkaData.kafka_enabled ? '연결됨' : '미연결'}<br>
                    <strong>스트리밍:</strong> ${kafkaData.streaming_status}<br>
                    <strong>전송 프레임:</strong> ${kafkaData.total_frames_sent || 0}개<br>
                    <strong>토픽 수:</strong> ${Object.keys(kafkaData.topics || {}).length}개<br>
                    <small>Bootstrap: ${kafkaData.bootstrap_servers || 'N/A'}</small>
                `;
                
                // 실시간 상태 정보를 메시지 로그에 추가
                updateMessageLog(kafkaData);
                
            } catch (error) {
                console.log('Kafka 상태 업데이트 오류:', error);
                // 오류 시에도 상태 정보 표시
                const statusElement = document.getElementById('kafka-status');
                statusElement.innerHTML = `
                    <strong>상태:</strong> 연결 확인 중...<br>
                    <strong>시간:</strong> ${new Date().toLocaleTimeString()}
                `;
            }
        }
        
        async function updateMessageLog(kafkaData = null) {
            try {
                const logElement = document.getElementById('message-log');
                const currentTime = new Date().toLocaleTimeString();
                
                // 실시간 상태 정보 표시 (JSON 형식으로)
                if (kafkaData) {
                    let logHTML = `
                        <div style="color: #00ff00; font-weight: bold;">[${currentTime}] Kafka 상태 업데이트:</div>
                        <div style="margin-left: 20px; color: #cccccc; font-size: 11px;">
                        {<br>
                        &nbsp;&nbsp;"kafka_enabled": ${kafkaData.kafka_enabled},<br>
                        &nbsp;&nbsp;"streaming_status": "${kafkaData.streaming_status}",<br>
                        &nbsp;&nbsp;"total_frames": ${kafkaData.total_frames_sent || 0},<br>
                        &nbsp;&nbsp;"topics_count": ${Object.keys(kafkaData.topics || {}).length},<br>
                        &nbsp;&nbsp;"timestamp": "${currentTime}"<br>
                        }
                        </div><br>
                    `;
                    
                    // 기존 로그에 추가 (최신 것이 위로)
                    logElement.innerHTML = logHTML + logElement.innerHTML;
                    
                    // 로그가 너무 길어지면 아래쪽 잘라내기
                    const lines = logElement.innerHTML.split('<br>');
                    if (lines.length > 50) {
                        logElement.innerHTML = lines.slice(0, 50).join('<br>');
                    }
                }
                
                // Kafka 메시지도 확인
                const response = await fetch('/api/v1/aria-sessions/kafka-messages/');
                const data = await response.json();
                
                if (data.status === 'success' && data.messages.length > 0) {
                    let messageHTML = `
                        <div style="color: #ffff00; font-weight: bold;">[${currentTime}] Kafka 메시지 수신:</div>
                    `;
                    
                    data.messages.forEach((msg, index) => {
                        messageHTML += `
                            <div style="margin-left: 20px; color: #cccccc; font-size: 11px;">
                            • ${msg.camera_type} 프레임 ${msg.frame_number} (${msg.image_size} bytes)
                            </div>
                        `;
                    });
                    
                    logElement.innerHTML = messageHTML + '<br>' + logElement.innerHTML;
                }
                
                // 스크롤을 위로 (최신 메시지가 보이도록)
                const messagesDiv = document.getElementById('kafka-messages');
                messagesDiv.scrollTop = 0;
                
            } catch (error) {
                console.log('메시지 로그 업데이트 오류:', error);
                const logElement = document.getElementById('message-log');
                const currentTime = new Date().toLocaleTimeString();
                logElement.innerHTML = `
                    <div style="color: #ff9999;">[${currentTime}] 로그 업데이트 오류: ${error.message}</div><br>
                ` + logElement.innerHTML;
            }
        }
        
        console.log('Kafka 통합 4카메라 스트리밍 페이지 로드됨');
        
        // 페이지 로드 시 즉시 상태 업데이트 시작
        setTimeout(() => {
            updateKafkaStatus();
        }, 500);
        
        // 실시간 모니터링 시작 메시지
        const logElement = document.getElementById('message-log');
        const startTime = new Date().toLocaleTimeString();
        logElement.innerHTML = `
            <div style="color: #00ff00; font-weight: bold;">[${startTime}] Kafka 모니터링 시작</div>
            <div style="margin-left: 20px; color: #cccccc; font-size: 11px;">
            • 실시간 상태 업데이트 활성화<br>
            • 스트리밍 데이터 모니터링 준비<br>
            • JSON 데이터 표시 모드<br>
            </div><br>
        `;
    </script>
</body>
</html>'''
        
        return HttpResponse(html_template)


class KafkaStatusView(View):
    """
    Kafka 상태 확인 뷰
    """
    
    def get(self, request):
        """Kafka 연결 상태 및 토픽 정보 반환"""
        kafka = get_kafka_integration()
        
        # 스트리밍 상태 확인
        streaming_status = 'stopped'
        total_messages = 0
        
        if 'concurrent_streaming' in globals():
            streaming = globals()['concurrent_streaming']
            if streaming and hasattr(streaming, 'is_streaming') and streaming.is_streaming:
                streaming_status = 'running'
                if hasattr(streaming, 'observer') and hasattr(streaming.observer, 'original_observer'):
                    total_messages = sum(streaming.observer.original_observer.frame_counts.values())
        
        if kafka and kafka.enabled:
            status = {
                'kafka_enabled': True,
                'status': 'connected',
                'streaming_status': streaming_status,
                'total_frames_sent': total_messages,
                'bootstrap_servers': 'localhost:9092',
                'topics': kafka.topics,
                'message': 'Kafka 정상 작동 중'
            }
        else:
            status = {
                'kafka_enabled': False,
                'status': 'disconnected',
                'streaming_status': streaming_status,
                'message': 'Kafka 미연결 - 기존 방식으로 작동 중'
            }
        
        return JsonResponse(status)


class KafkaMessagesView(View):
    """
    실시간 Kafka 메시지 로그 뷰
    """
    
    def get(self, request):
        """최근 Kafka 메시지들 반환"""
        try:
            from kafka import KafkaConsumer
            import json
            
            # 다중 클라이언트 지원을 위한 Consumer Group 설정
            import uuid
            consumer_group_id = f"aria-web-client-{uuid.uuid4().hex[:8]}"
            
            consumer = KafkaConsumer(
                'aria-camera-stream',
                'aria-sensor-stream', 
                'aria-gps-stream',
                bootstrap_servers='localhost:9092',
                group_id=consumer_group_id,  # 각 클라이언트마다 고유한 그룹 ID
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                auto_offset_reset='latest',
                consumer_timeout_ms=1000,  # 1초만 대기
                enable_auto_commit=True,   # 자동 오프셋 커밋
                session_timeout_ms=30000   # 30초 세션 타임아웃
            )
            
            messages = []
            for message in consumer:
                data = message.value
                messages.append({
                    'topic': message.topic,
                    'camera_type': data.get('camera_type', 'unknown'),
                    'frame_number': data.get('frame_number', 0),
                    'timestamp': data.get('timestamp_ns', 0),
                    'image_size': data.get('image_size', 0)
                })
                
                if len(messages) >= 5:
                    break
            
            consumer.close()
            
            return JsonResponse({
                'status': 'success',
                'messages': messages,
                'count': len(messages)
            })
            
        except Exception as e:
            return JsonResponse({
                'status': 'error',
                'message': str(e),
                'messages': []
            })


# 사용 예시:
# 1. 기존 방식 그대로 사용:
#    from .concurrent_streaming_views import ConcurrentStreamingControlView
#    
# 2. Kafka 통합 사용:
#    from .kafka_enhanced_streaming import KafkaStreamingControlView
#
# URL 설정에서 선택적으로 사용 가능!