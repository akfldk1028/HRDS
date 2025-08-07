"""
MPS (Machine Perception Services) Views
Eye Gaze, Hand Tracking, SLAM 데이터 스트리밍 API
"""

from django.http import JsonResponse, HttpResponse
from django.views import View
from django.views.decorators.csrf import csrf_exempt
from django.utils.decorators import method_decorator
from rest_framework import viewsets
from rest_framework.decorators import action
from rest_framework.response import Response
from rest_framework import filters
from django_filters.rest_framework import DjangoFilterBackend
from django.db import models

import json
import logging

from .models import (
    MPSSession, EyeGazeData, HandTrackingData, 
    SLAMData, SLAMPointCloud, MPSStreamingStats
)
from .mps_streaming import get_mps_streaming

logger = logging.getLogger(__name__)


class MPSSessionViewSet(viewsets.ModelViewSet):
    """MPS 세션 관리 ViewSet"""
    queryset = MPSSession.objects.all()
    filter_backends = [DjangoFilterBackend, filters.SearchFilter, filters.OrderingFilter]
    filterset_fields = ['status', 'enable_eye_gaze', 'enable_hand_tracking', 'enable_slam']
    search_fields = ['session_id', 'vrs_file_path']
    ordering_fields = ['created_at', 'started_at']
    ordering = ['-created_at']
    
    @action(detail=True, methods=['post'])
    def start_session(self, request, pk=None):
        """세션 시작"""
        session = self.get_object()
        session.status = 'STREAMING'
        session.save()
        return Response({'status': 'started', 'session_id': session.session_id})
    
    @action(detail=True, methods=['post'])
    def stop_session(self, request, pk=None):
        """세션 중지"""
        session = self.get_object()
        session.status = 'COMPLETED'
        session.save()
        return Response({'status': 'stopped', 'session_id': session.session_id})


class EyeGazeDataViewSet(viewsets.ReadOnlyModelViewSet):
    """Eye Gaze 데이터 ViewSet"""
    queryset = EyeGazeData.objects.all()
    filter_backends = [DjangoFilterBackend, filters.OrderingFilter]
    filterset_fields = ['session', 'gaze_type']
    ordering_fields = ['tracking_timestamp_us', 'frame_number']
    ordering = ['tracking_timestamp_us']
    
    @action(detail=False, methods=['get'])
    def gaze_heatmap(self, request):
        """시선 히트맵 데이터"""
        gaze_data = self.get_queryset()[:1000]  # 최근 1000개
        heatmap_data = []
        
        for gaze in gaze_data:
            heatmap_data.append({
                'left_yaw': gaze.left_yaw_rads_cpf,
                'right_yaw': gaze.right_yaw_rads_cpf,
                'pitch': gaze.pitch_rads_cpf,
                'depth': gaze.depth_m,
                'timestamp': gaze.tracking_timestamp_us
            })
        
        return Response({'heatmap_data': heatmap_data})


class HandTrackingDataViewSet(viewsets.ReadOnlyModelViewSet):
    """Hand Tracking 데이터 ViewSet"""
    queryset = HandTrackingData.objects.all()
    filter_backends = [DjangoFilterBackend, filters.OrderingFilter]
    filterset_fields = ['session']
    ordering_fields = ['tracking_timestamp_us', 'frame_number']
    ordering = ['tracking_timestamp_us']
    
    @action(detail=False, methods=['get'])
    def hand_statistics(self, request):
        """손 트래킹 통계"""
        hand_data = self.get_queryset()
        
        stats = {
            'total_frames': hand_data.count(),
            'avg_left_confidence': hand_data.aggregate(
                avg_conf=models.Avg('left_tracking_confidence')
            )['avg_conf'] or 0,
            'avg_right_confidence': hand_data.aggregate(
                avg_conf=models.Avg('right_tracking_confidence')
            )['avg_conf'] or 0,
            'active_sessions': hand_data.values('session').distinct().count()
        }
        
        return Response(stats)


class SLAMDataViewSet(viewsets.ReadOnlyModelViewSet):
    """SLAM 데이터 ViewSet"""
    queryset = SLAMData.objects.all()
    filter_backends = [DjangoFilterBackend, filters.OrderingFilter]
    filterset_fields = ['session', 'trajectory_type']
    ordering_fields = ['tracking_timestamp_us', 'quality_score']
    ordering = ['tracking_timestamp_us']
    
    @action(detail=False, methods=['get'])
    def trajectory_path(self, request):
        """전체 궤적 경로 데이터"""
        slam_data = self.get_queryset()[:2000]  # 최근 2000개
        trajectory = []
        
        for slam in slam_data:
            trajectory.append({
                'x': slam.tx_odometry_device,
                'y': slam.ty_odometry_device,
                'z': slam.tz_odometry_device,
                'qw': slam.qw_odometry_device,
                'qx': slam.qx_odometry_device,
                'qy': slam.qy_odometry_device,
                'qz': slam.qz_odometry_device,
                'quality': slam.quality_score,
                'timestamp': slam.tracking_timestamp_us
            })
        
        return Response({'trajectory': trajectory})


@method_decorator(csrf_exempt, name='dispatch')
class MPSStreamingControlView(View):
    """MPS 스트리밍 제어 API"""
    
    def post(self, request, action):
        """스트리밍 제어 - start/stop"""
        try:
            streaming = get_mps_streaming()
            
            if action == 'start':
                result = streaming.start_mps_streaming()
                return JsonResponse({
                    'status': 'success',
                    'message': result,
                    'streaming': streaming.is_streaming,
                    'data_types': ['eye_gaze', 'hand_tracking', 'slam_trajectory']
                })
            
            elif action == 'stop':
                result = streaming.stop_mps_streaming()
                return JsonResponse({
                    'status': 'success',
                    'message': result,
                    'streaming': streaming.is_streaming
                })
            
            else:
                return JsonResponse({
                    'status': 'error',
                    'message': f'Invalid action: {action}'
                }, status=400)
                
        except Exception as e:
            logger.error(f"MPS 스트리밍 제어 오류: {e}")
            return JsonResponse({
                'status': 'error',
                'message': str(e)
            }, status=500)
    
    def get(self, request, action):
        """스트리밍 상태 조회"""
        try:
            streaming = get_mps_streaming()
            
            return JsonResponse({
                'status': 'success',
                'streaming': streaming.is_streaming,
                'stats': {
                    'eye_gaze_general_count': streaming.observer.mps_counts.get('eye_gaze_general', 0),
                    'eye_gaze_personalized_count': streaming.observer.mps_counts.get('eye_gaze_personalized', 0),
                    'hand_tracking_count': streaming.observer.mps_counts.get('hand_tracking', 0),
                    'slam_count': streaming.observer.mps_counts.get('slam_trajectory', 0),
                    'calibration_count': streaming.observer.mps_counts.get('online_calibration', 0)
                }
            })
            
        except Exception as e:
            return JsonResponse({
                'status': 'error',
                'message': str(e)
            }, status=500)


class MPSDataView(View):
    """MPS 최신 데이터 API"""
    
    def get(self, request):
        """모든 MPS 데이터의 최신 정보 반환"""
        try:
            streaming = get_mps_streaming()
            all_data = streaming.observer.get_all_latest_data()
            
            return JsonResponse({
                'status': 'success',
                'data': all_data,
                'counts': streaming.observer.mps_counts,
                'streaming': streaming.is_streaming
            })
            
        except Exception as e:
            logger.error(f"MPS 데이터 조회 오류: {e}")
            return JsonResponse({
                'status': 'error',
                'message': str(e)
            }, status=500)


class MPSDashboardView(View):
    """MPS 대시보드 페이지"""
    
    def get(self, request):
        """MPS 스트리밍 대시보드 HTML"""
        
        html_template = '''
<!DOCTYPE html>
<html lang="ko">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>🧠 MPS Dashboard - Machine Perception Services</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: #1a1a1a;
            color: #ffffff;
            padding: 20px;
            min-height: 100vh;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        .header {
            text-align: center;
            margin-bottom: 30px;
            padding: 20px;
            background: #2d2d2d;
            border-radius: 15px;
            border: 1px solid #404040;
        }
        
        .header h1 {
            font-size: 2.5rem;
            margin-bottom: 10px;
            text-shadow: 2px 2px 4px rgba(0,0,0,0.3);
        }
        
        .controls {
            text-align: center;
            margin: 30px 0;
        }
        
        .btn {
            padding: 12px 30px;
            margin: 0 10px;
            border: none;
            border-radius: 25px;
            font-size: 1rem;
            font-weight: bold;
            cursor: pointer;
            transition: all 0.3s ease;
        }
        
        .btn-start {
            background: linear-gradient(45deg, #00d2ff, #3a7bd5);
            color: white;
        }
        
        .btn-stop {
            background: linear-gradient(45deg, #f85032, #e73827);
            color: white;
        }
        
        .btn:hover {
            transform: translateY(-2px);
            box-shadow: 0 10px 20px rgba(0,0,0,0.2);
        }
        
        .status-bar {
            background: #2d2d2d;
            border-radius: 10px;
            padding: 15px;
            margin: 20px 0;
            text-align: center;
            font-size: 1.1rem;
            border: 1px solid #404040;
        }
        
        .stats-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
            gap: 15px;
            margin: 20px 0;
        }
        
        .stat-box {
            background: #2d2d2d;
            border-radius: 10px;
            padding: 15px;
            text-align: center;
            border: 1px solid #404040;
        }
        
        .stat-value {
            font-size: 2rem;
            font-weight: bold;
            color: #00d2ff;
        }
        
        .data-grid {
            display: grid;
            grid-template-columns: repeat(2, 1fr);
            gap: 20px;
        }
        
        .data-card {
            background: #2d2d2d;
            border-radius: 15px;
            padding: 20px;
            border: 1px solid #404040;
        }
        
        .card-header {
            font-size: 1.3rem;
            margin-bottom: 15px;
            text-align: center;
            border-bottom: 2px solid rgba(255,255,255,0.2);
            padding-bottom: 10px;
        }
        
        .card-content {
            font-family: 'Courier New', monospace;
            font-size: 0.9rem;
            line-height: 1.6;
            height: 1000px;
            overflow: hidden;
        }
        
        .active {
            animation: pulse 2s infinite;
        }
        
        @keyframes pulse {
            0% { opacity: 1; }
            50% { opacity: 0.7; }
            100% { opacity: 1; }
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🧠 MPS Dashboard</h1>
            <p>Machine Perception Services - Eye Gaze, Hand Tracking, SLAM</p>
        </div>
        
        <div class="controls">
            <button class="btn btn-start" onclick="startMPSStreaming()">▶️ Start MPS</button>
            <button class="btn btn-stop" onclick="stopMPSStreaming()">⏹️ Stop MPS</button>
        </div>
        
        <div class="status-bar" id="status">
            System Ready - Click Start to begin MPS streaming
        </div>
        
        <div class="stats-grid">
            <div class="stat-box">
                <div class="stat-value" id="eyeGazeCount">0</div>
                <div class="stat-label">👁️ Eye Gaze</div>
            </div>
            <div class="stat-box">
                <div class="stat-value" id="handTrackingCount">0</div>
                <div class="stat-label">🤚 Hand Tracking</div>
            </div>
            <div class="stat-box">
                <div class="stat-value" id="slamCount">0</div>
                <div class="stat-label">📍 SLAM</div>
            </div>
            <div class="stat-box">
                <div class="stat-value" id="calibrationCount">0</div>
                <div class="stat-label">📐 Calibration</div>
            </div>
            <div class="stat-box">
                <div class="stat-value" id="fps">0</div>
                <div class="stat-label">⚡ FPS</div>
            </div>
        </div>
        
        <div class="data-grid">
            <div class="data-card">
                <div class="card-header">👁️ Eye Gaze Tracking</div>
                <div class="card-content" id="eyeGazeData">대기 중...</div>
            </div>
            
            <div class="data-card">
                <div class="card-header">🤚 Hand Tracking</div>
                <div class="card-content" id="handTrackingData">대기 중...</div>
            </div>
            
            <div class="data-card">
                <div class="card-header">📍 SLAM Trajectory</div>
                <div class="card-content" id="slamData">대기 중...</div>
            </div>
            
            <div class="data-card">
                <div class="card-header">📐 Online Calibration</div>
                <div class="card-content" id="calibrationData">대기 중...</div>
            </div>
        </div>
    </div>
    
    <script>
        let streamingInterval = null;
        let frameCount = 0;
        let lastTime = Date.now();
        
        function startMPSStreaming() {
            fetch('/api/v1/mps/streaming/start/', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' }
            })
            .then(response => response.json())
            .then(data => {
                if (data.status === 'success') {
                    document.getElementById('status').textContent = '🟢 MPS Streaming Active';
                    document.getElementById('status').classList.add('active');
                    
                    streamingInterval = setInterval(loadMPSData, 120);
                    loadMPSData();
                }
            })
            .catch(error => {
                console.error('MPS 스트리밍 시작 실패:', error);
                document.getElementById('status').textContent = '🔴 Error: ' + error.message;
            });
        }
        
        function stopMPSStreaming() {
            if (streamingInterval) {
                clearInterval(streamingInterval);
                streamingInterval = null;
            }
            
            fetch('/api/v1/mps/streaming/stop/', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json' }
            })
            .then(response => response.json())
            .then(data => {
                document.getElementById('status').textContent = '⏹️ MPS Streaming Stopped';
                document.getElementById('status').classList.remove('active');
            });
        }
        
        function loadMPSData() {
            fetch('/api/v1/mps/data/')
            .then(response => response.json())
            .then(data => {
                if (data.status === 'success') {
                    updateDataDisplays(data.data);
                    updateStats(data.counts);
                    
                    frameCount++;
                    const now = Date.now();
                    if (now - lastTime >= 1000) {
                        const actualFps = Math.round((frameCount * 1000) / (now - lastTime));
                        document.getElementById('fps').textContent = actualFps;
                        frameCount = 0;
                        lastTime = now;
                    }
                }
            })
            .catch(error => {
                console.log('MPS 데이터 로드 오류:', error);
            });
        }
        
        function updateDataDisplays(data) {
            // Eye Gaze 업데이트 - General/Personalized 모두 표시
            const eyeGazeData = data.eye_gaze_general || data.eye_gaze_personalized;
            if (eyeGazeData) {
                const gaze = eyeGazeData.data;
                const rawData = gaze.raw_csv_data || {};
                const gazeType = gaze.gaze_type || 'GENERAL';
                
                document.getElementById('eyeGazeData').innerHTML = `
                    <div style="font-size: 0.8rem;">
                        <strong>Frame: ${eyeGazeData.frame_number} [${gazeType}]</strong><br>
                        L_Yaw: ${gaze.left_yaw_rads_cpf?.toFixed(3)} | R_Yaw: ${gaze.right_yaw_rads_cpf?.toFixed(3)} | Pitch: ${gaze.pitch_rads_cpf?.toFixed(3)} | Depth: ${gaze.depth_m?.toFixed(3)}m<br>
                        <strong>📄 Raw CSV (${Object.keys(rawData).length} fields):</strong><br>
                        <pre style="font-size: 0.6rem; line-height: 1.1; margin: 2px 0; height: 900px; overflow: hidden; background: rgba(0,0,0,0.3); padding: 5px; border-radius: 3px; white-space: pre-wrap;">${JSON.stringify(rawData, null, 1)}</pre>
                    </div>
                `;
            }
            
            // Hand Tracking 업데이트 - 전체 Raw 데이터 표시
            if (data.hand_tracking) {
                const hands = data.hand_tracking.data;
                const rawData = hands.raw_csv_data || {};
                
                document.getElementById('handTrackingData').innerHTML = `
                    <div style="font-size: 0.8rem;">
                        <strong>Frame: ${data.hand_tracking.frame_number}</strong><br>
                        L_Conf: ${hands.left_tracking_confidence?.toFixed(3)} | R_Conf: ${hands.right_tracking_confidence?.toFixed(3)}<br>
                        L_Wrist: (${hands.tx_left_device_wrist?.toFixed(3)}, ${hands.ty_left_device_wrist?.toFixed(3)}, ${hands.tz_left_device_wrist?.toFixed(3)})<br>
                        R_Wrist: (${hands.tx_right_device_wrist?.toFixed(3)}, ${hands.ty_right_device_wrist?.toFixed(3)}, ${hands.tz_right_device_wrist?.toFixed(3)})<br>
                        <strong>📄 Raw CSV (${Object.keys(rawData).length} fields):</strong><br>
                        <pre style="font-size: 0.6rem; line-height: 1.1; margin: 2px 0; height: 900px; overflow: hidden; background: rgba(0,0,0,0.3); padding: 5px; border-radius: 3px; white-space: pre-wrap;">${JSON.stringify(rawData, null, 1)}</pre>
                    </div>
                `;
            }
            
            // SLAM 업데이트 - 전체 Raw 데이터 표시
            if (data.slam_trajectory) {
                const slam = data.slam_trajectory.data;
                const rawData = slam.raw_csv_data || {};
                
                document.getElementById('slamData').innerHTML = `
                    <div style="font-size: 0.9rem;">
                        <strong>Frame: ${data.slam_trajectory.frame_number}</strong><br>
                        Position: (${slam.tx_odometry_device?.toFixed(3)}, ${slam.ty_odometry_device?.toFixed(3)}, ${slam.tz_odometry_device?.toFixed(3)})<br>
                        Rotation: (${slam.qx_odometry_device?.toFixed(3)}, ${slam.qy_odometry_device?.toFixed(3)}, ${slam.qz_odometry_device?.toFixed(3)}, ${slam.qw_odometry_device?.toFixed(3)})<br>
                        Quality: ${slam.quality_score?.toFixed(3)}<br>
                        <strong>📄 Raw CSV Data (${Object.keys(rawData).length} fields):</strong><br>
                        <pre style="font-size: 0.7rem; line-height: 1.2; margin: 5px 0; height: 900px; overflow: hidden; background: rgba(0,0,0,0.2); padding: 8px; border-radius: 5px;">${JSON.stringify(rawData, null, 1)}</pre>
                    </div>
                `;
            }
            
            // Online Calibration 업데이트 - JSONL 데이터 표시  
            if (data.online_calibration) {
                const calib = data.online_calibration.data;
                const rawData = calib.raw_jsonl_data || {};
                
                document.getElementById('calibrationData').innerHTML = `
                    <div style="font-size: 0.9rem;">
                        <strong>Frame: ${data.online_calibration.frame_number}</strong><br>
                        Timestamp: ${calib.tracking_timestamp_us}<br>
                        UTC: ${calib.utc_timestamp_ns}<br>
                        <strong>📄 Raw JSONL Data:</strong><br>
                        <pre style="font-size: 0.7rem; line-height: 1.2; margin: 5px 0; height: 900px; overflow: hidden; background: rgba(0,0,0,0.2); padding: 8px; border-radius: 5px;">${JSON.stringify(rawData, null, 1)}</pre>
                    </div>
                `;
            }
        }
        
        function updateStats(counts) {
            // Eye Gaze는 general과 personalized 합계
            const eyeGazeTotal = (counts.eye_gaze_general || 0) + (counts.eye_gaze_personalized || 0);
            document.getElementById('eyeGazeCount').textContent = eyeGazeTotal;
            document.getElementById('handTrackingCount').textContent = counts.hand_tracking || 0;
            document.getElementById('slamCount').textContent = counts.slam_trajectory || 0;
            document.getElementById('calibrationCount').textContent = counts.online_calibration || 0;
        }
    </script>
</body>
</html>
        '''
        
        return HttpResponse(html_template)
