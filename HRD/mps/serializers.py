"""
MPS (Machine Perception Services) Serializers
Django REST Framework serializers for MPS data
"""

from rest_framework import serializers
from .models import (
    MPSSession, EyeGazeData, HandTrackingData, 
    SLAMData, SLAMPointCloud, OnlineCalibration, MPSStreamingStats
)


class MPSSessionSerializer(serializers.ModelSerializer):
    """MPS 세션 Serializer"""
    
    # 계산된 필드들
    duration_seconds = serializers.SerializerMethodField()
    processing_rate = serializers.SerializerMethodField()
    enabled_features = serializers.SerializerMethodField()
    
    class Meta:
        model = MPSSession
        fields = [
            'id', 'session_id', 'vrs_file_path', 'mps_data_path',
            'status', 'created_at', 'started_at', 'ended_at',
            'enable_eye_gaze', 'enable_hand_tracking', 'enable_slam',
            'total_frames_processed', 'total_eye_gaze', 'total_hand_tracking', 'total_slam_points',
            'duration_seconds', 'processing_rate', 'enabled_features'
        ]
        read_only_fields = ['created_at', 'total_frames_processed', 'total_eye_gaze', 'total_hand_tracking', 'total_slam_points']
    
    def get_duration_seconds(self, obj):
        """세션 지속 시간 (초)"""
        if obj.started_at and obj.ended_at:
            return (obj.ended_at - obj.started_at).total_seconds()
        elif obj.started_at:
            from django.utils import timezone
            return (timezone.now() - obj.started_at).total_seconds()
        return 0
    
    def get_processing_rate(self, obj):
        """처리율 (%)"""
        if obj.total_frames_processed > 0:
            processed = obj.total_eye_gaze + obj.total_hand_tracking + obj.total_slam_points
            return round((processed / (obj.total_frames_processed * 3)) * 100, 2)  # 3가지 데이터 타입
        return 0
    
    def get_enabled_features(self, obj):
        """활성화된 기능 목록"""
        features = []
        if obj.enable_eye_gaze:
            features.append('eye_gaze')
        if obj.enable_hand_tracking:
            features.append('hand_tracking')
        if obj.enable_slam:
            features.append('slam')
        return features


class EyeGazeDataSerializer(serializers.ModelSerializer):
    """Eye Gaze 데이터 Serializer"""
    
    # 계산된 필드들
    gaze_vector_3d = serializers.SerializerMethodField()
    gaze_magnitude = serializers.SerializerMethodField()
    eye_separation = serializers.SerializerMethodField()
    
    class Meta:
        model = EyeGazeData
        fields = [
            'id', 'session', 'tracking_timestamp_us', 'frame_number', 'gaze_type',
            'left_yaw_rads_cpf', 'right_yaw_rads_cpf', 'pitch_rads_cpf', 'depth_m',
            'raw_csv_data', 'created_at',
            'gaze_vector_3d', 'gaze_magnitude', 'eye_separation'
        ]
        read_only_fields = ['created_at', 'kafka_offset', 'raw_csv_data']
    
    def get_gaze_vector_3d(self, obj):
        """3D 시선 벡터 계산"""
        import math
        
        # 평균 yaw 계산
        avg_yaw = (obj.left_yaw_rads_cpf + obj.right_yaw_rads_cpf) / 2
        pitch = obj.pitch_rads_cpf
        
        # 구면 좌표 -> 직교 좌표 변환
        x = math.cos(pitch) * math.sin(avg_yaw)
        y = math.sin(pitch)
        z = math.cos(pitch) * math.cos(avg_yaw)
        
        return {'x': round(x, 4), 'y': round(y, 4), 'z': round(z, 4)}
    
    def get_gaze_magnitude(self, obj):
        """시선 벡터 크기"""
        import math
        vector = self.get_gaze_vector_3d(obj)
        return round(math.sqrt(vector['x']**2 + vector['y']**2 + vector['z']**2), 4)
    
    def get_eye_separation(self, obj):
        """양안 시차 (라디안)"""
        return round(abs(obj.left_yaw_rads_cpf - obj.right_yaw_rads_cpf), 4)


class HandTrackingDataSerializer(serializers.ModelSerializer):
    """Hand Tracking 데이터 Serializer"""
    
    # 계산된 필드들
    hand_presence = serializers.SerializerMethodField()
    wrist_distance = serializers.SerializerMethodField()
    confidence_status = serializers.SerializerMethodField()
    
    class Meta:
        model = HandTrackingData
        fields = [
            'id', 'session', 'tracking_timestamp_us', 'frame_number',
            'left_tracking_confidence', 'right_tracking_confidence',
            'tx_left_device_wrist', 'ty_left_device_wrist', 'tz_left_device_wrist',
            'tx_right_device_wrist', 'ty_right_device_wrist', 'tz_right_device_wrist',
            'raw_csv_data', 'created_at',
            'hand_presence', 'wrist_distance', 'confidence_status'
        ]
        read_only_fields = ['created_at', 'kafka_offset', 'raw_csv_data']
    
    def get_hand_presence(self, obj):
        """손 감지 상태"""
        return {
            'left_detected': obj.left_tracking_confidence > 0.5,
            'right_detected': obj.right_tracking_confidence > 0.5,
            'both_detected': obj.left_tracking_confidence > 0.5 and obj.right_tracking_confidence > 0.5
        }
    
    def get_wrist_distance(self, obj):
        """양손목 사이 거리 (미터)"""
        import math
        
        if (obj.tx_left_device_wrist is not None and obj.tx_right_device_wrist is not None):
            dx = obj.tx_left_device_wrist - obj.tx_right_device_wrist
            dy = obj.ty_left_device_wrist - obj.ty_right_device_wrist
            dz = obj.tz_left_device_wrist - obj.tz_right_device_wrist
            
            distance = math.sqrt(dx**2 + dy**2 + dz**2)
            return round(distance, 4)
        return None
    
    def get_confidence_status(self, obj):
        """신뢰도 상태"""
        def get_status(confidence):
            if confidence > 0.8:
                return 'excellent'
            elif confidence > 0.6:
                return 'good'
            elif confidence > 0.4:
                return 'fair'
            else:
                return 'poor'
        
        return {
            'left_status': get_status(obj.left_tracking_confidence),
            'right_status': get_status(obj.right_tracking_confidence),
            'overall_score': round((obj.left_tracking_confidence + obj.right_tracking_confidence) / 2, 3)
        }


class SLAMDataSerializer(serializers.ModelSerializer):
    """SLAM 데이터 Serializer"""
    
    # 계산된 필드들
    position_vector = serializers.SerializerMethodField()
    rotation_euler = serializers.SerializerMethodField()
    velocity_magnitude = serializers.SerializerMethodField()
    quality_status = serializers.SerializerMethodField()
    
    class Meta:
        model = SLAMData
        fields = [
            'id', 'session', 'tracking_timestamp_us', 'utc_timestamp_ns', 'frame_number',
            'session_uid', 'trajectory_type',
            'tx_odometry_device', 'ty_odometry_device', 'tz_odometry_device',
            'qx_odometry_device', 'qy_odometry_device', 'qz_odometry_device', 'qw_odometry_device',
            'quality_score', 'raw_csv_data', 'created_at',
            'position_vector', 'rotation_euler', 'velocity_magnitude', 'quality_status'
        ]
        read_only_fields = ['created_at', 'kafka_offset', 'raw_csv_data']
    
    def get_position_vector(self, obj):
        """위치 벡터"""
        return {
            'x': obj.tx_odometry_device,
            'y': obj.ty_odometry_device,
            'z': obj.tz_odometry_device
        }
    
    def get_rotation_euler(self, obj):
        """쿼터니언 -> 오일러 각도 변환"""
        import math
        
        # 쿼터니언 -> 오일러 변환
        qx, qy, qz, qw = obj.qx_odometry_device, obj.qy_odometry_device, obj.qz_odometry_device, obj.qw_odometry_device
        
        # Roll (x축)
        sinr_cosp = 2 * (qw * qx + qy * qz)
        cosr_cosp = 1 - 2 * (qx * qx + qy * qy)
        roll = math.atan2(sinr_cosp, cosr_cosp)
        
        # Pitch (y축)
        sinp = 2 * (qw * qy - qz * qx)
        if abs(sinp) >= 1:
            pitch = math.copysign(math.pi / 2, sinp)
        else:
            pitch = math.asin(sinp)
        
        # Yaw (z축)
        siny_cosp = 2 * (qw * qz + qx * qy)
        cosy_cosp = 1 - 2 * (qy * qy + qz * qz)
        yaw = math.atan2(siny_cosp, cosy_cosp)
        
        return {
            'roll': round(math.degrees(roll), 2),
            'pitch': round(math.degrees(pitch), 2),
            'yaw': round(math.degrees(yaw), 2)
        }
    
    def get_velocity_magnitude(self, obj):
        """속도 크기 (m/s)"""
        if (obj.device_linear_velocity_x_odometry is not None and 
            obj.device_linear_velocity_y_odometry is not None and
            obj.device_linear_velocity_z_odometry is not None):
            
            import math
            vx = obj.device_linear_velocity_x_odometry
            vy = obj.device_linear_velocity_y_odometry
            vz = obj.device_linear_velocity_z_odometry
            
            return round(math.sqrt(vx**2 + vy**2 + vz**2), 4)
        return None
    
    def get_quality_status(self, obj):
        """SLAM 품질 상태"""
        score = obj.quality_score
        if score > 0.8:
            return 'excellent'
        elif score > 0.6:
            return 'good'
        elif score > 0.4:
            return 'fair'
        else:
            return 'poor'


class SLAMPointCloudSerializer(serializers.ModelSerializer):
    """SLAM 포인트 클라우드 Serializer"""
    
    bounding_box = serializers.SerializerMethodField()
    point_density = serializers.SerializerMethodField()
    
    class Meta:
        model = SLAMPointCloud
        fields = [
            'id', 'session', 'timestamp_ns', 'num_points', 'points_json',
            'bounding_box_min_x', 'bounding_box_min_y', 'bounding_box_min_z',
            'bounding_box_max_x', 'bounding_box_max_y', 'bounding_box_max_z',
            'created_at',
            'bounding_box', 'point_density'
        ]
        read_only_fields = ['created_at', 'kafka_offset']
    
    def get_bounding_box(self, obj):
        """바운딩 박스 정보"""
        if all([obj.bounding_box_min_x, obj.bounding_box_max_x, 
                obj.bounding_box_min_y, obj.bounding_box_max_y,
                obj.bounding_box_min_z, obj.bounding_box_max_z]):
            return {
                'min': {'x': obj.bounding_box_min_x, 'y': obj.bounding_box_min_y, 'z': obj.bounding_box_min_z},
                'max': {'x': obj.bounding_box_max_x, 'y': obj.bounding_box_max_y, 'z': obj.bounding_box_max_z},
                'size': {
                    'width': obj.bounding_box_max_x - obj.bounding_box_min_x,
                    'height': obj.bounding_box_max_y - obj.bounding_box_min_y,
                    'depth': obj.bounding_box_max_z - obj.bounding_box_min_z
                }
            }
        return None
    
    def get_point_density(self, obj):
        """포인트 밀도 (points/m³)"""
        bbox = self.get_bounding_box(obj)
        if bbox and obj.num_points > 0:
            volume = bbox['size']['width'] * bbox['size']['height'] * bbox['size']['depth']
            if volume > 0:
                return round(obj.num_points / volume, 2)
        return None


class OnlineCalibrationSerializer(serializers.ModelSerializer):
    """온라인 캘리브레이션 Serializer"""
    
    data_summary = serializers.SerializerMethodField()
    
    class Meta:
        model = OnlineCalibration
        fields = [
            'id', 'session', 'tracking_timestamp_us', 'utc_timestamp_ns',
            'raw_jsonl_data', 'created_at', 'data_summary'
        ]
        read_only_fields = ['created_at', 'raw_jsonl_data']
    
    def get_data_summary(self, obj):
        """JSONL 데이터 요약"""
        if obj.raw_jsonl_data:
            data_size = len(str(obj.raw_jsonl_data))
            has_imu = 'ImuCalibrations' in obj.raw_jsonl_data
            has_camera = 'CameraCalibrations' in obj.raw_jsonl_data
            return {
                'data_size': f"{data_size} chars",
                'has_imu_calibration': has_imu,
                'has_camera_calibration': has_camera,
                'components': list(obj.raw_jsonl_data.keys()) if isinstance(obj.raw_jsonl_data, dict) else []
            }
        return None


class MPSStreamingStatsSerializer(serializers.ModelSerializer):
    """MPS 스트리밍 통계 Serializer"""
    
    processing_efficiency = serializers.SerializerMethodField()
    data_distribution = serializers.SerializerMethodField()
    system_health = serializers.SerializerMethodField()
    
    class Meta:
        model = MPSStreamingStats
        fields = [
            'id', 'session', 'total_frames', 'processed_frames', 'dropped_frames',
            'avg_processing_time_ms', 'max_processing_time_ms', 'min_processing_time_ms',
            'eye_gaze_count', 'hand_tracking_count', 'slam_count', 'point_cloud_count',
            'kafka_messages_sent', 'kafka_errors',
            'cpu_usage_percent', 'memory_usage_mb', 'updated_at',
            'processing_efficiency', 'data_distribution', 'system_health'
        ]
        read_only_fields = ['updated_at']
    
    def get_processing_efficiency(self, obj):
        """처리 효율성"""
        if obj.total_frames > 0:
            success_rate = (obj.processed_frames / obj.total_frames) * 100
            drop_rate = (obj.dropped_frames / obj.total_frames) * 100
            
            return {
                'success_rate': round(success_rate, 2),
                'drop_rate': round(drop_rate, 2),
                'throughput_fps': round(obj.processed_frames / (obj.avg_processing_time_ms / 1000), 2) if obj.avg_processing_time_ms > 0 else 0
            }
        return None
    
    def get_data_distribution(self, obj):
        """데이터 분포"""
        total = obj.eye_gaze_count + obj.hand_tracking_count + obj.slam_count + obj.point_cloud_count
        
        if total > 0:
            return {
                'eye_gaze_ratio': round((obj.eye_gaze_count / total) * 100, 1),
                'hand_tracking_ratio': round((obj.hand_tracking_count / total) * 100, 1),
                'slam_ratio': round((obj.slam_count / total) * 100, 1),
                'point_cloud_ratio': round((obj.point_cloud_count / total) * 100, 1),
                'total_data_points': total
            }
        return None
    
    def get_system_health(self, obj):
        """시스템 상태"""
        cpu_status = 'good' if obj.cpu_usage_percent < 70 else 'warning' if obj.cpu_usage_percent < 90 else 'critical'
        memory_status = 'good' if obj.memory_usage_mb < 1000 else 'warning' if obj.memory_usage_mb < 2000 else 'critical'
        kafka_status = 'good' if obj.kafka_errors == 0 else 'warning' if obj.kafka_errors < 10 else 'critical'
        
        return {
            'cpu_status': cpu_status,
            'memory_status': memory_status,
            'kafka_status': kafka_status,
            'overall_health': 'good' if all(s == 'good' for s in [cpu_status, memory_status, kafka_status]) else 'warning'
        }