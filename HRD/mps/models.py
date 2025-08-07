"""
MPS (Machine Perception Services) 데이터 모델
Project Aria의 AI 처리된 데이터를 저장하고 관리
"""
from django.db import models
from django.contrib.postgres.fields import ArrayField
from django.utils import timezone
import json


class MPSSession(models.Model):
    """MPS 스트리밍 세션 관리"""
    
    SESSION_STATUS = [
        ('READY', 'Ready'),
        ('STREAMING', 'Streaming'),
        ('PAUSED', 'Paused'),
        ('COMPLETED', 'Completed'),
        ('ERROR', 'Error')
    ]
    
    session_id = models.CharField(max_length=100, unique=True)
    vrs_file_path = models.CharField(max_length=500)
    mps_data_path = models.CharField(max_length=500)
    
    status = models.CharField(max_length=20, choices=SESSION_STATUS, default='READY')
    created_at = models.DateTimeField(auto_now_add=True)
    started_at = models.DateTimeField(null=True, blank=True)
    ended_at = models.DateTimeField(null=True, blank=True)
    
    # MPS 처리 옵션
    enable_eye_gaze = models.BooleanField(default=True)
    enable_hand_tracking = models.BooleanField(default=True)
    enable_slam = models.BooleanField(default=True)
    
    # 통계
    total_frames_processed = models.IntegerField(default=0)
    total_eye_gaze = models.IntegerField(default=0)
    total_hand_tracking = models.IntegerField(default=0)
    total_slam_points = models.IntegerField(default=0)
    
    class Meta:
        db_table = 'mps_sessions'
        ordering = ['-created_at']
    
    def __str__(self):
        return f"MPS Session {self.session_id} - {self.status}"


class EyeGazeData(models.Model):
    """눈 추적 데이터 (MPS Eye Gaze) - 전체 CSV 데이터를 JSON으로 저장"""
    
    GAZE_TYPE = [
        ('GENERAL', 'General'),
        ('PERSONALIZED', 'Personalized')
    ]
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='eye_gaze_data')
    
    # 시간 정보 (실제 CSV 필드명)
    tracking_timestamp_us = models.BigIntegerField(db_index=True)  # 마이크로초
    frame_number = models.IntegerField(default=0)
    gaze_type = models.CharField(max_length=20, choices=GAZE_TYPE, default='GENERAL')
    
    # 주요 필드들 (빠른 접근용)
    left_yaw_rads_cpf = models.FloatField(default=0.0)
    right_yaw_rads_cpf = models.FloatField(default=0.0)
    pitch_rads_cpf = models.FloatField(default=0.0)
    depth_m = models.FloatField(default=0.0)
    
    # 전체 Raw CSV 데이터
    raw_csv_data = models.JSONField(default=dict)  # 전체 CSV row를 JSON으로 저장
    
    # Kafka 오프셋
    kafka_offset = models.BigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        db_table = 'mps_eye_gaze'
        ordering = ['tracking_timestamp_us']
        indexes = [
            models.Index(fields=['session', 'tracking_timestamp_us']),
            models.Index(fields=['gaze_type']),
        ]
    
    def __str__(self):
        return f"Eye Gaze [{self.gaze_type}] @ {self.tracking_timestamp_us}"


class HandTrackingData(models.Model):
    """손 추적 데이터 (MPS Hand Tracking) - 전체 CSV 데이터를 JSON으로 저장"""
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='hand_tracking_data')
    
    # 시간 정보 (실제 CSV 필드명)
    tracking_timestamp_us = models.BigIntegerField(db_index=True)  # 마이크로초
    frame_number = models.IntegerField(default=0)
    
    # 신뢰도 (주요 필드)
    left_tracking_confidence = models.FloatField(default=0.0)
    right_tracking_confidence = models.FloatField(default=0.0)
    
    # 손목 위치 (주요 필드)
    tx_left_device_wrist = models.FloatField(null=True, blank=True)
    ty_left_device_wrist = models.FloatField(null=True, blank=True)
    tz_left_device_wrist = models.FloatField(null=True, blank=True)
    tx_right_device_wrist = models.FloatField(null=True, blank=True)
    ty_right_device_wrist = models.FloatField(null=True, blank=True)
    tz_right_device_wrist = models.FloatField(null=True, blank=True)
    
    # 전체 Raw CSV 데이터 (126개 필드)
    raw_csv_data = models.JSONField(default=dict)  # 전체 CSV row를 JSON으로 저장
    
    # Kafka 오프셋
    kafka_offset = models.BigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        db_table = 'mps_hand_tracking'
        ordering = ['tracking_timestamp_us']
        indexes = [
            models.Index(fields=['session', 'tracking_timestamp_us']),
        ]
    
    def __str__(self):
        return f"Hand Tracking @ {self.tracking_timestamp_us}"


class SLAMData(models.Model):
    """SLAM (Simultaneous Localization and Mapping) 데이터 - 전체 CSV 데이터를 JSON으로 저장"""
    
    TRAJECTORY_TYPE = [
        ('OPEN_LOOP', 'Open Loop'),
        ('CLOSED_LOOP', 'Closed Loop')
    ]
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='slam_data')
    
    # 시간 정보 (실제 CSV 필드명)
    tracking_timestamp_us = models.BigIntegerField(db_index=True)  # 마이크로초
    utc_timestamp_ns = models.BigIntegerField(default=0)  # UTC 나노초
    frame_number = models.IntegerField(default=0)
    session_uid = models.CharField(max_length=100, default='')
    trajectory_type = models.CharField(max_length=20, choices=TRAJECTORY_TYPE, default='OPEN_LOOP')
    
    # 주요 필드들 (빠른 접근용)
    tx_odometry_device = models.FloatField(default=0.0)
    ty_odometry_device = models.FloatField(default=0.0)
    tz_odometry_device = models.FloatField(default=0.0)
    qx_odometry_device = models.FloatField(default=0.0)
    qy_odometry_device = models.FloatField(default=0.0)
    qz_odometry_device = models.FloatField(default=0.0)
    qw_odometry_device = models.FloatField(default=1.0)
    quality_score = models.FloatField(default=0.5)
    
    # 전체 Raw CSV 데이터
    raw_csv_data = models.JSONField(default=dict)  # 전체 CSV row를 JSON으로 저장
    
    # Kafka 오프셋
    kafka_offset = models.BigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        db_table = 'mps_slam_data'
        ordering = ['tracking_timestamp_us']
        indexes = [
            models.Index(fields=['session', 'tracking_timestamp_us']),
            models.Index(fields=['trajectory_type']),
        ]
    
    def __str__(self):
        return f"SLAM [{self.trajectory_type}] @ {self.tracking_timestamp_us}"


class SLAMPointCloud(models.Model):
    """SLAM 포인트 클라우드 데이터"""
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='point_cloud_data')
    
    # 시간 정보
    timestamp_ns = models.BigIntegerField(db_index=True)
    
    # 포인트 클라우드 데이터 (JSON 또는 바이너리)
    num_points = models.IntegerField(default=0)
    points_json = models.JSONField(default=list)  # [{x, y, z, confidence}, ...]
    
    # 통계
    bounding_box_min_x = models.FloatField(null=True, blank=True)
    bounding_box_min_y = models.FloatField(null=True, blank=True)
    bounding_box_min_z = models.FloatField(null=True, blank=True)
    bounding_box_max_x = models.FloatField(null=True, blank=True)
    bounding_box_max_y = models.FloatField(null=True, blank=True)
    bounding_box_max_z = models.FloatField(null=True, blank=True)
    
    # Kafka 오프셋
    kafka_offset = models.BigIntegerField(null=True, blank=True)
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        db_table = 'mps_point_cloud'
        ordering = ['timestamp_ns']
        indexes = [
            models.Index(fields=['session', 'timestamp_ns']),
        ]
    
    def __str__(self):
        return f"Point Cloud ({self.num_points} points) @ {self.timestamp_ns}"


class OnlineCalibration(models.Model):
    """온라인 캘리브레이션 데이터 - JSONL 전체 데이터"""
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='calibration_data')
    
    # 시간 정보
    tracking_timestamp_us = models.BigIntegerField(db_index=True)
    utc_timestamp_ns = models.BigIntegerField(default=-1)
    
    # 전체 Raw JSONL 데이터 (매우 복잡한 캘리브레이션 파라미터들)
    raw_jsonl_data = models.JSONField(default=dict)  # 전체 JSONL 라인을 JSON으로 저장
    
    created_at = models.DateTimeField(auto_now_add=True)
    
    class Meta:
        db_table = 'mps_calibration'
        ordering = ['tracking_timestamp_us']
        indexes = [
            models.Index(fields=['session', 'tracking_timestamp_us']),
        ]
    
    def __str__(self):
        return f"Calibration @ {self.tracking_timestamp_us}"


class MPSStreamingStats(models.Model):
    """MPS 스트리밍 통계"""
    
    session = models.ForeignKey(MPSSession, on_delete=models.CASCADE, related_name='streaming_stats')
    
    # 처리 통계
    total_frames = models.IntegerField(default=0)
    processed_frames = models.IntegerField(default=0)
    dropped_frames = models.IntegerField(default=0)
    
    # 타이밍 정보
    avg_processing_time_ms = models.FloatField(default=0.0)
    max_processing_time_ms = models.FloatField(default=0.0)
    min_processing_time_ms = models.FloatField(default=0.0)
    
    # 데이터별 통계
    eye_gaze_count = models.IntegerField(default=0)
    hand_tracking_count = models.IntegerField(default=0)
    slam_count = models.IntegerField(default=0)
    point_cloud_count = models.IntegerField(default=0)
    
    # Kafka 통계
    kafka_messages_sent = models.IntegerField(default=0)
    kafka_errors = models.IntegerField(default=0)
    
    # 시스템 리소스
    cpu_usage_percent = models.FloatField(default=0.0)
    memory_usage_mb = models.FloatField(default=0.0)
    
    updated_at = models.DateTimeField(auto_now=True)
    
    class Meta:
        db_table = 'mps_streaming_stats'
        ordering = ['-updated_at']
    
    def __str__(self):
        return f"Stats for {self.session.session_id}"