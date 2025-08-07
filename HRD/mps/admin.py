"""
MPS (Machine Perception Services) Admin Configuration
Django Admin interface for MPS data management
"""

from django.contrib import admin
from django.utils.html import format_html
from django.urls import reverse
from django.utils.safestring import mark_safe

from .models import (
    MPSSession, EyeGazeData, HandTrackingData, 
    SLAMData, SLAMPointCloud, OnlineCalibration, MPSStreamingStats
)


@admin.register(MPSSession)
class MPSSessionAdmin(admin.ModelAdmin):
    """MPS 세션 관리"""
    
    list_display = [
        'session_id', 'status', 'total_frames_processed',
        'eye_gaze_enabled', 'hand_tracking_enabled', 'slam_enabled',
        'created_at', 'started_at'
    ]
    list_filter = ['status', 'enable_eye_gaze', 'enable_hand_tracking', 'enable_slam', 'created_at']
    search_fields = ['session_id', 'vrs_file_path']
    readonly_fields = ['created_at', 'total_frames_processed', 'total_eye_gaze', 'total_hand_tracking', 'total_slam_points']
    
    fieldsets = (
        ('기본 정보', {
            'fields': ('session_id', 'status', 'created_at', 'started_at', 'ended_at')
        }),
        ('파일 경로', {
            'fields': ('vrs_file_path', 'mps_data_path')
        }),
        ('MPS 옵션', {
            'fields': ('enable_eye_gaze', 'enable_hand_tracking', 'enable_slam')
        }),
        ('통계', {
            'fields': ('total_frames_processed', 'total_eye_gaze', 'total_hand_tracking', 'total_slam_points'),
            'classes': ('collapse',)
        })
    )
    
    def eye_gaze_enabled(self, obj):
        return "✅" if obj.enable_eye_gaze else "❌"
    eye_gaze_enabled.short_description = "Eye Gaze"
    
    def hand_tracking_enabled(self, obj):
        return "✅" if obj.enable_hand_tracking else "❌"
    hand_tracking_enabled.short_description = "Hand Tracking"
    
    def slam_enabled(self, obj):
        return "✅" if obj.enable_slam else "❌"
    slam_enabled.short_description = "SLAM"


@admin.register(EyeGazeData)
class EyeGazeDataAdmin(admin.ModelAdmin):
    """Eye Gaze 데이터 관리"""
    
    list_display = [
        'session', 'frame_number', 'gaze_type', 
        'display_gaze_vector', 'depth_m', 'created_at'
    ]
    list_filter = ['gaze_type', 'session', 'created_at']
    search_fields = ['session__session_id', 'session_uid']
    readonly_fields = ['created_at', 'kafka_offset']
    
    fieldsets = (
        ('기본 정보', {
            'fields': ('session', 'tracking_timestamp_us', 'frame_number', 'gaze_type', 'session_uid')
        }),
        ('시선 데이터 (라디안)', {
            'fields': ('left_yaw_rads_cpf', 'right_yaw_rads_cpf', 'pitch_rads_cpf', 'depth_m')
        }),
        ('눈 위치 (CPF 좌표계)', {
            'fields': ('tx_left_eye_cpf', 'ty_left_eye_cpf', 'tz_left_eye_cpf', 
                      'tx_right_eye_cpf', 'ty_right_eye_cpf', 'tz_right_eye_cpf'),
            'classes': ('collapse',)
        }),
        ('시스템', {
            'fields': ('kafka_offset', 'created_at'),
            'classes': ('collapse',)
        })
    )
    
    def display_gaze_vector(self, obj):
        return f"L:{obj.left_yaw_rads_cpf:.3f}, R:{obj.right_yaw_rads_cpf:.3f}, P:{obj.pitch_rads_cpf:.3f}"
    display_gaze_vector.short_description = "Gaze Vector (rad)"


@admin.register(HandTrackingData)
class HandTrackingDataAdmin(admin.ModelAdmin):
    """Hand Tracking 데이터 관리"""
    
    list_display = [
        'session', 'frame_number', 
        'display_confidence', 'display_wrist_position', 'created_at'
    ]
    list_filter = ['session', 'created_at']
    search_fields = ['session__session_id']
    readonly_fields = ['created_at', 'kafka_offset', 'raw_csv_data']
    
    fieldsets = (
        ('기본 정보', {
            'fields': ('session', 'tracking_timestamp_us', 'frame_number')
        }),
        ('신뢰도', {
            'fields': ('left_tracking_confidence', 'right_tracking_confidence')
        }),
        ('손목 위치', {
            'fields': (
                ('tx_left_device_wrist', 'ty_left_device_wrist', 'tz_left_device_wrist'),
                ('tx_right_device_wrist', 'ty_right_device_wrist', 'tz_right_device_wrist')
            )
        }),
        ('Raw CSV 데이터', {
            'fields': ('raw_csv_data',),
            'classes': ('collapse',)
        }),
        ('시스템', {
            'fields': ('kafka_offset', 'created_at'),
            'classes': ('collapse',)
        })
    )
    
    def display_confidence(self, obj):
        left = obj.left_tracking_confidence
        right = obj.right_tracking_confidence
        return format_html(
            '<span style="color: {};">L: {:.3f}</span> | <span style="color: {};">R: {:.3f}</span>',
            'green' if left > 0.8 else 'orange' if left > 0.5 else 'red', left,
            'green' if right > 0.8 else 'orange' if right > 0.5 else 'red', right
        )
    display_confidence.short_description = "Confidence"
    
    def display_wrist_position(self, obj):
        return f"L:({obj.tx_left_device_wrist:.2f}, {obj.ty_left_device_wrist:.2f}, {obj.tz_left_device_wrist:.2f})"
    display_wrist_position.short_description = "Wrist Position"


@admin.register(SLAMData)
class SLAMDataAdmin(admin.ModelAdmin):
    """SLAM 데이터 관리"""
    
    list_display = [
        'session', 'frame_number', 'trajectory_type',
        'display_position', 'quality_score', 'created_at'
    ]
    list_filter = ['trajectory_type', 'session', 'created_at']
    search_fields = ['session__session_id', 'session_uid']
    readonly_fields = ['created_at', 'kafka_offset']
    
    fieldsets = (
        ('기본 정보', {
            'fields': ('session', 'tracking_timestamp_us', 'utc_timestamp_ns', 'frame_number', 'trajectory_type', 'session_uid')
        }),
        ('위치 (Odometry)', {
            'fields': ('tx_odometry_device', 'ty_odometry_device', 'tz_odometry_device')
        }),
        ('회전 (쿼터니언)', {
            'fields': ('qx_odometry_device', 'qy_odometry_device', 'qz_odometry_device', 'qw_odometry_device')
        }),
        ('속도', {
            'fields': ('device_linear_velocity_x_odometry', 'device_linear_velocity_y_odometry', 'device_linear_velocity_z_odometry',
                      'angular_velocity_x_device', 'angular_velocity_y_device', 'angular_velocity_z_device'),
            'classes': ('collapse',)
        }),
        ('품질 & 중력', {
            'fields': ('quality_score', 'gravity_x_odometry', 'gravity_y_odometry', 'gravity_z_odometry'),
            'classes': ('collapse',)
        }),
        ('시스템', {
            'fields': ('kafka_offset', 'created_at'),
            'classes': ('collapse',)
        })
    )
    
    def display_position(self, obj):
        return f"({obj.tx_odometry_device:.3f}, {obj.ty_odometry_device:.3f}, {obj.tz_odometry_device:.3f})"
    display_position.short_description = "Position (m)"


@admin.register(SLAMPointCloud)
class SLAMPointCloudAdmin(admin.ModelAdmin):
    """SLAM 포인트 클라우드 관리"""
    
    list_display = ['session', 'num_points', 'display_bounding_box', 'created_at']
    list_filter = ['session', 'created_at']
    readonly_fields = ['created_at', 'kafka_offset']
    
    def display_bounding_box(self, obj):
        if obj.bounding_box_min_x is not None:
            return f"({obj.bounding_box_min_x:.2f}~{obj.bounding_box_max_x:.2f}, " \
                   f"{obj.bounding_box_min_y:.2f}~{obj.bounding_box_max_y:.2f}, " \
                   f"{obj.bounding_box_min_z:.2f}~{obj.bounding_box_max_z:.2f})"
        return "No bounds"
    display_bounding_box.short_description = "Bounding Box"


@admin.register(OnlineCalibration)
class OnlineCalibrationAdmin(admin.ModelAdmin):
    """온라인 캘리브레이션 관리"""
    
    list_display = ['session', 'tracking_timestamp_us', 'utc_timestamp_ns', 'display_data_size', 'created_at']
    list_filter = ['session', 'created_at']
    readonly_fields = ['created_at', 'raw_jsonl_data']
    
    def display_data_size(self, obj):
        data_size = len(str(obj.raw_jsonl_data)) if obj.raw_jsonl_data else 0
        return f"{data_size} chars"
    display_data_size.short_description = "Data Size"


@admin.register(MPSStreamingStats)
class MPSStreamingStatsAdmin(admin.ModelAdmin):
    """MPS 스트리밍 통계 관리"""
    
    list_display = [
        'session', 'display_processing_rate', 'display_data_counts',
        'display_performance', 'updated_at'
    ]
    list_filter = ['session', 'updated_at']
    readonly_fields = ['updated_at']
    
    def display_processing_rate(self, obj):
        if obj.total_frames > 0:
            rate = (obj.processed_frames / obj.total_frames) * 100
            color = 'green' if rate > 90 else 'orange' if rate > 70 else 'red'
            return format_html(
                '<span style="color: {};">{:.1f}% ({}/{})</span>',
                color, rate, obj.processed_frames, obj.total_frames
            )
        return "No data"
    display_processing_rate.short_description = "Processing Rate"
    
    def display_data_counts(self, obj):
        return f"👁️{obj.eye_gaze_count} 🤚{obj.hand_tracking_count} 📍{obj.slam_count}"
    display_data_counts.short_description = "Data Counts"
    
    def display_performance(self, obj):
        return f"CPU: {obj.cpu_usage_percent:.1f}%, RAM: {obj.memory_usage_mb:.0f}MB"
    display_performance.short_description = "Performance"
