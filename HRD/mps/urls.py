"""
MPS (Machine Perception Services) URL Configuration
Eye Gaze, Hand Tracking, SLAM API endpoints
"""

from django.urls import path, include
from rest_framework.routers import DefaultRouter

from .views import (
    MPSStreamingControlView,
    MPSDataView,
    MPSDashboardView,
    MPSSessionViewSet,
    EyeGazeDataViewSet,
    HandTrackingDataViewSet,
    SLAMDataViewSet
)

# REST API Router
router = DefaultRouter()
router.register(r'sessions', MPSSessionViewSet, basename='mps-sessions')
router.register(r'eye-gaze', EyeGazeDataViewSet, basename='eye-gaze')
router.register(r'hand-tracking', HandTrackingDataViewSet, basename='hand-tracking')
router.register(r'slam-data', SLAMDataViewSet, basename='slam-data')

urlpatterns = [
    # MPS 스트리밍 제어
    path('streaming/<str:action>/', MPSStreamingControlView.as_view(), name='mps-streaming-control'),
    
    # MPS 실시간 데이터
    path('data/', MPSDataView.as_view(), name='mps-data'),
    
    # MPS 대시보드
    path('dashboard/', MPSDashboardView.as_view(), name='mps-dashboard'),
    
    # REST API
    path('api/', include(router.urls)),
    
    # 편의 엔드포인트들
    path('', MPSDashboardView.as_view(), name='mps-home'),  # 기본 페이지
]