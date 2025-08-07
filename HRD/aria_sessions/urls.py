"""
URLs for working Aria streaming components
"""
from django.urls import path, include
from rest_framework.routers import DefaultRouter
from . import views

# Working streaming components (moved to working_streaming folder)
from .working_streaming.concurrent_streaming_views import (
    ConcurrentStreamingControlView,
    ConcurrentLatestFrameView, 
    ConcurrentMultiFrameView,
    ConcurrentStreamingPageView
)
from .working_streaming.concurrent_sensor_streaming import (
    ConcurrentSensorControlView,
    ConcurrentSensorDataView,
    ConcurrentSensorPageView
)
from .working_streaming.main_dashboard import MainDashboardView

# Kafka 통합 (선택사항 - 기존 구조 유지)
try:
    from .working_streaming.kafka_enhanced_streaming import (
        KafkaStreamingControlView,
        KafkaStreamingPageView,
        KafkaStatusView
    )
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

# Main router for core ViewSets
router = DefaultRouter()
router.register(r'sessions', views.AriaStreamingSessionViewSet)

urlpatterns = [
    # Test endpoint
    path('test/', views.test_view, name='test'),
    
    # Simple test page
    path('server-test/', lambda request: __import__('aria_sessions.working_streaming.simple_test_page', fromlist=['SimpleTestPageView']).SimpleTestPageView.as_view()(request), name='server_test'),
    
    # 🏆 메인 대시보드 (통합 페이지)
    path('main-dashboard/', MainDashboardView.as_view(), name='main_dashboard'),
    
    # 🔥 동시 4카메라 스트리밍 (공식 Observer 패턴)
    path('concurrent-streaming/<str:action>/', ConcurrentStreamingControlView.as_view(), name='concurrent_streaming_control'),
    path('concurrent-latest-frame/', ConcurrentLatestFrameView.as_view(), name='concurrent_latest_frame'),
    path('concurrent-multi-frames/', ConcurrentMultiFrameView.as_view(), name='concurrent_multi_frames'),
    path('concurrent-streaming-page/', ConcurrentStreamingPageView.as_view(), name='concurrent_streaming_page'),
    
    # 🧭 동시 센서 스트리밍 (공식 Observer 패턴)
    path('concurrent-sensor/<str:action>/', ConcurrentSensorControlView.as_view(), name='concurrent_sensor_control'),
    path('concurrent-sensor-data/', ConcurrentSensorDataView.as_view(), name='concurrent_sensor_data'),
    path('concurrent-sensor-page/', ConcurrentSensorPageView.as_view(), name='concurrent_sensor_page'),
    
    # Core ViewSets
    path('', include(router.urls)),
]

# Kafka 통합 URL 추가 (선택사항)
if KAFKA_AVAILABLE:
    from .working_streaming.kafka_enhanced_streaming import KafkaMessagesView
    from .working_streaming.simple_kafka_streaming import SimpleKafkaStreamingPageView
    from .working_streaming.multi_client_kafka import MultiClientKafkaStatusView, MultiClientKafkaPageView
    urlpatterns += [
        # 🚀 Kafka 통합 스트리밍 (기존 구조 + Kafka)
        path('kafka-streaming/<str:action>/', KafkaStreamingControlView.as_view(), name='kafka_streaming_control'),
        # path('kafka-streaming-page/', KafkaStreamingPageView.as_view(), name='kafka_streaming_page'),
        path('simple-kafka-page/', SimpleKafkaStreamingPageView.as_view(), name='simple_kafka_page'),
        path('multi-client-kafka/', MultiClientKafkaPageView.as_view(), name='multi_client_kafka_page'),
        path('kafka-status/', KafkaStatusView.as_view(), name='kafka_status'),
        path('multi-client-status/', MultiClientKafkaStatusView.as_view(), name='multi_client_status'),
        path('kafka-messages/', KafkaMessagesView.as_view(), name='kafka_messages'),
    ]