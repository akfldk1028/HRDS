"""
Kafka 통합 모듈 - 기존 Observer 패턴에 Kafka Producer 추가
기존 구조를 전혀 건드리지 않고 Kafka로 데이터를 추가 전송
"""

from kafka import KafkaProducer
import json
import logging
from typing import Optional, Dict, Any
import time

logger = logging.getLogger(__name__)

class AriaKafkaIntegration:
    """
    기존 Observer 패턴에 Kafka를 추가하는 통합 클래스
    구조 변경 없이 데이터를 Kafka로도 전송
    """
    
    def __init__(self, bootstrap_servers='localhost:9092', enabled=True):
        """
        Kafka Producer 초기화
        enabled=False로 설정하면 Kafka 없이도 작동 (기존 방식)
        """
        self.enabled = enabled
        self.producer = None
        
        if self.enabled:
            try:
                self.producer = KafkaProducer(
                    bootstrap_servers=bootstrap_servers,
                    value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8'),
                    key_serializer=lambda k: k.encode('utf-8') if k else None,
                    compression_type='gzip',
                    batch_size=16384,
                    linger_ms=10,
                    request_timeout_ms=5000,  # 5초 타임아웃
                    retry_backoff_ms=100,     # 재시도 간격
                    max_in_flight_requests_per_connection=1,  # 연결당 최대 1개 요청
                    acks=0  # 응답 대기 안함 (성능 우선)
                )
                logger.info(f"Kafka Producer 초기화 성공: {bootstrap_servers}")
                print(f"Kafka 통합 활성화됨: {bootstrap_servers}")
                
                # Kafka 토픽 정의
                self.topics = {
                    'camera': 'aria-camera-stream',
                    'sensor': 'aria-sensor-stream',
                    'gps': 'aria-gps-stream',
                    'wifi': 'aria-wifi-stream',
                    'bluetooth': 'aria-bluetooth-stream',
                    'imu': 'aria-imu-stream',
                    'audio': 'aria-audio-stream'
                }
                
            except Exception as e:
                logger.error(f"Kafka Producer 초기화 실패: {e}")
                print(f"Kafka 연결 실패 - 기존 방식으로 작동: {e}")
                self.enabled = False
                self.producer = None
    
    def send_camera_data(self, camera_type: str, frame_data: Dict[str, Any]):
        """
        카메라 데이터를 Kafka로 전송 (비차단)
        기존 Queue 처리와 병렬로 실행
        """
        if not self.enabled or not self.producer:
            return  # Kafka 비활성화 시 아무것도 안 함
        
        try:
            # Kafka 메시지 생성
            kafka_message = {
                'camera_type': camera_type,
                'frame_number': frame_data.get('frame_number', 0),
                'timestamp_ns': frame_data.get('timestamp_ns', int(time.time() * 1e9)),
                'image_size': len(frame_data.get('image_bytes', b'')) if 'image_bytes' in frame_data else 0,
                'metadata': {
                    'shape': frame_data.get('shape'),
                    'encoding': 'jpeg'
                }
            }
            
            # 비동기 전송 (차단하지 않음)
            future = self.producer.send(
                self.topics['camera'],
                key=camera_type,
                value=kafka_message
            )
            
            # 콜백으로 결과 확인 (선택사항)
            future.add_callback(self._on_send_success)
            future.add_errback(self._on_send_error)
            
        except Exception as e:
            logger.error(f"Kafka 카메라 데이터 전송 오류: {e}")
            # 오류가 나도 기존 시스템에 영향 없음
    
    def send_sensor_data(self, sensor_type: str, sensor_data: Dict[str, Any]):
        """
        센서 데이터를 Kafka로 전송 (비차단)
        """
        if not self.enabled or not self.producer:
            return
        
        try:
            # 센서 타입별 토픽 선택
            topic = self.topics.get(sensor_type, self.topics['sensor'])
            
            # Kafka 메시지 생성
            kafka_message = {
                'sensor_type': sensor_type,
                'timestamp_ns': sensor_data.get('timestamp_ns', int(time.time() * 1e9)),
                'data': sensor_data.get('data', {}),
                'frame_number': sensor_data.get('frame_number', 0)
            }
            
            # GPS, WiFi, Bluetooth는 전용 토픽으로
            if sensor_type in ['gps', 'wifi', 'bluetooth']:
                topic = self.topics[sensor_type]
            
            # 비동기 전송
            self.producer.send(
                topic,
                key=sensor_type,
                value=kafka_message
            )
            
        except Exception as e:
            logger.error(f"Kafka 센서 데이터 전송 오류: {e}")
    
    def _on_send_success(self, record_metadata):
        """전송 성공 콜백"""
        logger.debug(f"Kafka 전송 성공: {record_metadata.topic}[{record_metadata.partition}]@{record_metadata.offset}")
    
    def _on_send_error(self, exception):
        """전송 실패 콜백"""
        logger.error(f"Kafka 전송 실패: {exception}")
    
    def flush(self):
        """버퍼에 있는 모든 메시지 전송"""
        if self.producer:
            self.producer.flush()
    
    def close(self):
        """Producer 종료"""
        if self.producer:
            self.flush()
            self.producer.close()
            logger.info("Kafka Producer 종료됨")


class KafkaEnhancedObserver:
    """
    기존 Observer를 확장하여 Kafka 전송 기능 추가
    기존 로직은 그대로 유지하면서 Kafka로도 전송
    """
    
    def __init__(self, original_observer, kafka_integration: Optional[AriaKafkaIntegration] = None):
        """
        Args:
            original_observer: 기존 Observer 인스턴스
            kafka_integration: Kafka 통합 인스턴스 (없으면 Kafka 사용 안 함)
        """
        self.original_observer = original_observer
        self.kafka = kafka_integration
    
    def on_image_received(self, image, record, camera_type: str):
        """
        기존 Observer 메서드 호출 + Kafka 전송
        """
        # 1. 기존 Observer 로직 실행 (변경 없음)
        self.original_observer.on_image_received(image, record, camera_type)
        
        # 2. Kafka로도 전송 (추가 기능)
        if self.kafka and self.kafka.enabled:
            frame_data = {
                'frame_number': self.original_observer.frame_counts.get(camera_type, 0),
                'timestamp_ns': getattr(record, 'capture_timestamp_ns', int(time.time() * 1e9)),
                'shape': image.shape if hasattr(image, 'shape') else None
            }
            print(f"Kafka 전송: {camera_type} 프레임 {frame_data['frame_number']}")
            self.kafka.send_camera_data(camera_type, frame_data)
    
    def on_sensor_data_received(self, sensor_type: str, sensor_data, timestamp_ns: int, sensor_config: dict):
        """
        기존 Observer 메서드 호출 + Kafka 전송
        """
        # 1. 기존 Observer 로직 실행
        if hasattr(self.original_observer, 'on_sensor_data_received'):
            self.original_observer.on_sensor_data_received(sensor_type, sensor_data, timestamp_ns, sensor_config)
        
        # 2. Kafka로도 전송
        if self.kafka:
            kafka_data = {
                'timestamp_ns': timestamp_ns,
                'data': self.original_observer.sensor_data.get(sensor_type, {}) if hasattr(self.original_observer, 'sensor_data') else {},
                'frame_number': self.original_observer.sensor_counts.get(sensor_type, 0) if hasattr(self.original_observer, 'sensor_counts') else 0
            }
            self.kafka.send_sensor_data(sensor_type, kafka_data)
    
    def __getattr__(self, name):
        """
        나머지 모든 속성/메서드는 원본 Observer로 전달
        완벽한 투명성 보장
        """
        return getattr(self.original_observer, name)