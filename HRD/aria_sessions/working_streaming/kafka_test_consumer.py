"""
Kafka 테스트 Consumer - 실시간으로 메시지 확인
"""

from kafka import KafkaConsumer
import json
from datetime import datetime
import signal
import sys

def signal_handler(sig, frame):
    print('\nConsumer 종료됨')
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)

def test_kafka_messages():
    """실시간으로 Kafka 메시지 확인"""
    print("=== Aria Kafka Consumer 시작 ===")
    print("브라우저에서 스트리밍을 시작하세요!")
    print("Ctrl+C로 종료")
    print()
    
    try:
        consumer = KafkaConsumer(
            'aria-camera-stream',
            'aria-sensor-stream', 
            'aria-gps-stream',
            bootstrap_servers='localhost:9092',
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            auto_offset_reset='latest'  # 최신 메시지만
        )
        
        print("Kafka Consumer 연결됨. 메시지 대기 중...")
        
        message_count = 0
        for message in consumer:
            message_count += 1
            timestamp = datetime.now().strftime("%H:%M:%S")
            
            print(f"[{timestamp}] 메시지 #{message_count}")
            print(f"  토픽: {message.topic}")
            
            if message.topic == 'aria-camera-stream':
                data = message.value
                print(f"  카메라: {data.get('camera_type', 'unknown')}")
                print(f"  프레임: {data.get('frame_number', 0)}")
                print(f"  이미지 크기: {data.get('image_size', 0)} bytes")
                
            elif message.topic in ['aria-sensor-stream', 'aria-gps-stream']:
                data = message.value
                print(f"  센서: {data.get('sensor_type', 'unknown')}")
                print(f"  데이터: {str(data.get('data', {}))[:100]}...")
                
            print()
            
            # 처음 10개 메시지만 자세히 표시
            if message_count >= 10:
                print(f"... (총 {message_count}개 메시지 수신됨)")
                message_count = 0
                
    except Exception as e:
        print(f"Consumer 오류: {e}")

if __name__ == "__main__":
    test_kafka_messages()