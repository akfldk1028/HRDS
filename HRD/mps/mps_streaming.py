"""
MPS 스트리밍 모듈 - deliver_queued_sensor_data 패턴 활용
Eye Gaze, Hand Tracking, SLAM 데이터를 동시 처리
"""

import logging
import threading
import time
from queue import Queue, Empty
from typing import Dict, Optional
import pandas as pd
import numpy as np
from pathlib import Path

# Project Aria SDK
try:
    from projectaria_tools.core import data_provider, mps
    from projectaria_tools.core.mps import MpsDataProvider
    from projectaria_tools.core.sensor_data import TimeDomain
    ARIA_SDK_AVAILABLE = True
except ImportError:
    ARIA_SDK_AVAILABLE = False
    print("Warning: Project Aria SDK not available")

logger = logging.getLogger(__name__)


class MPSDataObserver:
    """
    MPS 데이터 Observer 패턴 구현
    Eye Gaze, Hand Tracking, SLAM 동시 처리
    """
    
    def __init__(self):
        # MPS 데이터별 Queue
        self.mps_queues = {
            'eye_gaze_general': Queue(maxsize=10),
            'eye_gaze_personalized': Queue(maxsize=10),
            'hand_tracking': Queue(maxsize=10),
            'slam_trajectory': Queue(maxsize=10),
            'online_calibration': Queue(maxsize=5),
            'point_cloud': Queue(maxsize=5)
        }
        
        # 카운터
        self.mps_counts = {
            'eye_gaze_general': 0,
            'eye_gaze_personalized': 0,
            'hand_tracking': 0,
            'slam_trajectory': 0,
            'online_calibration': 0,
            'point_cloud': 0
        }
        
        # 최신 데이터 캐시
        self.latest_data = {}
        
        print("[MPS Observer] 초기화 완료 - Eye Gaze, Hand Tracking, SLAM 지원")
    
    def on_eye_gaze_received(self, eye_gaze_data: dict, timestamp_us: int):
        """Eye Gaze 데이터 처리 - General/Personalized 구분"""
        try:
            gaze_type = eye_gaze_data.get('gaze_type', 'GENERAL').lower()
            queue_key = f'eye_gaze_{gaze_type.lower()}'
            
            if queue_key not in self.mps_counts:
                queue_key = 'eye_gaze_general'  # fallback
            
            self.mps_counts[queue_key] += 1
            
            if self.mps_queues[queue_key].full():
                try:
                    self.mps_queues[queue_key].get_nowait()
                except Empty:
                    pass
            
            data_item = {
                'data': eye_gaze_data,
                'tracking_timestamp_us': timestamp_us,
                'frame_number': self.mps_counts[queue_key],
                'data_type': queue_key
            }
            
            self.mps_queues[queue_key].put(data_item)
            self.latest_data[queue_key] = data_item
            
            print(f"[Eye Gaze {gaze_type.upper()}] Frame {self.mps_counts[queue_key]}, "
                  f"Left Yaw: {eye_gaze_data.get('left_yaw_rads_cpf', 0):.3f}, "
                  f"Right Yaw: {eye_gaze_data.get('right_yaw_rads_cpf', 0):.3f}, "
                  f"Pitch: {eye_gaze_data.get('pitch_rads_cpf', 0):.3f}, "
                  f"Depth: {eye_gaze_data.get('depth_m', 0):.3f}m")
            
        except Exception as e:
            logger.error(f"Eye Gaze Observer 오류: {e}")
    
    def on_hand_tracking_received(self, hand_data: dict, timestamp_us: int):
        """Hand Tracking 데이터 처리 - 실제 CSV 필드명 사용"""
        try:
            self.mps_counts['hand_tracking'] += 1
            
            if self.mps_queues['hand_tracking'].full():
                try:
                    self.mps_queues['hand_tracking'].get_nowait()
                except Empty:
                    pass
            
            data_item = {
                'data': hand_data,
                'tracking_timestamp_us': timestamp_us,
                'frame_number': self.mps_counts['hand_tracking'],
                'data_type': 'hand_tracking'
            }
            
            self.mps_queues['hand_tracking'].put(data_item)
            self.latest_data['hand_tracking'] = data_item
            
            print(f"[Hand Tracking] Frame {self.mps_counts['hand_tracking']}, "
                  f"Left Conf: {hand_data.get('left_tracking_confidence', 0):.3f}, "
                  f"Right Conf: {hand_data.get('right_tracking_confidence', 0):.3f}, "
                  f"Left Wrist: ({hand_data.get('tx_left_device_wrist', 0):.3f}, "
                  f"{hand_data.get('ty_left_device_wrist', 0):.3f}, "
                  f"{hand_data.get('tz_left_device_wrist', 0):.3f})")
            
        except Exception as e:
            logger.error(f"Hand Tracking Observer 오류: {e}")
    
    def on_slam_trajectory_received(self, slam_data: dict, timestamp_us: int):
        """SLAM Trajectory 데이터 처리 - 실제 CSV 필드명 사용"""
        try:
            self.mps_counts['slam_trajectory'] += 1
            
            if self.mps_queues['slam_trajectory'].full():
                try:
                    self.mps_queues['slam_trajectory'].get_nowait()
                except Empty:
                    pass
            
            data_item = {
                'data': slam_data,
                'tracking_timestamp_us': timestamp_us,
                'frame_number': self.mps_counts['slam_trajectory'],
                'data_type': 'slam_trajectory'
            }
            
            self.mps_queues['slam_trajectory'].put(data_item)
            self.latest_data['slam_trajectory'] = data_item
            
            print(f"[SLAM] Frame {self.mps_counts['slam_trajectory']}, "
                  f"Pos: ({slam_data.get('tx_odometry_device', 0):.3f}, "
                  f"{slam_data.get('ty_odometry_device', 0):.3f}, "
                  f"{slam_data.get('tz_odometry_device', 0):.3f}), "
                  f"Quality: {slam_data.get('quality_score', 0):.2f}")
            
        except Exception as e:
            logger.error(f"SLAM Observer 오류: {e}")
    
    def on_calibration_received(self, calib_data: dict, timestamp_us: int):
        """Online Calibration 데이터 처리 - JSONL 데이터"""
        try:
            self.mps_counts['online_calibration'] += 1
            
            if self.mps_queues['online_calibration'].full():
                try:
                    self.mps_queues['online_calibration'].get_nowait()
                except Empty:
                    pass
            
            data_item = {
                'data': calib_data,
                'tracking_timestamp_us': timestamp_us,
                'frame_number': self.mps_counts['online_calibration'],
                'data_type': 'online_calibration'
            }
            
            self.mps_queues['online_calibration'].put(data_item)
            self.latest_data['online_calibration'] = data_item
            
            print(f"[Calibration] Frame {self.mps_counts['online_calibration']}, "
                  f"Timestamp: {timestamp_us}, "
                  f"UTC: {calib_data.get('utc_timestamp_ns', -1)}")
            
        except Exception as e:
            logger.error(f"Calibration Observer 오류: {e}")
    
    def get_latest_data(self, data_type: str) -> Optional[dict]:
        """특정 타입의 최신 데이터 반환 - 큐에서 제거하지 않고 복사본 반환"""
        return self.latest_data.get(data_type)
    
    def get_all_latest_data(self) -> Dict[str, dict]:
        """모든 MPS 데이터의 최신 정보 반환 - raw 데이터 그대로"""
        return self.latest_data.copy()


class MPSDataStreaming:
    """
    MPS 데이터 스트리밍 클래스
    CSV 파일 기반 + VRS 동기화
    """
    
    def __init__(self, vrs_file_path: str, mps_data_path: str):
        self.vrs_file_path = vrs_file_path
        self.mps_data_path = Path(mps_data_path)
        self.observer = MPSDataObserver()
        self.is_streaming = False
        self.streaming_thread = None
        
        # MPS 데이터 로더 초기화
        self.eye_gaze_general_df = None
        self.eye_gaze_personalized_df = None
        self.hand_tracking_df = None
        self.slam_trajectory_df = None
        self.online_calibration_data = []
        
        # MPS 데이터 로드
        self._load_mps_data()
        
        print(f"[MPS Streaming] 초기화 완료")
        print(f"  VRS: {vrs_file_path}")
        print(f"  MPS: {mps_data_path}")
        print(f"  파일 존재 확인: VRS={Path(vrs_file_path).exists()}, MPS={Path(mps_data_path).exists()}")
    
    def _load_mps_data(self):
        """MPS CSV/JSONL 데이터 로드 - 모든 필수 데이터"""
        try:
            # Eye Gaze 데이터 로드 - General + Personalized 둘다
            eye_gaze_general = self.mps_data_path / "eye_gaze" / "general_eye_gaze.csv"
            if eye_gaze_general.exists():
                self.eye_gaze_general_df = pd.read_csv(eye_gaze_general)
                print(f"[Load] Eye Gaze General: {len(self.eye_gaze_general_df)} rows ({len(self.eye_gaze_general_df.columns)} fields)")
            
            eye_gaze_personalized = self.mps_data_path / "eye_gaze" / "personalized_eye_gaze.csv"
            if eye_gaze_personalized.exists():
                self.eye_gaze_personalized_df = pd.read_csv(eye_gaze_personalized)
                print(f"[Load] Eye Gaze Personalized: {len(self.eye_gaze_personalized_df)} rows ({len(self.eye_gaze_personalized_df.columns)} fields)")
            
            # Hand Tracking 데이터 로드
            hand_tracking_file = self.mps_data_path / "hand_tracking" / "hand_tracking_results.csv"
            if hand_tracking_file.exists():
                self.hand_tracking_df = pd.read_csv(hand_tracking_file)
                print(f"[Load] Hand Tracking: {len(self.hand_tracking_df)} rows ({len(self.hand_tracking_df.columns)} fields)")
            
            # SLAM Trajectory 데이터 로드 - Closed Loop 우선 (더 정확함)
            slam_closed_loop = self.mps_data_path / "slam" / "closed_loop_trajectory.csv"
            if slam_closed_loop.exists():
                self.slam_trajectory_df = pd.read_csv(slam_closed_loop)
                print(f"[Load] SLAM Closed Loop: {len(self.slam_trajectory_df)} rows ({len(self.slam_trajectory_df.columns)} fields)")
            else:
                slam_open_loop = self.mps_data_path / "slam" / "open_loop_trajectory.csv"
                if slam_open_loop.exists():
                    self.slam_trajectory_df = pd.read_csv(slam_open_loop)
                    print(f"[Load] SLAM Open Loop: {len(self.slam_trajectory_df)} rows ({len(self.slam_trajectory_df.columns)} fields)")
            
            # Online Calibration 데이터 로드 (JSONL)
            online_calib_file = self.mps_data_path / "slam" / "online_calibration.jsonl"
            if online_calib_file.exists():
                import json
                with open(online_calib_file, 'r') as f:
                    for line in f:
                        if line.strip():
                            self.online_calibration_data.append(json.loads(line.strip()))
                print(f"[Load] Online Calibration: {len(self.online_calibration_data)} JSONL records")
            
        except Exception as e:
            logger.error(f"MPS 데이터 로드 실패: {e}")
    
    def start_mps_streaming(self):
        """MPS 스트리밍 시작"""
        if self.is_streaming:
            return "이미 MPS 스트리밍 중"
        
        self.is_streaming = True
        self.streaming_thread = threading.Thread(target=self._mps_streaming_loop)
        self.streaming_thread.daemon = True
        self.streaming_thread.start()
        
        print("[START] MPS 데이터 스트리밍 시작")
        return "MPS 스트리밍 시작됨"
    
    def stop_mps_streaming(self):
        """MPS 스트리밍 중지"""
        self.is_streaming = False
        if self.streaming_thread:
            self.streaming_thread.join(timeout=5.0)
        print("[STOP] MPS 스트리밍 중지")
        return "MPS 스트리밍 중지됨"
    
    def _mps_streaming_loop(self):
        """
        MPS 데이터 스트리밍 루프
        CSV 데이터를 시간순으로 처리하며 순환 재생
        """
        replay_count = 0
        
        while self.is_streaming:
            try:
                replay_count += 1
                print(f"[REPLAY] MPS 순환 재생 시작 - {replay_count}회차 (더 느린 속도로 명확하게)")
                
                # 각 데이터프레임의 인덱스 초기화
                eye_gaze_general_idx = 0
                eye_gaze_personalized_idx = 0
                hand_tracking_idx = 0
                slam_idx = 0
                calibration_idx = 0
                
                # 시뮬레이션 타임스탬프
                start_time_ns = int(time.time() * 1e9)
                frame_count = 0
                
                # 데이터가 있는 동안 스트리밍
                while self.is_streaming:
                    current_time_us = int(time.time() * 1e6)
                    elapsed_us = current_time_us - (start_time_ns // 1000)
                    
                    # Eye Gaze General 처리 (전체 Raw CSV 데이터)
                    if self.eye_gaze_general_df is not None and eye_gaze_general_idx < len(self.eye_gaze_general_df):
                        row = self.eye_gaze_general_df.iloc[eye_gaze_general_idx]
                        raw_data = row.to_dict()
                        for key, value in raw_data.items():
                            if pd.isna(value):
                                raw_data[key] = 0.0
                            elif isinstance(value, (int, float)):
                                raw_data[key] = float(value)
                        
                        eye_gaze_data = {
                            'left_yaw_rads_cpf': float(row.get('left_yaw_rads_cpf', 0)),
                            'right_yaw_rads_cpf': float(row.get('right_yaw_rads_cpf', 0)),
                            'pitch_rads_cpf': float(row.get('pitch_rads_cpf', 0)),
                            'depth_m': float(row.get('depth_m', 1.0)),
                            'gaze_type': 'GENERAL',
                            'raw_csv_data': raw_data
                        }
                        self.observer.on_eye_gaze_received(eye_gaze_data, int(row.get('tracking_timestamp_us', elapsed_us)))
                        eye_gaze_general_idx += 1
                    
                    # Eye Gaze Personalized 처리 (전체 Raw CSV 데이터)
                    if self.eye_gaze_personalized_df is not None and eye_gaze_personalized_idx < len(self.eye_gaze_personalized_df):
                        row = self.eye_gaze_personalized_df.iloc[eye_gaze_personalized_idx]
                        raw_data = row.to_dict()
                        for key, value in raw_data.items():
                            if pd.isna(value):
                                raw_data[key] = 0.0
                            elif isinstance(value, (int, float)):
                                raw_data[key] = float(value)
                        
                        eye_gaze_data = {
                            'left_yaw_rads_cpf': float(row.get('left_yaw_rads_cpf', 0)),
                            'right_yaw_rads_cpf': float(row.get('right_yaw_rads_cpf', 0)),
                            'pitch_rads_cpf': float(row.get('pitch_rads_cpf', 0)),
                            'depth_m': float(row.get('depth_m', 1.0)),
                            'gaze_type': 'PERSONALIZED',
                            'raw_csv_data': raw_data
                        }
                        self.observer.on_eye_gaze_received(eye_gaze_data, int(row.get('tracking_timestamp_us', elapsed_us)))
                        eye_gaze_personalized_idx += 1
                    
                    # Hand Tracking 처리 (전체 Raw CSV 데이터)
                    if self.hand_tracking_df is not None and hand_tracking_idx < len(self.hand_tracking_df):
                        row = self.hand_tracking_df.iloc[hand_tracking_idx]
                        
                        # 전체 CSV row를 dict로 변환 (모든 126개 필드)
                        raw_data = row.to_dict()
                        
                        # NaN 값들을 0으로 처리
                        for key, value in raw_data.items():
                            if pd.isna(value):
                                raw_data[key] = 0.0
                            elif isinstance(value, (int, float)):
                                raw_data[key] = float(value)
                        
                        hand_data = {
                            # 주요 필드들 (빠른 접근용)
                            'left_tracking_confidence': float(row.get('left_tracking_confidence', 0)),
                            'right_tracking_confidence': float(row.get('right_tracking_confidence', 0)),
                            'tx_left_device_wrist': float(row.get('tx_left_device_wrist', 0)),
                            'ty_left_device_wrist': float(row.get('ty_left_device_wrist', 0)),
                            'tz_left_device_wrist': float(row.get('tz_left_device_wrist', 0)),
                            'tx_right_device_wrist': float(row.get('tx_right_device_wrist', 0)),
                            'ty_right_device_wrist': float(row.get('ty_right_device_wrist', 0)),
                            'tz_right_device_wrist': float(row.get('tz_right_device_wrist', 0)),
                            # 전체 Raw 데이터
                            'raw_csv_data': raw_data
                        }
                        self.observer.on_hand_tracking_received(hand_data, int(row.get('tracking_timestamp_us', elapsed_us)))
                        hand_tracking_idx += 1
                    
                    # SLAM Trajectory 처리 (전체 Raw CSV 데이터)
                    if self.slam_trajectory_df is not None and slam_idx < len(self.slam_trajectory_df):
                        row = self.slam_trajectory_df.iloc[slam_idx]
                        
                        # 전체 CSV row를 dict로 변환
                        raw_data = row.to_dict()
                        for key, value in raw_data.items():
                            if pd.isna(value):
                                raw_data[key] = 0.0
                            elif isinstance(value, (int, float)):
                                raw_data[key] = float(value)
                        
                        # Closed Loop 또는 Open Loop에 따라 필드 선택
                        if 'tx_world_device' in raw_data:
                            # Closed Loop (더 정확한 world 좌표)
                            slam_data = {
                                'tx_odometry_device': float(row.get('tx_world_device', 0)),
                                'ty_odometry_device': float(row.get('ty_world_device', 0)),
                                'tz_odometry_device': float(row.get('tz_world_device', 0)),
                                'qx_odometry_device': float(row.get('qx_world_device', 0)),
                                'qy_odometry_device': float(row.get('qy_world_device', 0)),
                                'qz_odometry_device': float(row.get('qz_world_device', 0)),
                                'qw_odometry_device': float(row.get('qw_world_device', 1)),
                                'quality_score': float(row.get('quality_score', 1.0)),
                                'trajectory_type': 'CLOSED_LOOP',
                                'raw_csv_data': raw_data
                            }
                        else:
                            # Open Loop
                            slam_data = {
                                'tx_odometry_device': float(row.get('tx_odometry_device', 0)),
                                'ty_odometry_device': float(row.get('ty_odometry_device', 0)),
                                'tz_odometry_device': float(row.get('tz_odometry_device', 0)),
                                'qx_odometry_device': float(row.get('qx_odometry_device', 0)),
                                'qy_odometry_device': float(row.get('qy_odometry_device', 0)),
                                'qz_odometry_device': float(row.get('qz_odometry_device', 0)),
                                'qw_odometry_device': float(row.get('qw_odometry_device', 1)),
                                'quality_score': float(row.get('quality_score', 0.5)),
                                'trajectory_type': 'OPEN_LOOP',
                                'raw_csv_data': raw_data
                            }
                        self.observer.on_slam_trajectory_received(slam_data, int(row.get('tracking_timestamp_us', elapsed_us)))
                        slam_idx += 1
                    
                    # Online Calibration 처리 (JSONL 데이터)
                    if self.online_calibration_data and calibration_idx < len(self.online_calibration_data):
                        calib_data = self.online_calibration_data[calibration_idx]
                        
                        calibration_item = {
                            'tracking_timestamp_us': calib_data.get('tracking_timestamp_us', elapsed_us),
                            'utc_timestamp_ns': calib_data.get('utc_timestamp_ns', -1),
                            'raw_jsonl_data': calib_data
                        }
                        self.observer.on_calibration_received(calibration_item, calib_data.get('tracking_timestamp_us', elapsed_us))
                        calibration_idx += 1
                    
                    # 모든 데이터를 다 읽었는지 확인
                    all_done = (
                        (self.eye_gaze_general_df is None or eye_gaze_general_idx >= len(self.eye_gaze_general_df)) and
                        (self.eye_gaze_personalized_df is None or eye_gaze_personalized_idx >= len(self.eye_gaze_personalized_df)) and
                        (self.hand_tracking_df is None or hand_tracking_idx >= len(self.hand_tracking_df)) and
                        (self.slam_trajectory_df is None or slam_idx >= len(self.slam_trajectory_df)) and
                        (not self.online_calibration_data or calibration_idx >= len(self.online_calibration_data))
                    )
                    
                    if all_done:
                        print(f"[DONE] {replay_count}회차 MPS 순환 완료")
                        break
                    
                    # 프레임 카운트 증가 및 주기적 상태 출력
                    frame_count += 1
                    if frame_count % 10 == 0:
                        print(f"[STREAMING] Frame {frame_count}, Eye:{eye_gaze_general_idx}/{len(self.eye_gaze_general_df) if self.eye_gaze_general_df is not None else 0}, Hand:{hand_tracking_idx}/{len(self.hand_tracking_df) if self.hand_tracking_df is not None else 0}, SLAM:{slam_idx}/{len(self.slam_trajectory_df) if self.slam_trajectory_df is not None else 0}")
                    
                    # 매우 빠른 스트리밍 (100ms 대기, 10 FPS)
                    time.sleep(0.1)
                
                # 순환 재생을 위한 짧은 대기
                if self.is_streaming:
                    print("[REPLAY] MPS 데이터 끝 - 처음부터 다시 재생")
                    time.sleep(0.5)
                    
            except Exception as e:
                logger.error(f"MPS 스트리밍 루프 오류 ({replay_count}회차): {e}")
                
                if self.is_streaming:
                    print("[WAIT] 3초 후 재시도...")
                    time.sleep(3)
        
        print(f"[STOP] MPS 스트리밍 루프 종료 (총 {replay_count}회차 재생)")


class MPSKafkaIntegration:
    """
    MPS 데이터를 Kafka로 전송하는 통합 클래스
    기존 Observer 패턴과 연동
    """
    
    def __init__(self, kafka_producer=None):
        self.kafka_producer = kafka_producer
        self.topics = {
            'eye_gaze': 'mps-eye-gaze',
            'hand_tracking': 'mps-hand-tracking',
            'slam_trajectory': 'mps-slam-trajectory',
            'point_cloud': 'mps-point-cloud'
        }
    
    def send_eye_gaze(self, data: dict):
        """Eye Gaze 데이터를 Kafka로 전송"""
        if self.kafka_producer:
            try:
                self.kafka_producer.send(
                    self.topics['eye_gaze'],
                    value=data,
                    key='eye_gaze'
                )
            except Exception as e:
                logger.error(f"Kafka Eye Gaze 전송 오류: {e}")
    
    def send_hand_tracking(self, data: dict):
        """Hand Tracking 데이터를 Kafka로 전송"""
        if self.kafka_producer:
            try:
                self.kafka_producer.send(
                    self.topics['hand_tracking'],
                    value=data,
                    key='hand_tracking'
                )
            except Exception as e:
                logger.error(f"Kafka Hand Tracking 전송 오류: {e}")
    
    def send_slam_trajectory(self, data: dict):
        """SLAM Trajectory 데이터를 Kafka로 전송"""
        if self.kafka_producer:
            try:
                self.kafka_producer.send(
                    self.topics['slam_trajectory'],
                    value=data,
                    key='slam'
                )
            except Exception as e:
                logger.error(f"Kafka SLAM 전송 오류: {e}")


# 글로벌 인스턴스
mps_streaming_instance = None

def get_mps_streaming():
    """글로벌 MPS 스트리밍 인스턴스 획득"""
    global mps_streaming_instance
    
    if mps_streaming_instance is None:
        # 기본 경로 설정 (현재 프로젝트 구조에 맞게 수정)
        from django.conf import settings
        import os
        
        base_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        vrs_file = os.path.join(base_dir, "data", "mps_samples", "sample.vrs")
        mps_data = os.path.join(base_dir, "data", "mps_samples")
        
        mps_streaming_instance = MPSDataStreaming(vrs_file, mps_data)
        
        # 자동으로 스트리밍 시작 (실제 raw 데이터 바로 사용)
        if not mps_streaming_instance.is_streaming:
            mps_streaming_instance.start_mps_streaming()
            print("[AUTO START] MPS 스트리밍 자동 시작 - Raw 데이터 스트리밍")
    
    return mps_streaming_instance