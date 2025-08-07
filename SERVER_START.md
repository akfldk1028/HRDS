# 서버 시작 명령어

## Django 서버 시작
```bash
cd "D:\Data\05_CGXR\HRD\HRD_Backend"
myenv_windows\Scripts\python.exe HRD\manage.py runserver
```

## 주요 URL
- 메인 서버: http://127.0.0.1:8000/
- 센서 스트리밍: http://127.0.0.1:8000/api/v1/aria-sessions/concurrent-sensor-page/
- Admin: http://127.0.0.1:8000/admin/

## 문제 해결
- cp949 인코딩 오류: 코드에서 이모지 제거
- 가상환경 경로: myenv_windows\Scripts\python.exe 사용