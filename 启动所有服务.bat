@echo off
chcp 65001 >nul
echo ========================================
echo 简历处理系统 - 启动服务
echo ========================================
echo.

cd /d %~dp0

echo [1/3] 启动 Worker 处理服务...
start "Worker" cmd /k "conda activate ocrmq && python main.py"
timeout /t 2 /nobreak >nul

echo [2/3] 启动 Web 上传服务 (8080)...
start "Upload-8080" cmd /k "conda activate ocrmq && python upload_service.py"
timeout /t 2 /nobreak >nul

echo [3/3] 启动管理后台 (9090)...
start "Admin-9090" cmd /k "conda activate ocrmq && python admin_service.py"
timeout /t 3 /nobreak >nul

echo.
echo ========================================
echo 服务已启动
echo ========================================
echo.
echo 📱 用户界面: http://localhost:8080
echo 🎛️ 管理后台: http://localhost:9090
echo.

start http://localhost:8080
timeout /t 1 /nobreak >nul
start http://localhost:9090

echo ✅ 浏览器已打开
pause
