@echo off
title Smart Parking Pipeline Full - Final v2
echo ===============================
echo   Starting Smart Parking Pipeline with NiFi
echo ===============================
echo.

REM -------------------------------------
REM 1️⃣ تشغيل Zookeeper
REM -------------------------------------
start "Zookeeper" cmd /k "cd /d ""C:\kafka"" && .\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties"

timeout /t 15 >nul

REM -------------------------------------
REM 2️⃣ تشغيل Kafka Broker
REM -------------------------------------
start "Kafka Broker" cmd /k "cd /d ""C:\kafka"" && .\bin\windows\kafka-server-start.bat .\config\server.properties"


timeout /t 15 >nul
REM ننتظر 25 ثانية عشان Kafka يشتغل كويس


REM -------------------------------------
REM 3️⃣ تشغيل NiFi
REM -------------------------------------
start "NiFi" cmd /k "cd /d ""C:\nifi\bin"" && run-nifi.bat"

REM ننتظر 15 ثانية عشان NiFi يشتغل
timeout /t 15 >nul


REM -------------------------------------
REM 5️⃣ تشغيل Producer
REM -------------------------------------
start "Producer" cmd /k ""C:\Program Files\Python313\python.exe" "E:\Projects\big_data_project\UrbanAirPollutionDataset_fixed.csv""

echo.
echo ===============================
echo   Pipeline is running...
echo   Check the consoles for logs.
echo ===============================
pause

دا ملف البات الي بشغل منه