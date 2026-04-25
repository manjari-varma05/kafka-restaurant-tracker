@echo off

echo Starting Docker (Kafka + Zookeeper)...
docker-compose up -d

timeout /t 10

echo Starting Producer...
start cmd /k "python producer.py"

timeout /t 3

echo Starting Flask App...
start cmd /k "python app.py"

timeout /t 3

start http://127.0.0.1:5000