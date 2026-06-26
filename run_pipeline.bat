@echo off
SET MONGO_URI=mongodb://localhost:27017/?replicaSet=rs0
SET KAFKA_BROKERS=localhost:9092
SET USE_SNOWFLAKE=false
SET PG_PASSWORD=postgres

python main.py %*
