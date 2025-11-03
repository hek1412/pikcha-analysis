@echo off
echo ============================================================
echo ПЕРЕСОЗДАНИЕ ТАБЛИЦ CLICKHOUSE
echo ============================================================
echo.

echo [1/4] Удаление старых баз данных...
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --query "DROP DATABASE IF EXISTS pikcha_raw; DROP DATABASE IF EXISTS pikcha_processed; DROP DATABASE IF EXISTS pikcha_mart;"
echo ✓ Старые базы данных удалены
echo.

echo [2/4] Создание RAW таблиц...
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --queries-file /scripts/5_clickhouse_raw_tables_OPTIMIZED.sql
echo ✓ RAW таблицы созданы
echo.

echo [3/4] Создание MART таблиц и Materialized Views...
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --queries-file /scripts/6_clickhouse_mart_tables.sql
echo ✓ MART таблицы и MVs созданы
echo.

echo [4/4] Проверка созданных таблиц...
echo.
echo RAW таблицы:
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --query "SHOW TABLES FROM pikcha_raw;"
echo.
echo MART таблицы:
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --query "SHOW TABLES FROM pikcha_mart;"
echo.
echo Materialized Views:
docker exec -it pikcha-clickhouse clickhouse-client -u pikcha_user --password pikcha_clickhouse_2025 --query "SELECT name FROM system.tables WHERE database='pikcha_raw' AND engine='MaterializedView';"
echo.

echo ============================================================
echo ✅ ГОТОВО! Теперь запустите:
echo    python scripts/4_kafka_consumer.py
echo ============================================================
pause
