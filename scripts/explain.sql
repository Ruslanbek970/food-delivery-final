\pset pager off
\echo ''
\echo '=== 1. История заказов клиента БЕЗ индекса (каждая партиция читается целиком: Seq Scan)'
DROP INDEX IF EXISTS orders_customer_created_idx;
EXPLAIN (ANALYZE, COSTS OFF, SUMMARY ON)
SELECT id, created_at, total, status FROM orders WHERE customer = 'customer_42' ORDER BY created_at DESC LIMIT 20;

\echo ''
\echo '=== 2. Создаём составной индекс (customer, created_at DESC) и повторяем запрос'
CREATE INDEX orders_customer_created_idx ON orders (customer, created_at DESC);
EXPLAIN (ANALYZE, COSTS OFF, SUMMARY ON)
SELECT id, created_at, total, status FROM orders WHERE customer = 'customer_42' ORDER BY created_at DESC LIMIT 20;

\echo ''
\echo '=== 3. Отсечение партиций: заказы за последние 7 дней читают 1-2 партиции из всех (Subplans Removed)'
EXPLAIN (ANALYZE, COSTS OFF, SUMMARY ON)
SELECT count(*) FROM orders WHERE created_at >= now() - interval '7 days';

\echo ''
\echo '=== 4. Поиск по id: id не ключ партиционирования, поэтому запрос идёт во ВСЕ партиции (scatter/gather)'
EXPLAIN (COSTS OFF)
SELECT * FROM orders WHERE id = 12345;
