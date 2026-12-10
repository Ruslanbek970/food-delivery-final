\timing on
\echo '=== Добавляем 300 000 исторических заказов за последние 11 месяцев'
INSERT INTO orders (created_at, customer, items, total, address, status, courier, updated_at)
SELECT g.ts,
       'customer_' || g.c,
       jsonb_build_array(jsonb_build_object('dish', m.dish, 'qty', g.q, 'price', m.price)),
       g.q * m.price,
       'Almaty',
       'DELIVERED',
       'Arman',
       g.ts
FROM (
    SELECT now() - random() * interval '330 days' AS ts,
           1 + floor(random() * 5000)::int        AS c,
           1 + floor(random() * 3)::int           AS q,
           floor(random() * 5)::int               AS k
    FROM generate_series(1, 300000)
) g
JOIN (SELECT dish, price, (row_number() OVER (ORDER BY dish) - 1)::int AS k FROM menu) m USING (k);
ANALYZE orders;
\echo '=== Как строки разошлись по партициям (по месяцам)'
SELECT tableoid::regclass AS partition, count(*) FROM orders GROUP BY 1 ORDER BY 1;
