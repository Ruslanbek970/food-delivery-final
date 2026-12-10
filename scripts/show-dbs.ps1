Write-Host "`n===== orders_db (Order Service, leader) =====" -ForegroundColor Cyan
docker exec orders-db psql -U postgres -d orders_db -c "SELECT id, customer, items, total, status, courier, note FROM orders ORDER BY id DESC LIMIT 15;" -c "SELECT tableoid::regclass AS partition, count(*) FROM orders GROUP BY 1 ORDER BY 1;"
Write-Host "===== orders_db (replica) =====" -ForegroundColor Cyan
docker exec orders-db-replica psql -U postgres -d orders_db -c "SELECT pg_is_in_recovery() AS is_replica, pg_last_wal_replay_lsn() AS replayed_lsn, count(*) AS orders FROM orders;"
Write-Host "===== payments_db (Payment Service) =====" -ForegroundColor Blue
docker exec payments-db psql -U postgres -d payments_db -c "SELECT customer, balance FROM wallets ORDER BY customer;" -c "SELECT order_id, customer, amount, status, reason FROM payments ORDER BY order_id DESC LIMIT 15;"
Write-Host "===== restaurant_db (Restaurant Service) =====" -ForegroundColor Yellow
docker exec restaurant-db psql -U postgres -d restaurant_db -c "SELECT name, stock FROM dishes ORDER BY name;" -c "SELECT order_id, items, status, reason FROM kitchen_tickets ORDER BY order_id DESC LIMIT 15;"
Write-Host "===== delivery_db (Courier Service) =====" -ForegroundColor Green
docker exec delivery-db psql -U postgres -d delivery_db -c "SELECT id, name, status FROM couriers ORDER BY id;" -c "SELECT order_id, courier_id, status, assigned_at, delivered_at FROM deliveries ORDER BY order_id DESC LIMIT 15;"
Write-Host "===== notifications_db (Notification Service) =====" -ForegroundColor Magenta
docker exec notifications-db psql -U postgres -d notifications_db -c "SELECT order_id, event_type, message FROM notifications ORDER BY id DESC LIMIT 15;"
