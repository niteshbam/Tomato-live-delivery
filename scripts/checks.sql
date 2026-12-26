-- Every query except the last must return no rows.
SELECT order_id FROM assignments WHERE status='ACTIVE' GROUP BY order_id HAVING count(*)>1;
SELECT id FROM riders WHERE active_reservations<0 OR active_reservations>capacity;
SELECT r.id FROM riders r WHERE r.active_reservations <>
  (SELECT count(*) FROM rider_offers o WHERE o.rider_id=r.id AND o.status='PENDING')
+ (SELECT count(*) FROM assignments a WHERE a.rider_id=r.id AND a.status='ACTIVE');
SELECT id FROM rider_offers WHERE status='ACCEPTED' AND responded_at>expires_at;
SELECT order_id FROM payments GROUP BY order_id HAVING count(*)>1;
SELECT id, status, dispatch_status FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED');
-- p95 seconds from READY to the first offer (aim: under 5)
SELECT percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM o.first_offer - e.created_at))
FROM order_events e
JOIN (SELECT order_id, min(created_at) first_offer FROM rider_offers GROUP BY order_id) o USING (order_id)
WHERE e.payload->>'to_status'='READY';
