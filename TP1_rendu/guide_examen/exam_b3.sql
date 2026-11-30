-- exam_b3.sql : clients avec plus de 3 commandes dans la même minute -> topic alertes_exam
CREATE TABLE sortie_alertes (
  customer_id STRING, w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, motif STRING
) WITH ('connector' = 'kafka', 'topic' = 'alertes_exam', 'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092', 'format' = 'json');

INSERT INTO sortie_alertes
SELECT customer_id, window_start, window_end, COUNT(*), ROUND(SUM(amount), 2), 'plus de 3 commandes en 1 minute'
FROM TABLE(TUMBLE(TABLE commandes, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
WHERE amount > 0
GROUP BY customer_id, window_start, window_end
HAVING COUNT(*) > 3;
