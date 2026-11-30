-- exam_b1.sql : CA et nb de commandes par minute avec 3 watermarks (5 s, 30 s, 60 s)
-- emis_a = heure à laquelle Flink émet la ligne (même horloge que les ts du générateur)
CREATE TABLE commandes_wm30 (
  order_id BIGINT, customer_id STRING, product STRING, amount DOUBLE, country STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
) WITH ('connector' = 'kafka', 'topic' = 'commandes', 'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092',
  'properties.group.id' = 'flink-wm30', 'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true');

CREATE TABLE commandes_wm60 (
  order_id BIGINT, customer_id STRING, product STRING, amount DOUBLE, country STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '60' SECOND
) WITH ('connector' = 'kafka', 'topic' = 'commandes', 'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092',
  'properties.group.id' = 'flink-wm60', 'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true');

CREATE TABLE sortie_wm5  (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm5',  'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092', 'format' = 'json');
CREATE TABLE sortie_wm30 (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm30', 'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092', 'format' = 'json');
CREATE TABLE sortie_wm60 (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm60', 'properties.bootstrap.servers' = 'localhost:19092,localhost:29092,localhost:39092', 'format' = 'json');

INSERT INTO sortie_wm5
SELECT window_start, window_end, COUNT(*), ROUND(SUM(amount), 2), LOCALTIMESTAMP
FROM TABLE(TUMBLE(TABLE commandes, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
WHERE amount > 0 GROUP BY window_start, window_end;

INSERT INTO sortie_wm30
SELECT window_start, window_end, COUNT(*), ROUND(SUM(amount), 2), LOCALTIMESTAMP
FROM TABLE(TUMBLE(TABLE commandes_wm30, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
WHERE amount > 0 GROUP BY window_start, window_end;

INSERT INTO sortie_wm60
SELECT window_start, window_end, COUNT(*), ROUND(SUM(amount), 2), LOCALTIMESTAMP
FROM TABLE(TUMBLE(TABLE commandes_wm60, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
WHERE amount > 0 GROUP BY window_start, window_end;
