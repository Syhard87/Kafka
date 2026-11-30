#!/usr/bin/env bash
# installer_kafka_flink.sh : Kafka 3.9 (3 brokers KRaft) + Flink 1.20, SANS Docker, sous Linux (WSL Ubuntu ou Colab).
#
# Prérequis (une seule fois) :
#   WSL   : sudo apt update && sudo apt install -y openjdk-17-jdk-headless python3-venv curl
#   Colab : !apt-get -qq install -y openjdk-17-jdk-headless
# Usage : bash installer_kafka_flink.sh
#   Relançable : il ne retélécharge pas ce qui est déjà là et redémarre ce qui est arrêté
#   (à relancer après un redémarrage du PC ou une nouvelle session Colab).
#
# Résultat dans ~/exam :
#   kafka/ flink/                 les logiciels
#   broker1..3.properties          config des 3 brokers (clients : localhost:19092, 29092, 39092 ; comme le kit)
#   broker.sh                      ./broker.sh stop 3 | start 3 | status
#   init_local.sql                 table `commandes` (watermark 5 s), comme sql/init.sql du kit
#   exam_b1.sql, exam_b3.sql       jobs des questions B1 et B3
#   python                         Python avec confluent-kafka (pour generator.py)
set -e
EXAM="$HOME/exam"
KAFKA_V=3.9.0
FLINK_V=1.20.1
CONN=flink-sql-connector-kafka-3.3.0-1.20.jar
BOOT="localhost:19092,localhost:29092,localhost:39092"
mkdir -p "$EXAM"/{data,logs}
cd "$EXAM"

# ------------------------------------------------------------------ Java
if [ -d /usr/lib/jvm/java-17-openjdk-amd64 ]; then export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64; fi
if ! command -v java >/dev/null; then
  echo "Java manquant : sudo apt install -y openjdk-17-jdk-headless (Colab : !apt-get -qq install -y openjdk-17-jdk-headless)"
  exit 1
fi

# ------------------------------------------------------------------ téléchargements (officiels)
if [ ! -d kafka ]; then
  echo "Téléchargement de Kafka $KAFKA_V..."
  curl -fsSL -o kafka.tgz "https://archive.apache.org/dist/kafka/$KAFKA_V/kafka_2.13-$KAFKA_V.tgz"
  tar xzf kafka.tgz && mv "kafka_2.13-$KAFKA_V" kafka && rm kafka.tgz
fi
if [ ! -d flink ]; then
  echo "Téléchargement de Flink $FLINK_V..."
  curl -fsSL -o flink.tgz "https://archive.apache.org/dist/flink/flink-$FLINK_V/flink-$FLINK_V-bin-scala_2.12.tgz"
  tar xzf flink.tgz && mv "flink-$FLINK_V" flink && rm flink.tgz
fi
if [ ! -f "flink/lib/$CONN" ]; then
  echo "Téléchargement du connecteur Kafka pour Flink SQL..."
  curl -fsSL -o "flink/lib/$CONN" "https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/$CONN"
fi

# ------------------------------------------------------------------ Python pour le générateur
if [ ! -e python ]; then
  if python3 -m venv venv >/dev/null 2>&1; then
    venv/bin/pip install -q --disable-pip-version-check confluent-kafka && ln -s "$EXAM/venv/bin/python" python
  else
    pip install -q --disable-pip-version-check confluent-kafka && ln -s "$(command -v python3)" python
  fi
fi

# ------------------------------------------------------------------ Kafka : 3 brokers KRaft sur une machine
for i in 1 2 3; do
  cat > "broker$i.properties" <<EOF
process.roles=broker,controller
node.id=$i
controller.quorum.voters=1@localhost:19093,2@localhost:29093,3@localhost:39093
listeners=PLAINTEXT://localhost:${i}9092,CONTROLLER://localhost:${i}9093
advertised.listeners=PLAINTEXT://localhost:${i}9092
listener.security.protocol.map=PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=$EXAM/data/kafka$i
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
transaction.max.timeout.ms=3600000
group.initial.rebalance.delay.ms=0
EOF
done
if [ ! -d data/kafka1 ]; then
  ID=$(kafka/bin/kafka-storage.sh random-uuid)
  for i in 1 2 3; do kafka/bin/kafka-storage.sh format -t "$ID" -c "broker$i.properties" >/dev/null; done
fi

cat > broker.sh <<'EOF'
#!/usr/bin/env bash
# ./broker.sh start N | stop N | status      (N = 1, 2 ou 3)
EXAM="$HOME/exam"
[ -d /usr/lib/jvm/java-17-openjdk-amd64 ] && export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
case "$1" in
  start)
    if pgrep -f "broker$2.properties" >/dev/null; then echo "broker $2 déjà démarré"; exit 0; fi
    mkdir -p "$EXAM/logs/kafka$2"
    LOG_DIR="$EXAM/logs/kafka$2" KAFKA_HEAP_OPTS="-Xmx512m -Xms512m" \
      "$EXAM/kafka/bin/kafka-server-start.sh" -daemon "$EXAM/broker$2.properties"
    echo "broker $2 démarré (localhost:${2}9092)" ;;
  stop)
    pkill -f "broker$2.properties" && echo "broker $2 arrêté" || echo "broker $2 n'était pas démarré" ;;
  status)
    for i in 1 2 3; do
      if pgrep -f "broker$i.properties" >/dev/null; then echo "kafka$i : Up   (localhost:${i}9092)"; else echo "kafka$i : arrêté"; fi
    done ;;
  *) echo "usage : ./broker.sh start N | stop N | status" ;;
esac
EOF
chmod +x broker.sh
for i in 1 2 3; do ./broker.sh start $i >/dev/null; done
echo -n "Attente de Kafka"
for t in $(seq 1 60); do
  kafka/bin/kafka-broker-api-versions.sh --bootstrap-server localhost:19092 >/dev/null 2>&1 && break
  echo -n "."; sleep 2
done
echo " OK"

# ------------------------------------------------------------------ Flink (1 JobManager + 1 TaskManager)
[ -f flink/conf/config.yaml.orig ] || cp flink/conf/config.yaml flink/conf/config.yaml.orig
cat > flink/conf/config.yaml <<EOF
jobmanager.rpc.address: localhost
jobmanager.rpc.port: 6123
jobmanager.bind-host: localhost
jobmanager.memory.process.size: 1024m
taskmanager.bind-host: localhost
taskmanager.host: localhost
taskmanager.numberOfTaskSlots: 8
taskmanager.memory.process.size: 2048m
parallelism.default: 2
state.checkpoints.dir: file://$EXAM/data/flink-checkpoints
state.savepoints.dir: file://$EXAM/data/flink-savepoints
rest.address: localhost
rest.bind-address: 0.0.0.0
rest.port: 8081
EOF
if [ -n "$JAVA_HOME" ]; then echo "env.java.home: $JAVA_HOME" >> flink/conf/config.yaml; fi
if ! curl -s localhost:8081/overview >/dev/null 2>&1; then
  flink/bin/start-cluster.sh >/dev/null
fi
echo -n "Attente de Flink"
for t in $(seq 1 60); do
  curl -s localhost:8081/overview 2>/dev/null | grep -q '"taskmanagers":1' && break
  echo -n "."; sleep 2
done
echo " OK"

# ------------------------------------------------------------------ fichiers SQL (comme le kit, en localhost)
cat > init_local.sql <<EOF
-- init_local.sql : comme sql/init.sql du kit, avec les brokers en localhost
SET 'sql-client.execution.result-mode' = 'tableau';
SET 'execution.checkpointing.interval' = '10s';
CREATE TABLE IF NOT EXISTS commandes (
  order_id BIGINT, customer_id STRING, product STRING, amount DOUBLE, country STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH ('connector' = 'kafka', 'topic' = 'commandes',
  'properties.bootstrap.servers' = '$BOOT',
  'properties.group.id' = 'flink', 'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true');
EOF
cat > exam_b1.sql <<EOF
-- exam_b1.sql : CA et nb de commandes par minute avec 3 watermarks (5 s, 30 s, 60 s)
-- emis_a = heure à laquelle Flink émet la ligne (même horloge que les ts du générateur)
CREATE TABLE commandes_wm30 (
  order_id BIGINT, customer_id STRING, product STRING, amount DOUBLE, country STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '30' SECOND
) WITH ('connector' = 'kafka', 'topic' = 'commandes', 'properties.bootstrap.servers' = '$BOOT',
  'properties.group.id' = 'flink-wm30', 'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true');

CREATE TABLE commandes_wm60 (
  order_id BIGINT, customer_id STRING, product STRING, amount DOUBLE, country STRING, ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '60' SECOND
) WITH ('connector' = 'kafka', 'topic' = 'commandes', 'properties.bootstrap.servers' = '$BOOT',
  'properties.group.id' = 'flink-wm60', 'scan.startup.mode' = 'latest-offset',
  'format' = 'json', 'json.ignore-parse-errors' = 'true');

CREATE TABLE sortie_wm5  (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm5',  'properties.bootstrap.servers' = '$BOOT', 'format' = 'json');
CREATE TABLE sortie_wm30 (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm30', 'properties.bootstrap.servers' = '$BOOT', 'format' = 'json');
CREATE TABLE sortie_wm60 (w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, emis_a TIMESTAMP(3))
WITH ('connector' = 'kafka', 'topic' = 'ca_wm60', 'properties.bootstrap.servers' = '$BOOT', 'format' = 'json');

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
EOF

cat > exam_b3.sql <<EOF
-- exam_b3.sql : clients avec plus de 3 commandes dans la même minute -> topic alertes_exam
CREATE TABLE sortie_alertes (
  customer_id STRING, w_start TIMESTAMP(3), w_end TIMESTAMP(3), nb BIGINT, total DOUBLE, motif STRING
) WITH ('connector' = 'kafka', 'topic' = 'alertes_exam', 'properties.bootstrap.servers' = '$BOOT', 'format' = 'json');

INSERT INTO sortie_alertes
SELECT customer_id, window_start, window_end, COUNT(*), ROUND(SUM(amount), 2), 'plus de 3 commandes en 1 minute'
FROM TABLE(TUMBLE(TABLE commandes, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
WHERE amount > 0
GROUP BY customer_id, window_start, window_end
HAVING COUNT(*) > 3;
EOF

echo
./broker.sh status
echo "Flink    : Up   (interface http://localhost:8081)"
echo "Dossier  : $EXAM  (generator.py du kit doit y être copié)"
