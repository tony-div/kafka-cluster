#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$SCRIPT_DIR"

echo "==========================================="
echo "   Kafka 5-Broker Cluster Demo"
echo "==========================================="
echo ""

echo "Step 1: Starting Cluster..."
echo "--- Stopping existing containers ---"
docker compose down -v 2>/dev/null || true

echo "--- Starting fresh cluster ---"
docker compose up -d

echo "--- Waiting for brokers to be ready (25 sec) ---"
sleep 25

echo "--- Checking cluster status ---"
docker ps --filter "name=kafka" --filter "name=zookeeper" --format "{{.Names}}\t{{.Status}}"

echo ""
echo "Step 2: Creating Topics..."
BROKERS="kafka-broker-1:29092,kafka-broker-2:29093,kafka-broker-3:29094,kafka-broker-4:29095,kafka-broker-5:29096"

echo "Creating 'orders' topic (6 partitions, 2 replication)..."
docker exec kafka-tools kafka-topics --create --topic orders --partitions 6 --replication-factor 2 --bootstrap-server "kafka-broker-1:29092" 2>/dev/null || echo "  (topic may already exist)"

echo "Creating 'payment' topic (4 partitions, 3 replication)..."
docker exec kafka-tools kafka-topics --create --topic payment --partitions 4 --replication-factor 3 --bootstrap-server "kafka-broker-1:29092" 2>/dev/null || echo "  (topic may already exist)"

echo ""
echo "Topics created:"
docker exec kafka-tools kafka-topics --list --bootstrap-server "kafka-broker-1:29092"

echo ""
echo "Step 3: Producing & Consuming SIMULTANEOUSLY..."

echo "--- Deleting old messages (reset offsets to beginning) ---"
docker exec kafka-tools kafka-consumer-groups --bootstrap-server "kafka-broker-1:29092" --group console-consumer-group --reset-offsets-to-earliest --topic orders --execute 2>/dev/null || true
docker exec kafka-tools kafka-consumer-groups --bootstrap-server "kafka-broker-1:29092" --group console-consumer-group --reset-offsets-to-earliest --topic payment --execute 2>/dev/null || true

echo ""
echo "--- Starting CONSUMER in background (reads NEW messages only) ---"
docker exec -d kafka-tools bash -c '
echo "=== CONSUMER STARTED - Waiting for messages ===" 
while true; do 
  kafka-console-consumer --topic orders --bootstrap-server "kafka-broker-1:29092" --timeout-ms 3000 2>/dev/null | while read line; do echo "[orders] Received: $line"; done
  kafka-console-consumer --topic payment --bootstrap-server "kafka-broker-1:29092" --timeout-ms 3000 2>/dev/null | while read line; do echo "[payment] Received: $line"; done
done
' 2>/dev/null

sleep 1

echo "--- Sending 5 batches PRODUCE + CONSUME simultaneously ---"
echo ""
for batch in 1 2 3 4 5; do
  echo ">>> PRODUCING Batch-$batch to orders..."
  echo "Batch-$batch: Order-ORD$batch Product-Item$batch Qty-$((batch*2))" | docker exec -i kafka-tools kafka-console-producer --topic orders --broker-list $BROKERS 2>/dev/null
  
  echo ">>> PRODUCING Batch-$batch to payment..."
  echo "Batch-$batch: Payment-PAY$batch Amount-$((batch*100)) Status-completed" | docker exec -i kafka-tools kafka-console-producer --topic payment --broker-list $BROKERS 2>/dev/null
  
  sleep 0.5
done

sleep 2

echo ""
echo "Step 4: Tracking Partition Assignment..."

echo ""
echo "=== Orders Topic Details ==="
docker exec kafka-tools kafka-topics --describe --topic orders --bootstrap-server "kafka-broker-1:29092"

echo ""
echo "=== Payment Topic Details ==="
docker exec kafka-tools kafka-topics --describe --topic payment --bootstrap-server "kafka-broker-1:29092"

echo ""
echo "=== Message Distribution per Partition ==="
docker exec kafka-tools kafka-run-class kafka.tools.GetOffsetShell --topic orders --time -1 --broker-list "$BROKERS"
docker exec kafka-tools kafka-run-class kafka.tools.GetOffsetShell --topic payment --time -1 --broker-list "$BROKERS"

echo ""
echo "==========================================="
echo "   Demo Complete!"
echo "==========================================="
echo ""
echo "Topics created:"
echo "  - orders: 6 partitions, replication-factor: 2"
echo "  - payment: 4 partitions, replication-factor: 3"
echo ""
echo "Default Partitioner: DefaultPartitioner"
echo "  - With key: hash(key) % partitions"
echo "  - Without key: sticky batching (batches stay in same partition)"