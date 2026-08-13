#!/bin/bash
###############################################################################
# OpenSearch Dashboards: EC2 first-boot bootstrap
# Progress: /var/log/lab-bootstrap.log
# Finished when /home/ec2-user/LAB_READY exists.
###############################################################################
set -x
exec > >(tee -a /var/log/lab-bootstrap.log) 2>&1
echo "=== AE1 bootstrap started: $(date -u) ==="

LAB_DIR=/opt/oslab
mkdir -p "$LAB_DIR"
cd "$LAB_DIR"

# --- 1. Docker -------------------------------------------------------------
dnf install -y docker
systemctl enable --now docker
usermod -aG docker ec2-user 2>/dev/null || true
usermod -aG docker ssm-user  2>/dev/null || true

# docker compose plugin
mkdir -p /usr/local/lib/docker/cli-plugins
curl -SL "https://github.com/docker/compose/releases/latest/download/docker-compose-linux-x86_64" \
     -o /usr/local/lib/docker/cli-plugins/docker-compose
chmod +x /usr/local/lib/docker/cli-plugins/docker-compose

# --- 2. Host tuning for OpenSearch ----------------------------------------
sysctl -w vm.max_map_count=262144
echo "vm.max_map_count=262144" > /etc/sysctl.d/99-opensearch.conf

# --- 3. docker-compose.yml (unchanged from the lab) -----------------------
cat > "$LAB_DIR/docker-compose.yml" <<'YAML'
services:
  opensearch:
    image: opensearchproject/opensearch:${OS_VERSION:-2.13.0}
    container_name: opensearch
    environment:
      - discovery.type=single-node
      - bootstrap.memory_lock=true
      - "OPENSEARCH_JAVA_OPTS=-Xms1g -Xmx1g"
      - DISABLE_INSTALL_DEMO_CONFIG=true
      - DISABLE_SECURITY_PLUGIN=true
    ulimits:
      memlock: { soft: -1, hard: -1 }
      nofile:  { soft: 65536, hard: 65536 }
    volumes:
      - os-data:/usr/share/opensearch/data
    ports:
      - "9200:9200"
    networks: [os-net]
  dashboards:
    image: opensearchproject/opensearch-dashboards:${OS_VERSION:-2.13.0}
    container_name: opensearch-dashboards
    environment:
      - 'OPENSEARCH_HOSTS=["http://opensearch:9200"]'
      - DISABLE_SECURITY_DASHBOARDS_PLUGIN=true
    ports:
      - "5601:5601"
    depends_on: [opensearch]
    networks: [os-net]
volumes:
  os-data:
networks:
  os-net:
YAML

# --- 4. Start the stack ----------------------------------------------------
cd "$LAB_DIR"
docker compose up -d

echo "Waiting for OpenSearch to answer on 9200 ..."
for i in $(seq 1 60); do
  if curl -s http://localhost:9200 >/dev/null 2>&1; then break; fi
  sleep 5
done

# --- 5. Index templates for the AE1 summaries -----------------------------
# Aggregated summaries: no time field needed. year/type/area are keywords.
curl -s -X PUT "http://localhost:9200/_index_template/crossref-summary" \
  -H 'Content-Type: application/json' -d '{
  "index_patterns":["crossref-summary*"],
  "template":{"settings":{"number_of_shards":1,"number_of_replicas":0},
  "mappings":{"properties":{
    "year":{"type":"integer"},"type":{"type":"keyword"},
    "works":{"type":"integer"},"avg_citations":{"type":"float"},
    "avg_references":{"type":"float"},"avg_authors":{"type":"float"}}}}}'

curl -s -X PUT "http://localhost:9200/_index_template/collisions-summary" \
  -H 'Content-Type: application/json' -d '{
  "index_patterns":["collisions-summary*"],
  "template":{"settings":{"number_of_shards":1,"number_of_replicas":0},
  "mappings":{"properties":{
    "year":{"type":"integer"},"area_name":{"type":"keyword"},
    "collisions":{"type":"long"},"avg_victim_age":{"type":"float"}}}}}'

echo "OpenSearch stack up. Load AE1 data with opensearch_loader.py next."
touch /home/ec2-user/LAB_READY
echo "=== AE1 bootstrap finished: $(date -u) ==="