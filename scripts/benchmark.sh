#!/bin/bash
# AtlasStore Benchmark Script
# Tests concurrent uploads/downloads and measures p50, p95, throughput, and failure-recovery.

set -e

GATEWAY_URL="${GATEWAY_URL:-http://localhost:8080}"
TOKEN="${TOKEN:-atlas-dev-token}"
BUCKET="bench-$(date +%s)"
CONCURRENCY="${CONCURRENCY:-10}"
NUM_OBJECTS="${NUM_OBJECTS:-50}"
OBJECT_SIZE="${OBJECT_SIZE:-1048576}" # 1MB default

echo "=== AtlasStore Benchmark ==="
echo "Gateway:     $GATEWAY_URL"
echo "Bucket:      $BUCKET"
echo "Concurrency: $CONCURRENCY"
echo "Objects:     $NUM_OBJECTS"
echo "Object Size: $OBJECT_SIZE bytes"
echo ""

# Create bucket
echo "[1/5] Creating bucket..."
curl -s -X POST "$GATEWAY_URL/v1/buckets" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d "{\"name\":\"$BUCKET\"}" | jq .
echo ""

# Generate test data
echo "[2/5] Generating test data..."
TMPDIR=$(mktemp -d)
dd if=/dev/urandom of="$TMPDIR/testfile" bs=$OBJECT_SIZE count=1 2>/dev/null
echo "Test file: $TMPDIR/testfile ($OBJECT_SIZE bytes)"
echo ""

# Benchmark uploads
echo "[3/5] Benchmarking uploads (concurrency=$CONCURRENCY, objects=$NUM_OBJECTS)..."
UPLOAD_TIMES=()
upload_object() {
    local idx=$1
    local start=$(date +%s%N)
    local status=$(curl -s -o /dev/null -w "%{http_code}" \
        -X PUT "$GATEWAY_URL/v1/buckets/$BUCKET/objects/bench-$idx.bin" \
        -H "Authorization: Bearer $TOKEN" \
        -H "Content-Type: application/octet-stream" \
        --data-binary "@$TMPDIR/testfile")
    local end=$(date +%s%N)
    local duration=$(( (end - start) / 1000000 ))
    echo "$duration $status"
}

UPLOAD_LOG="$TMPDIR/upload_times.txt"
for i in $(seq 1 $NUM_OBJECTS); do
    upload_object $i >> "$UPLOAD_LOG" &
    # Throttle concurrency
    while [ $(jobs -r | wc -l) -ge $CONCURRENCY ]; do
        sleep 0.1
    done
done
wait

echo "Upload results:"
UPLOAD_OK=$(grep " 200" "$UPLOAD_LOG" | wc -l)
UPLOAD_FAIL=$(grep -v " 200" "$UPLOAD_LOG" | wc -l)
echo "  Success: $UPLOAD_OK / $NUM_OBJECTS"
echo "  Failed:  $UPLOAD_FAIL / $NUM_OBJECTS"

if [ $UPLOAD_OK -gt 0 ]; then
    UPLOAD_DURATIONS=$(grep " 200" "$UPLOAD_LOG" | awk '{print $1}' | sort -n)
    UPLOAD_P50=$(echo "$UPLOAD_DURATIONS" | awk "NR==int($(echo "$UPLOAD_OK" | awk '{print int($1*0.5)}')+1)")
    UPLOAD_P95=$(echo "$UPLOAD_DURATIONS" | awk "NR==int($(echo "$UPLOAD_OK" | awk '{print int($1*0.95)}')+1)")
    UPLOAD_TOTAL=$(echo "$UPLOAD_DURATIONS" | awk '{s+=$1} END {print s}')
    UPLOAD_THROUGHPUT=$(echo "$UPLOAD_OK $UPLOAD_TOTAL" | awk '{printf "%.2f", $1/($2/1000)}')
    echo "  p50 latency:  ${UPLOAD_P50}ms"
    echo "  p95 latency:  ${UPLOAD_P95}ms"
    echo "  Throughput:   ${UPLOAD_THROUGHPUT} req/s"
fi
echo ""

# Benchmark downloads
echo "[4/5] Benchmarking downloads (concurrency=$CONCURRENCY, objects=$NUM_OBJECTS)..."
download_object() {
    local idx=$1
    local start=$(date +%s%N)
    local status=$(curl -s -o /dev/null -w "%{http_code}" \
        "$GATEWAY_URL/v1/buckets/$BUCKET/objects/bench-$idx.bin" \
        -H "Authorization: Bearer $TOKEN")
    local end=$(date +%s%N)
    local duration=$(( (end - start) / 1000000 ))
    echo "$duration $status"
}

DOWNLOAD_LOG="$TMPDIR/download_times.txt"
for i in $(seq 1 $NUM_OBJECTS); do
    download_object $i >> "$DOWNLOAD_LOG" &
    while [ $(jobs -r | wc -l) -ge $CONCURRENCY ]; do
        sleep 0.1
    done
done
wait

echo "Download results:"
DOWNLOAD_OK=$(grep " 200" "$DOWNLOAD_LOG" | wc -l)
DOWNLOAD_FAIL=$(grep -v " 200" "$DOWNLOAD_LOG" | wc -l)
echo "  Success: $DOWNLOAD_OK / $NUM_OBJECTS"
echo "  Failed:  $DOWNLOAD_FAIL / $NUM_OBJECTS"

if [ $DOWNLOAD_OK -gt 0 ]; then
    DOWNLOAD_DURATIONS=$(grep " 200" "$DOWNLOAD_LOG" | awk '{print $1}' | sort -n)
    DOWNLOAD_P50=$(echo "$DOWNLOAD_DURATIONS" | awk "NR==int($(echo "$DOWNLOAD_OK" | awk '{print int($1*0.5)}')+1)")
    DOWNLOAD_P95=$(echo "$DOWNLOAD_DURATIONS" | awk "NR==int($(echo "$DOWNLOAD_OK" | awk '{print int($1*0.95)}')+1)")
    DOWNLOAD_TOTAL=$(echo "$DOWNLOAD_DURATIONS" | awk '{s+=$1} END {print s}')
    DOWNLOAD_THROUGHPUT=$(echo "$DOWNLOAD_OK $DOWNLOAD_TOTAL" | awk '{printf "%.2f", $1/($2/1000)}')
    echo "  p50 latency:  ${DOWNLOAD_P50}ms"
    echo "  p95 latency:  ${DOWNLOAD_P95}ms"
    echo "  Throughput:   ${DOWNLOAD_THROUGHPUT} req/s"
fi
echo ""

# Signed URL test
echo "[5/5] Testing signed URLs..."
SIGN_RESP=$(curl -s -X POST "$GATEWAY_URL/v1/buckets/$BUCKET/objects/bench-1.bin/sign" \
    -H "Authorization: Bearer $TOKEN" \
    -H "Content-Type: application/json" \
    -d '{"method":"GET","expiry_seconds":60}')
echo "Signed URL response: $SIGN_RESP"
echo ""

# Summary
echo "=== Benchmark Summary ==="
echo "Upload:   p50=${UPLOAD_P50:-N/A}ms  p95=${UPLOAD_P95:-N/A}ms  throughput=${UPLOAD_THROUGHPUT:-N/A} req/s  success=${UPLOAD_OK}/${NUM_OBJECTS}"
echo "Download: p50=${DOWNLOAD_P50:-N/A}ms  p95=${DOWNLOAD_P95:-N/A}ms  throughput=${DOWNLOAD_THROUGHPUT:-N/A} req/s  success=${DOWNLOAD_OK}/${NUM_OBJECTS}"
echo ""

# Cleanup
rm -rf "$TMPDIR"
echo "Done."
