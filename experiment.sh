#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
boot=broker1:9092,broker2:9092,broker3:9092
runner=broker1
bin=/opt/kafka/bin
admin=/clients/admin.properties

cli() { docker compose exec -T "$runner" "$bin/$1" "${@:2}"; }
describe() { cli kafka-topics.sh --bootstrap-server "$boot" --command-config "$admin" --describe --topic orders; }
quorum() { cli kafka-metadata-quorum.sh --bootstrap-server "$boot" --command-config "$admin" describe --status; }
write() {
    printf '%s\n' "$1" | cli kafka-console-producer.sh --bootstrap-server "$boot" \
        --topic orders --producer.config /clients/producer.properties --sync
    printf 'write_ack=%s\n' "$1"
}
consume() {
    cli kafka-console-consumer.sh --bootstrap-server "$boot" --topic orders \
        --consumer.config /clients/analyst.properties --group analytics-demo \
        --consumer-property auto.commit.interval.ms=100 --from-beginning --max-messages "$1" --timeout-ms 15000
}
wait_isr() {
    local expected=$1 report size
    for ((attempt=0; attempt<24; attempt++)); do
        if report=$(describe 2>/dev/null); then
            size=$(awk '/Partition: 0/ {for(i=1;i<=NF;i++) if($i=="Isr:") print split($(i+1),a,",")}' <<< "$report")
            if [[ "$size" == "$expected" ]]; then printf '%s\n' "$report"; return; fi
        fi
        sleep 2
    done
    echo "Expected ISR $expected" >&2
    return 1
}
select_runner() {
    runner=broker1
    if [[ "$1" == 1 ]]; then runner=broker2; fi
}

docker compose up -d
for ((attempt=0; attempt<24; attempt++)); do
    if quorum >/dev/null 2>&1; then break; fi
    sleep 2
done
cli kafka-topics.sh --bootstrap-server "$boot" --command-config "$admin" --create \
    --topic orders --partitions 1 --replication-factor 3 \
    --config min.insync.replicas=2 --config unclean.leader.election.enable=false
bash acl.sh

echo '=== Baseline ==='
baseline=$(wait_isr 3)
printf '%s\n' "$baseline"
write before_failure
echo '=== ACL denied ==='
set +e
denied=$(printf 'forbidden\n' | cli kafka-console-producer.sh --bootstrap-server "$boot" \
    --topic orders --producer.config /clients/analyst.properties \
    --producer-property enable.idempotence=false --sync 2>&1)
set -e
printf '%s\n' "$denied"
grep -q 'TopicAuthorizationException' <<< "$denied"

echo '=== Incident: leader killed ==='
leader=$(awk '/Partition: 0/ {for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}' <<< "$baseline")
[[ "$leader" =~ ^[123]$ ]]
printf 'killed=broker%s\n' "$leader"
docker compose kill -s SIGKILL "broker$leader"
select_runner "$leader"
wait_isr 2
echo 'URP orders:'
cli kafka-topics.sh --bootstrap-server "$boot" --command-config "$admin" --describe --under-replicated-partitions --topic orders
write during_failure
echo 'Read on surviving brokers:'
first=$(consume 2)
printf '%s\n' "$first"
grep -Fx before_failure <<< "$first"
grep -Fx during_failure <<< "$first"
echo 'KRaft quorum:'
quorum
echo 'Disk:'
docker compose exec -T "$runner" df -h /var/lib/kafka/data
echo 'Incident log excerpts:'
docker compose logs --no-color --tail=100 "$runner" | grep -Ei 'elect|shrink|fenc|isr' | tail -n 8 || true

echo '=== Recovery ==='
docker compose start "broker$leader"
wait_isr 3
urp=$(cli kafka-topics.sh --bootstrap-server "$boot" --command-config "$admin" --describe --under-replicated-partitions --topic orders)
[[ -z "$urp" ]]
echo 'URP orders=0'
write after_recovery
echo 'Client produce ack latency (ms):'
cli kafka-producer-perf-test.sh --topic orders --num-records 5 --record-size 20 --throughput 5 \
    --producer.config /clients/producer.properties --producer-props bootstrap.servers="$boot"
echo 'Consumer group lag:'
cli kafka-consumer-groups.sh --bootstrap-server "$boot" --command-config "$admin" --describe --group analytics-demo

if [[ "${ROLLING:-0}" == 1 ]]; then
    echo '=== Rolling upgrade 3.9.1 -> 3.9.2 ==='
    controller=$(quorum | awk '/^LeaderId:/ { print $2 }')
    [[ "$controller" =~ ^[123]$ ]]
    pin=$(cli kafka-features.sh --bootstrap-server "$boot" --command-config "$admin" describe | grep 'Feature: metadata.version')
    echo "$pin"
    for id in $(printf '1\n2\n3\n' | awk -v leader="$controller" '$1 != leader; END {print leader}'); do
        select_runner "$id"
        docker compose stop "broker$id"
        wait_isr 2
        write "rolling_broker${id}_down"
        export "BROKER${id}_VERSION=3.9.2"
        docker compose up -d --no-deps "broker$id"
        wait_isr 3
        docker inspect --format 'upgraded_image={{.Config.Image}}' "$(docker compose ps -q "broker$id")"
        quorum | grep -E '^LeaderId:|^CurrentVoters:'
    done
    after=$(cli kafka-features.sh --bootstrap-server "$boot" --command-config "$admin" describe | grep 'Feature: metadata.version')
    echo "$after"
    [[ $(sed -n 's/.*FinalizedVersionLevel: \([^[:space:]]*\).*/\1/p' <<< "$pin") ==        "$(sed -n 's/.*FinalizedVersionLevel: \([^[:space:]]*\).*/\1/p' <<< "$after")" ]]
    echo 'Read after rolling (includes three writes while nodes were down):'
    replay=$(consume 9)
    for id in 1 2 3; do grep -Fx "rolling_broker${id}_down" <<< "$replay"; done
fi
echo all_checks=passed
