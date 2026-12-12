"""
Flink 대화 기억 경로 (해마 입구): Dativus 대화 턴 → 기억할 가치 판단 → memory.episodes (ADR-0024).

상태: 뼈대. 판단 로직(databrain.memory.route)과 비율 계산은 단위 테스트가 있고, Flink 실행은 아직 검증 전.

    # 낮: 실시간. casual 비율은 control.memory 브로드캐스트로 받는다 (제어기 --memory-capacity)
    flink run -py src/databrain/flink_jobs/memory_job.py --pyFiles src live

    # 밤: 걸러진 casual 턴 되살리기. Kafka 7일 보관본에서 [시작, 끝) 구간을 비율 1.0으로 다시 판단
    flink run -py src/databrain/flink_jobs/memory_job.py --pyFiles src rescue <시작ms> <끝ms>

  dativus.episodes ──┐
                     ├─ route(): core 항상 통과 / casual 혼합 샘플링 → memory.episodes → ClickHouse
  control.memory ────┘ (브로드캐스트, 더 높은 버전만 적용)

되살리기는 같은 (workspace_id, event_id)로 다시 쓰므로 ClickHouse ReplacingMergeTree가 덮어쓴다.
낮에 남긴 턴은 가중치 1.0으로 고쳐지고, 걸러졌던 턴이 새로 들어온다.
반드시 수면 재생(sleep_main) **전에** 돌린다. 이미 통합된 턴이 다시 'new'가 되지 않도록
구간 시작은 지난번 수면 재생이 끝난 시각으로 둔다.
"""
from __future__ import annotations

import json

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (KafkaOffsetResetStrategy, KafkaOffsetsInitializer,
                                                 KafkaRecordSerializationSchema, KafkaSink, KafkaSource)
from pyflink.datastream.functions import BroadcastProcessFunction
from pyflink.datastream.state import MapStateDescriptor

from databrain.memory.route import newer_control, route

BOOTSTRAP = "kafka:9092"
CONTROL = MapStateDescriptor("memory_rate", Types.STRING(), Types.STRING())


def to_rows(raw: str, rate: float):
    try:
        rec = route(raw, rate)
    except Exception as e:                       # 형식이 깨진 메시지 하나 때문에 작업이 멈추지 않게
        print(f"[memory_job] 건너뜀: {e}")
        return []
    return [json.dumps(rec, ensure_ascii=False)] if rec else []


class MemoryFilter(BroadcastProcessFunction):
    def process_element(self, raw, ctx):
        state = ctx.get_broadcast_state(CONTROL)
        cur = json.loads(state.get("current")) if state.contains("current") else {"casual": 1.0}
        yield from to_rows(raw, float(cur["casual"]))

    def process_broadcast_element(self, value, ctx):
        state = ctx.get_broadcast_state(CONTROL)
        cur = state.get("current") if state.contains("current") else None
        nxt = newer_control(cur, value)
        if nxt is not None:
            state.put("current", nxt)


def sink():
    return (KafkaSink.builder().set_bootstrap_servers(BOOTSTRAP)
            .set_record_serializer(KafkaRecordSerializationSchema.builder().set_topic("memory.episodes")
                                   .set_value_serialization_schema(SimpleStringSchema()).build()).build())


def build_live(env):
    src = (KafkaSource.builder().set_bootstrap_servers(BOOTSTRAP).set_topics("dativus.episodes")
           .set_group_id("flink-memory")
           # 다시 제출해도 이어서 읽는다. earliest면 처음부터 다시 읽어 이미 통합한 턴이 ClickHouse에서
           # 'new'로 덮어써지고 밤에 또 통합된다 (2026-12-12 PC 시험에서 발견). 커밋이 없을 때만 처음부터
           .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(KafkaOffsetResetStrategy.EARLIEST))
           .set_value_only_deserializer(SimpleStringSchema())
           .set_property("commit.offsets.on.checkpoint", "true").build())   # 제어기가 밀림을 읽을 수 있게
    ctl = (KafkaSource.builder().set_bootstrap_servers(BOOTSTRAP).set_topics("control.memory")
           .set_group_id("flink-memory-control").set_starting_offsets(KafkaOffsetsInitializer.earliest())
           .set_value_only_deserializer(SimpleStringSchema()).build())
    episodes = env.from_source(src, WatermarkStrategy.no_watermarks(), "episodes")
    control = env.from_source(ctl, WatermarkStrategy.no_watermarks(), "control").broadcast(CONTROL)
    episodes.connect(control).process(MemoryFilter(), output_type=Types.STRING()).sink_to(sink())


def build_rescue(env, start_ms: int, end_ms: int):
    src = (KafkaSource.builder().set_bootstrap_servers(BOOTSTRAP).set_topics("dativus.episodes")
           .set_group_id("flink-memory-rescue")
           .set_starting_offsets(KafkaOffsetsInitializer.timestamp(start_ms))
           .set_bounded(KafkaOffsetsInitializer.timestamp(end_ms))
           .set_value_only_deserializer(SimpleStringSchema()).build())
    (env.from_source(src, WatermarkStrategy.no_watermarks(), "episodes-rescue")
     .flat_map(lambda raw: to_rows(raw, 1.0), output_type=Types.STRING())
     .sink_to(sink()))


if __name__ == "__main__":
    import sys
    mode = sys.argv[1] if len(sys.argv) > 1 else "live"
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)
    if mode == "rescue":
        build_rescue(env, int(sys.argv[2]), int(sys.argv[3]))
        env.execute("databrain-memory-rescue")
    else:
        build_live(env)
        env.execute("databrain-memory")
