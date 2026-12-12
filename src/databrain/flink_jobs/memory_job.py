"""
Flink 대화 기억 경로 (해마 입구): Dativus 대화 턴 → 기억할 가치 판단 → memory.episodes (ADR-0007).

상태: 뼈대. 판단 로직(databrain.memory.route)은 단위 테스트가 있고, Flink 실행은 아직 검증 전.

    flink run -py src/databrain/flink_jobs/memory_job.py --pyFiles src [접두어] [casual 비율]

  dativus.episodes ── route() ── core: 항상 통과
                              └─ casual: 혼합 샘플링 (비율은 인자로 고정, 다음 단계에서 control.rates 브로드캐스트)
                     → memory.episodes (JSON) → ClickHouse memory_episodes

접두어 "replay."를 주면 수면 재생 토픽(replay.dativus.episodes → replay.memory.episodes)을 처리한다.
"""
from __future__ import annotations

import json

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (KafkaOffsetsInitializer, KafkaRecordSerializationSchema,
                                                 KafkaSink, KafkaSource)

from databrain.memory.route import route

BOOTSTRAP = "kafka:9092"


def to_rows(raw: str, rate: float):
    try:
        rec = route(raw, rate)
    except Exception as e:                       # 형식이 깨진 메시지 하나 때문에 작업이 멈추지 않게
        print(f"[memory_job] 건너뜀: {e}")
        return []
    return [json.dumps(rec, ensure_ascii=False)] if rec else []


if __name__ == "__main__":
    import sys
    prefix = sys.argv[1] if len(sys.argv) > 1 else ""
    rate = float(sys.argv[2]) if len(sys.argv) > 2 else 1.0
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)
    src = (KafkaSource.builder().set_bootstrap_servers(BOOTSTRAP).set_topics(f"{prefix}dativus.episodes")
           .set_group_id(f"flink-memory{'-' + prefix.rstrip('.') if prefix else ''}")
           .set_starting_offsets(KafkaOffsetsInitializer.earliest())
           .set_value_only_deserializer(SimpleStringSchema()).build())
    sink = (KafkaSink.builder().set_bootstrap_servers(BOOTSTRAP)
            .set_record_serializer(KafkaRecordSerializationSchema.builder().set_topic(f"{prefix}memory.episodes")
                                   .set_value_serialization_schema(SimpleStringSchema()).build()).build())
    (env.from_source(src, WatermarkStrategy.no_watermarks(), "episodes")
     .flat_map(lambda raw: to_rows(raw, rate), output_type=Types.STRING())
     .sink_to(sink))
    env.execute("databrain-memory")
