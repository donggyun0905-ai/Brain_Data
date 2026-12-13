.PHONY: test sim up-core up-batch down topics prepare replay sleep-memory memory-night activity-day activity-night

test:            ## 단위 테스트 (브로커 불필요)
	python -m pytest -q

sim:             ## 사전 검증 시뮬레이션 재현
	cd sim && python databrain_sim_v2.py 7 && python compare_controllers.py 7 . && python compare_sampling.py 3

up-core:         ## Kafka, Flink, ClickHouse, 제어기, 모니터링
	docker compose --profile core up -d --build

up-batch:        ## + MinIO, Spark, Airflow
	docker compose --profile core --profile batch up -d

down:
	docker compose --profile core --profile batch --profile view --profile tools down

prepare:         ## REES46 CSV → 시간순 Parquet (예: make prepare SRC=data/raw/2019-Nov.csv OUT=data/parquet/2019-11)
	python -m databrain.replayer.prepare $(SRC) $(OUT)

replay:          ## 하루치 재생 (예: make replay DAY=data/parquet/2019-11/day=2019-11-01 SPEED=100)
	docker compose run --rm replayer $(DAY) --speed $(SPEED)

sleep-memory:    ## 대화 기억 수면 재생만 (BRAIN_SERVICE_TOKEN 필요)
	python -m databrain.memory.sleep_main

memory-night:    ## 밤 순서: 걸러진 대화 되살리기(Flink) → 기억 통합 → 하루 활동 요약 (BRAIN_SERVICE_TOKEN 필요)
	W="$$(python -m databrain.memory.sleep_main --print-rescue-window)" && \
	docker compose exec jobmanager flink run -py /opt/databrain/src/databrain/flink_jobs/memory_job.py \
	    --pyFiles /opt/databrain/src rescue $$W && \
	python -m databrain.memory.sleep_main && \
	python -m databrain.activity.night

activity-day:    ## Dati 창·탭 하루 정리 (예: make activity-day DAY=2026-12-13)
	python -m databrain.activity.summary_main $(if $(DAY),--day $(DAY),)

activity-night:  ## 어제·오늘 하루 활동 요약 → Dativus 장기 기억 (BRAIN_SERVICE_TOKEN 필요)
	python -m databrain.activity.night
