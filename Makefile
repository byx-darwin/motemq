.DEFAULT_GOAL := check

ROCKSDB_TOOL = --manifest-path tools/import-rocksdb/Cargo.toml --target-dir "$(or $(CARGO_TARGET_DIR),target)"
PYTHON_TESTS = python3 -m unittest discover -v -s tests

.PHONY: deps web build bench-mqtt bench-fanout fmt lint test test-browser test-diagnostic test-trace test-webhooks test-rules test-alarms test-slow-subscribers test-compat test-compat-311 test-mqtt-311 test-mqttx test-emqtt test-mqtt test-auth test-console-auth test-clients test-subscriptions test-retained test-rate-limits test-enhanced-auth test-keep-alive test-assigned-id test-tls test-messages test-qos2 test-shared test-subscription-ids test-user-properties test-request-response test-payload-format test-alias test-websocket test-migration migrate-sqlite migrate-rocksdb test-rocksdb-migration check dev status gen run-server run-broker

deps:
	npm --prefix apps/web ci --ignore-scripts --no-audit --no-fund

gen:
	npm --prefix apps/web run gen

web:
	@test -x apps/web/node_modules/.bin/vite || $(MAKE) deps
	npm --prefix apps/web run build

build: web
	cargo build --locked --workspace

fmt:
	cargo fmt --all -- --check

lint: fmt
	cargo clippy --locked --workspace --all-features --all-targets -- -D warnings

test: build
	cargo test --locked --workspace
	$(PYTHON_TESTS)

test-browser: build
	PYTHONPATH=tests python3 -m unittest -v browser browser_diagnostic

test-diagnostic: build
	PYTHONPATH=tests python3 -m unittest -v test_console_diagnostic
	python3 tests/browser_diagnostic.py -v

test-trace: build
	PYTHONPATH=tests python3 -m unittest -v test_trace
	python3 tests/browser_diagnostic.py -v

test-compat: build
	python3 tests/compat.py -v

test-compat-311: build
	python3 tests/compat.py -v MQTTX311 Emqtt311

test-mqtt-311:
	cargo build --locked -p motemq-broker -p motemqctl
	PYTHONPATH=tests python3 -m unittest -v test_v311

test-mqttx: build
	python3 tests/compat.py -v MQTTX MQTTX311

test-emqtt: build
	python3 tests/compat.py -v Emqtt Emqtt311

.PHONY: check-guides
check-guides:
	python3 -I -B scripts/check_guides.py

check: lint test

dev: build
	python3 scripts/dev.py run

status:
	python3 scripts/dev.py status

run-server: web
	cargo build --locked -p motemq-server
	python3 scripts/dev.py server

run-broker:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 scripts/dev.py broker

test-retained:
	cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
	PYTHONPATH=tests python3 -m unittest -v test_retained test_console_retained

test-subscriptions:
	cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
	PYTHONPATH=tests python3 -m unittest -v test_subscriptions test_console_subscriptions

test-clients:
	cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
	python3 -m unittest discover -v -s tests -p 'test_clients.py'

test-webhooks: build
	PYTHONPATH=tests python3 -m unittest -v test_webhooks
	python3 tests/browser.py -v MultiConsole

test-rules: build
	PYTHONPATH=tests python3 -m unittest -v test_rules
	python3 tests/browser.py -v MultiConsole

test-alarms: build
	PYTHONPATH=tests python3 -m unittest -v test_alarms
	python3 tests/browser.py -v Console

test-slow-subscribers: build
	PYTHONPATH=tests python3 -m unittest -v test_slow_subscribers
	python3 tests/browser.py -v Console

test-rate-limits:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_rate_limits.py'

test-enhanced-auth:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_enhanced_auth.py'

test-keep-alive:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_keep_alive.py'

test-assigned-id:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_assigned_id.py'

test-console-auth:
	cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
	PYTHONPATH=tests python3 -m unittest -v test_console_auth

test-auth:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_auth.py'

test-tls:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_tls.py'

test-messages:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_messages.py'

test-qos2:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_qos2.py'

test-shared:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_shared.py'

test-subscription-ids:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_subscription_ids.py'

test-user-properties:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_user_properties.py'

test-request-response:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_request_response.py'

test-payload-format:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_payload_format.py'

test-alias:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_alias.py'

test-websocket:
	cargo build --locked -p motemq-broker -p motemqctl
	python3 -m unittest discover -v -s tests -p 'test_websocket.py'

bench-fanout:
	cargo build --release --locked -p motemq-broker -p motemqctl
	python3 tests/mqtt_fanout.py $(or $(MQTT_LOAD_ARGS),--workers 64 --messages 1024)

bench-mqtt:
	cargo build --release --locked -p motemq-broker -p motemqctl
	python3 tests/mqtt_load.py $(MQTT_LOAD_ARGS)

test-mqtt:
	cargo build --locked -p motemq-broker -p motemqctl -p motemq-server
	MOTEMQ_LONG_TESTS=1 $(PYTHON_TESTS)

migrate-sqlite:
	cargo run --locked -p mqtt-router --features sqlite-import --bin motemq-import-sqlite

test-migration:
	cargo build --locked -p motemq-broker -p mqtt-router --features mqtt-router/sqlite-import
	python3 tests/upgrade_sqlite.py -v

migrate-rocksdb:
	cargo run --locked $(ROCKSDB_TOOL) --bin motemq-import-rocksdb

test-rocksdb-migration:
	cargo build --locked -p motemq-broker
	cargo build --locked $(ROCKSDB_TOOL) --bin motemq-import-rocksdb --example legacy_fixture
	python3 tests/upgrade_rocksdb.py -v
