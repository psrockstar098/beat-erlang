ERLC ?= erlc
ERL  ?= erl
EBIN := ebin
SRC  := src/beat.erl src/beat_pool.erl
TEST := test/beat_tests.erl
BENCH:= bench/beat_bench.erl
SERVER := ../../zig/zig-out/bin/beat-zig
PORT ?= 16555

all: $(EBIN)/beat.beam

$(EBIN)/beat.beam: $(SRC)
	mkdir -p $(EBIN)
	$(ERLC) -Wall -o $(EBIN) $(SRC)

compile-test: all
	$(ERLC) -Wall -o $(EBIN) $(TEST) $(BENCH)

# Real-server integration tests. If BEAT_ADDR is set, use it; else
# start the local Zig server (../../zig/zig-out/bin/beat-zig) on
# $(PORT) with a throwaway data dir.
test: compile-test
	@if [ -n "$$BEAT_ADDR" ]; then \
	  $(ERL) -noshell -pa $(EBIN) -eval 'case eunit:test(beat_tests,[verbose]) of ok -> halt(0); _ -> halt(1) end.'; \
	elif [ -x "$(SERVER)" ]; then \
	  DATA=$$(mktemp -d); \
	  $(SERVER) --port $(PORT) --data-dir $$DATA --no-wal > /tmp/beat-sdk-erlang-server.log 2>&1 & \
	  SRV=$$!; sleep 1; \
	  BEAT_ADDR=127.0.0.1:$(PORT) $(ERL) -noshell -pa $(EBIN) -eval 'case eunit:test(beat_tests,[verbose]) of ok -> halt(0); _ -> halt(1) end.'; \
	  RC=$$?; kill $$SRV 2>/dev/null; rm -rf $$DATA; exit $$RC; \
	else \
	  echo "no BEAT_ADDR and no $(SERVER); build the server or set BEAT_ADDR"; exit 1; \
	fi

bench: compile-test
	$(ERL) -noshell -pa $(EBIN) -s beat_bench main paired

bench-ramp: compile-test
	$(ERL) -noshell -pa $(EBIN) -s beat_bench main ramp

clean:
	rm -rf $(EBIN)

SRC_V2 := src/beat_v2.erl src/beat_v2_pool.erl

compile-v2:
	mkdir -p $(EBIN)
	$(ERLC) -Wall -o $(EBIN) $(SRC) $(SRC_V2) test/beat_v2_tests.erl bench/beat_v2_bench.erl

test-v2: compile-v2
	$(ERL) -noshell -pa $(EBIN) -eval 'case eunit:test(beat_v2_tests,[verbose]) of ok -> halt(0); _ -> halt(1) end.'

bench-v2: compile-v2
	BENCH_OPS=$${BENCH_OPS:-10000} $(ERL) -noshell -pa $(EBIN) -eval 'beat_v2_bench:main().'
