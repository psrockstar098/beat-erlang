ERLC ?= erlc
EBIN = ebin
SRC = $(wildcard src/*.erl)
TEST_SRC = $(wildcard test/*.erl)
APP_SRC = beat_erlang.app.src

.PHONY: all compile test clean

all: compile

compile: $(EBIN)/beat_erlang.app
	$(ERLC) -o $(EBIN) $(SRC)

$(EBIN):
	mkdir -p $(EBIN)

$(EBIN)/beat_erlang.app: $(APP_SRC) | $(EBIN)
	cp $(APP_SRC) $@

## test: compile everything (incl. -ifdef(TEST) blocks and test/)
## and run the eunit suites. Note this overwrites ebin/ with
## test-enabled beams; run `make` afterwards for production beams.
test: $(EBIN)/beat_erlang.app
	$(ERLC) -DTEST -o $(EBIN) $(SRC) $(TEST_SRC)
	erl -noshell -pa $(EBIN) -eval \
	  'case eunit:test([beat_kv, beat_crdt, beat_pubsub, beat_protocol_test, beat_gossip_test], [verbose]) of ok -> halt(0); _ -> halt(1) end.'

clean:
	rm -rf $(EBIN)
