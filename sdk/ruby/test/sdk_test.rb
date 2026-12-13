# frozen_string_literal: true

# Integration tests against the real server + mock-server edge cases.
#
#   BEAT_ADDR=127.0.0.1:5555 ruby -Ilib test/sdk_test.rb
#   BEAT_TLS_ADDR=... BEAT_TLS_CA=... BEAT_TLS_CERT=... BEAT_TLS_KEY=... \
#     BEAT_ADDR=127.0.0.1:5555 ruby -Ilib test/sdk_test.rb
#
# Without BEAT_ADDR only the mock/unit tests run (and say so).

require_relative "../lib/beat"
require "socket"

$pass = 0
$fail = 0
$skip = 0

def check(name)
  yield
  $pass += 1
  puts "ok - #{name}"
rescue StandardError => e
  $fail += 1
  puts "FAIL - #{name}: #{e.class}: #{e.message}"
  puts e.backtrace.first(5).map { |l| "     #{l}" }
end

def skip(name, why)
  $skip += 1
  puts "skip - #{name} (#{why})"
end

def assert(cond, msg = "assertion failed")
  raise msg unless cond
end

def assert_eq(expected, actual, msg = nil)
  raise(msg || "expected #{expected.inspect}, got #{actual.inspect}") unless expected == actual
end

def assert_raises(klass, kind = nil)
  yield
  raise "expected #{klass}, nothing raised"
rescue klass => e
  assert_eq(kind, e.kind) if kind && e.respond_to?(:kind)
  e
end

PREFIX = "rb#{Process.pid}x#{rand(1_000_000)}"
def k(name)
  "#{PREFIX}:#{name}"
end

ADDR = ENV["BEAT_ADDR"]

# ---------------------------------------------------------------- unit/mock
check("validation: tokens and values") do
  assert Beat.valid_token?("a")
  assert Beat.valid_token?("x" * 256)
  assert !Beat.valid_token?("")
  assert !Beat.valid_token?("x" * 257)
  assert !Beat.valid_token?("has space")
  assert !Beat.valid_token?("tab\there")
  assert !Beat.valid_token?("caf\u00e9")
  assert !Beat.valid_token?(nil)
  assert Beat.valid_value?("v" * 4096)
  assert !Beat.valid_value?("v" * 4097)
end

check("error taxonomy helpers") do
  assert_eq :io, Beat.kind(Beat::IOError.new)
  assert Beat.dial_retryable?(Beat::IOError.new)
  assert Beat.dial_retryable?(Beat::TimeoutError.new)
  assert !Beat.dial_retryable?(Beat::TLSError.new)
  assert !Beat.dial_retryable?(Beat::ServerError.new("x"))
  assert !Beat.dial_retryable?(Beat::InvalidTokenError.new)
  assert Beat.kind(StandardError.new).nil?
end

check("batch bytes cached and validated before send") do
  b = Beat::Batch.new.set("a", "1").get("a").incr("n")
  assert_eq "SET a 1\nGET a\nINCR n\n", b.to_bytes
  assert b.to_bytes.equal?(b.to_bytes)
  bad = Beat::Batch.new.set("ok", "1").get("bad key")
  assert_raises(Beat::InvalidTokenError, :invalid_token) { bad.to_bytes }
end

# Mock server: handler lambda receives the accepted socket.
def with_mock(handler)
  server = TCPServer.new("127.0.0.1", 0)
  port = server.addr[1]
  thread = Thread.new do
    sock = server.accept
    begin
      handler.call(sock)
    rescue StandardError
      nil
    ensure
      sock.close rescue nil
    end
  end
  yield port
ensure
  thread&.join(3)
  server&.close rescue nil
end

check("mock: read timeout kills connection, typed :timeout") do
  with_mock(->(sock) {
    sock.gets
    sleep 2 # never reply within client timeout
  }) do |port|
    c = Beat.connect(host: "127.0.0.1", port: port, timeout: 0.3)
    assert_raises(Beat::TimeoutError, :timeout) { c.ping }
    assert c.broken?
    assert_raises(Beat::ClosedError, :closed) { c.ping }
    c.close
  end
end

check("mock: partial pipeline reports results received") do
  with_mock(->(sock) {
    3.times { sock.gets }
    sock.write("+OK\n")
    sock.close
  }) do |port|
    c = Beat.connect(host: "127.0.0.1", port: port, timeout: 2)
    e = assert_raises(Beat::PipelineError) do
      c.pipeline([[:set, "a", "1"], [:get, "a"], [:ping]])
    end
    assert_eq [true], e.results
    assert_eq :io, e.kind
    c.close
  end
end

check("mock: garbage reply is :protocol and kills connection") do
  with_mock(->(sock) {
    sock.gets
    sock.write("?nonsense\n")
    sleep 0.5
  }) do |port|
    c = Beat.connect(host: "127.0.0.1", port: port, timeout: 2)
    assert_raises(Beat::ProtocolError, :protocol) { c.ping }
    assert c.broken?
    c.close
  end
end

check("mock: split reply across packets (4096-byte value)") do
  value = "v" * 4096
  with_mock(->(sock) {
    sock.gets
    sock.write("$#{value[0, 1000]}")
    sleep 0.05
    sock.write("#{value[1000..]}\n")
    sleep 0.2
  }) do |port|
    c = Beat.connect(host: "127.0.0.1", port: port, timeout: 2)
    assert_eq value, c.get("big")
    c.close
  end
end

check("connect to dead port is :io; backoff gives up bounded") do
  server = TCPServer.new("127.0.0.1", 0)
  port = server.addr[1]
  server.close
  assert_raises(Beat::IOError, :io) do
    Beat.connect(host: "127.0.0.1", port: port, timeout: 1)
  end
  started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  assert_raises(Beat::IOError, :io) do
    Beat.connect_with_backoff({ attempts: 3, initial: 0.05, max: 0.1, jitter: 0 },
                              host: "127.0.0.1", port: port, timeout: 1)
  end
  elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
  assert elapsed < 3, "backoff took #{elapsed}s"
end

# ---------------------------------------------------------------- real server
if ADDR.nil? || ADDR.empty?
  skip("real-server integration", "set BEAT_ADDR=host:port")
else
  host, port = ADDR.rpartition(":").values_at(0, 2)
  port = port.to_i
  new_client = ->(**o) { Beat.connect(host: host, port: port, timeout: 5, **o) }

  check("real: ping/set/get/miss/del") do
    c = new_client.call
    assert_eq true, c.ping
    assert_eq true, c.set(k("greeting"), "hello")
    assert_eq "hello", c.get(k("greeting"))
    assert_eq nil, c.get(k("missing"))
    assert_eq true, c.del(k("greeting"))
    assert_eq false, c.del(k("greeting"))
    assert_eq nil, c.get(k("greeting"))
    c.close
    assert_raises(Beat::ClosedError, :closed) { c.ping }
  end

  check("real: counters incr/incr_by/decr + overflow server error") do
    c = new_client.call
    c.del(k("n"))
    assert_eq 1, c.incr(k("n"))
    assert_eq 11, c.incr_by(k("n"), 10)
    assert_eq 8, c.decr(k("n"), 3)
    assert_eq 7, c.decr(k("n"))
    assert_eq 0, c.incr_by(k("n"), -7)
    assert_eq(-5, c.incr_by(k("n"), -5))
    c.del(k("big"))
    assert_eq (2**63) - 1, c.incr_by(k("big"), (2**63) - 1)
    e = assert_raises(Beat::ServerError, :server) { c.incr(k("big")) }
    assert e.server_message.include?("overflow"), e.server_message
    assert_eq true, c.ping # connection still usable after -ERR
    c.del(k("big"))
    c.close
  end

  check("real: sets add/has/del/card/members sorted") do
    c = new_client.call
    c.del(k("tags"))
    assert_eq 0, c.card(k("tags"))
    assert_eq [], c.members(k("tags"))
    assert_eq true, c.add_set(k("tags"), "b")
    assert_eq true, c.add_set(k("tags"), "a")
    assert_eq true, c.add_set(k("tags"), "a")
    assert_eq true, c.has_set(k("tags"), "a")
    assert_eq false, c.has_set(k("tags"), "zz")
    assert_eq 2, c.card(k("tags"))
    assert_eq %w[a b], c.members(k("tags"))
    assert_eq true, c.del_set(k("tags"), "a")
    assert_eq false, c.del_set(k("tags"), "a")
    assert_eq %w[b], c.members(k("tags"))
    c.close
  end

  check("real: expire/ttl semantics") do
    c = new_client.call
    c.del(k("exp"))
    assert_eq(-2, c.ttl(k("exp")))
    assert_eq false, c.expire(k("exp"), 60)
    c.set(k("exp"), "v")
    assert_eq(-1, c.ttl(k("exp")))
    assert_eq true, c.expire(k("exp"), 60)
    ttl = c.ttl(k("exp"))
    assert ttl.positive? && ttl <= 60, "ttl=#{ttl}"
    assert_eq true, c.expire(k("exp"), 0) # deletes immediately
    assert_eq nil, c.get(k("exp"))
    assert_eq(-2, c.ttl(k("exp")))
    c.close
  end

  check("real: 256-byte key, 4096-byte value round trip") do
    c = new_client.call
    key = "K" * 256
    value = "v" * 4096
    c.set(key, value)
    assert_eq value, c.get(key)
    c.del(key)
    c.close
  end

  check("real: invalid tokens fail locally, nothing sent, client usable") do
    c = new_client.call
    assert_raises(Beat::InvalidTokenError, :invalid_token) { c.get("has space") }
    assert_raises(Beat::InvalidTokenError, :invalid_token) { c.set(k("x"), "v" * 4097) }
    assert_raises(Beat::InvalidTokenError, :invalid_token) { c.set("k" * 257, "v") }
    assert_raises(Beat::InvalidTokenError, :invalid_token) { c.expire(k("x"), -1) }
    assert_raises(Beat::InvalidTokenError, :invalid_token) { c.decr(k("x"), -1) }
    assert_eq true, c.ping
    c.close
  end

  check("real: generic command") do
    c = new_client.call
    assert_eq "PONG", c.command("PING")
    assert_eq "OK", c.command("SET", k("gen"), "gv", value: true)
    assert_eq "gv", c.command("GET", k("gen"))
    assert_eq nil, c.command("GET", k("gen-missing"))
    assert_raises(Beat::ServerError, :server) { c.command("NOSUCHVERB", k("x")) }
    c.close
  end

  check("real: pipeline mixed + per-command server error entry") do
    c = new_client.call
    c.del(k("p"))
    results = c.pipeline([
                           [:set, k("p"), "1"],
                           [:get, k("p")],
                           [:incr, k("p-n")],
                           [:ping],
                           [:members, k("p-set")],
                           [:expire, k("p"), 60]
                         ])
    assert_eq [true, "1", 1, true, [], true], results
    c.del(k("p-big"))
    c.incr_by(k("p-big"), (2**63) - 1)
    results = c.pipeline([[:incr, k("p-big")], [:ping]])
    assert results[0].is_a?(Beat::ServerError), results.inspect
    assert_eq true, results[1]
    assert_eq true, c.ping
    # Invalid anywhere: nothing sent.
    c.set(k("p-guard"), "before")
    assert_raises(Beat::InvalidTokenError, :invalid_token) do
      c.pipeline([[:set, k("p-guard"), "after"], [:get, "bad key"]])
    end
    assert_eq "before", c.get(k("p-guard"))
    c.close
  end

  check("real: reusable Batch") do
    c = new_client.call
    c.del(k("batch-n"))
    batch = Beat::Batch.new.set(k("batch"), "x").get(k("batch")).incr(k("batch-n"))
    assert_eq [true, "x", 1], c.pipeline_batch(batch)
    assert_eq [true, "x", 2], c.pipeline_batch(batch)
    c.close
  end

  check("real: pub/sub dedicated subscription") do
    channel = k("news")
    sub = Beat.subscribe(channel, host: host, port: port, timeout: 5)
    c = new_client.call
    receivers = c.publish(channel, "hello")
    assert receivers >= 1, "receivers=#{receivers}"
    got = sub.next_message(timeout: 3)
    assert_eq [channel, "hello"], got
    sub.close
    c.close
  end

  check("real: reconnect redials, never replays") do
    c = new_client.call
    c.set(k("rc"), "1")
    c.close
    c.reconnect({ attempts: 3, initial: 0.05, jitter: 0 })
    assert_eq "1", c.get(k("rc"))
    c.close
  end

  check("real: pool concurrent checkout + exhaustion + discard") do
    pool = Beat::Pool.new(host: host, port: port, size: 4, timeout: 5)
    threads = Array.new(8) do |t|
      Thread.new do
        50.times do |i|
          pool.with { |c| c.set(k("pool#{t}"), "v#{i}") }
        end
      end
    end
    threads.each(&:join)
    pool.with { |c| assert_eq "v49", c.get(k("pool3")) }

    held = Array.new(4) { pool.acquire }
    assert_raises(Beat::PoolExhaustedError, :pool_exhausted) { pool.try_acquire }
    assert_raises(Beat::TimeoutError, :timeout) { pool.acquire(timeout: 0.2) }
    held.each { |c| pool.release(c) }

    broken = pool.acquire
    broken.close
    pool.release(broken) # discarded, not returned to idle
    pool.with { |c| assert_eq true, c.ping }
    pool.close
    assert_raises(Beat::ClosedError, :closed) { pool.acquire }
  end

  check("real: addr: form for connect and pool") do
    c = Beat.connect(addr: ADDR, timeout: 5)
    assert_eq true, c.ping
    c.close
    pool = Beat::Pool.new(addr: ADDR, size: 1, timeout: 5)
    assert_eq true, pool.with { |pc| pc.ping }
    pool.close
  end

  check("real: pool prewarm + ping_on_acquire") do
    pool = Beat::Pool.new(host: host, port: port, size: 2, timeout: 5,
                          prewarm: true, ping_on_acquire: true)
    assert_eq true, pool.with { |c| c.ping }
    pool.close
  end
end

# ---------------------------------------------------------------- mTLS
if ENV["BEAT_TLS_ADDR"]
  check("real: mTLS client + no-cert client cannot run commands") do
    thost, tport = ENV["BEAT_TLS_ADDR"].rpartition(":").values_at(0, 2)
    tls = { ca_file: ENV["BEAT_TLS_CA"], cert_file: ENV["BEAT_TLS_CERT"],
            key_file: ENV["BEAT_TLS_KEY"] }
    c = Beat.connect(host: thost, port: tport.to_i, timeout: 5, tls: tls)
    assert_eq true, c.ping
    c.set(k("tls"), "secret")
    assert_eq "secret", c.get(k("tls"))
    c.close

    # No client certificate: failure may land at connect (TLS 1.2) or on
    # first operation (TLS 1.3); either way commands must not run.
    begin
      bad = Beat.connect(host: thost, port: tport.to_i, timeout: 5,
                         tls: { ca_file: ENV["BEAT_TLS_CA"] })
      assert_raises(Beat::Error) { bad.ping }
      bad.close
    rescue Beat::Error
      # failed at connect: also correct
    end
  end
else
  skip("mTLS", "set BEAT_TLS_ADDR/CA/CERT/KEY")
end

puts "\n#{$pass} passed, #{$fail} failed, #{$skip} skipped"
exit($fail.zero? ? 0 : 1)
