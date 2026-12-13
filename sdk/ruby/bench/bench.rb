# frozen_string_literal: true

# Raw Ruby socket vs BEAT Ruby SDK, same server, same workloads.
#
# Raw is competent hand-written Ruby: TCPSocket + TCP_NODELAY, prebuilt
# frozen lines for repeated commands, `gets` + first-byte check / slice
# parse for values. It is not a strawman and it is not modified to lose.
#
# Single-connection workloads use paired interleaved bursts (alternating
# order, median ops/s) so load drift on a shared VM hits both sides.
# Concurrent + ramp sections compare threads-with-own-socket (raw) vs
# Pool checkout (SDK) and per-connection threads at increasing counts.
#
#   BEAT_ADDR=127.0.0.1:5555 ruby -Ilib bench/bench.rb [--quick] [--ramp 10,50,100,250,500]

require_relative "../lib/beat"
require "socket"

ADDR = ENV.fetch("BEAT_ADDR", "127.0.0.1:5555")
HOST = ADDR.rpartition(":")[0]
PORT = ADDR.rpartition(":")[2].to_i
QUICK = ARGV.include?("--quick")
RAMP_ARG = ARGV.find { |a| a.start_with?("--ramp") }
RAMP = if RAMP_ARG
         (RAMP_ARG.split("=", 2)[1] || ARGV[ARGV.index(RAMP_ARG) + 1]).split(",").map(&:to_i)
       else
         QUICK ? [10, 50, 100] : [10, 50, 100, 250, 500]
       end
ROUNDS = QUICK ? 7 : 9
BURST = QUICK ? 400 : 600
PREFIX = "benchrb#{Process.pid}"

def now
  Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

def median(xs)
  s = xs.sort
  s[s.length / 2]
end

def percentile(sorted, p)
  return 0.0 if sorted.empty?

  sorted[[(p * sorted.length).ceil - 1, 0].max]
end

def rss_mb
  File.read("/proc/self/status")[/VmRSS:\s+(\d+) kB/, 1].to_i / 1024.0
rescue StandardError
  0.0
end

# ---------------------------------------------------------------- raw client
class Raw
  def initialize
    @sock = TCPSocket.new(HOST, PORT)
    @sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
  end

  def close
    @sock.close
  end

  # Prebuilt-line op, status reply (+OK/+PONG). Returns true.
  def status(line)
    @sock.write(line)
    reply = @sock.gets
    raise "raw: bad reply #{reply.inspect}" unless reply&.start_with?("+")

    true
  end

  def get(line)
    @sock.write(line)
    reply = @sock.gets
    raise "raw: bad reply" unless reply&.start_with?("$")

    reply == "$-1\n" ? nil : reply[1...-1]
  end

  def int(line)
    @sock.write(line)
    reply = @sock.gets
    raise "raw: bad reply #{reply.inspect}" unless reply&.start_with?(":")

    reply[1...-1].to_i
  end

  def bool(line)
    int(line) != 0
  end

  # One write, n replies read with gets, first-byte check each.
  def pipeline(bytes, n)
    @sock.write(bytes)
    n.times do
      reply = @sock.gets
      raise "raw pipeline: bad reply #{reply.inspect}" if reply.nil? || reply.start_with?("-")
    end
    true
  end
end

# ---------------------------------------------------------------- workloads
# Repeated-command workloads use the same key: raw sends a prebuilt line,
# SDK hits its prepared-line cache. Distinct-key workloads build the line
# per op on both sides.
def build_workloads(sdk, raw)
  k = ->(name) { "#{PREFIX}:#{name}" }
  sdk.set(k.call("hit"), "value")
  sdk.del(k.call("counter"))
  sdk.add_set(k.call("set"), "member")
  sdk.del(k.call("addset"))

  ping_line = "PING\n".freeze
  get_hit_line = "GET #{k.call('hit')}\n".freeze
  get_miss_line = "GET #{k.call('missing')}\n".freeze
  set_line = "SET #{k.call('setk')} value\n".freeze
  incr_line = "INCR #{k.call('counter')}\n".freeze
  hasset_line = "HASSET #{k.call('set')} member\n".freeze
  mix_set_line = "SET #{k.call('mix')} v\n".freeze
  mix_get_line = "GET #{k.call('mix')}\n".freeze
  mix_incr_line = "INCR #{k.call('mix-n')}\n".freeze

  pipe10_batch = Beat::Batch.new
  10.times { pipe10_batch.set(k.call("pipe"), "v") }
  pipe10_bytes = pipe10_batch.to_bytes
  pipe100_batch = Beat::Batch.new
  100.times { pipe100_batch.set(k.call("pipe"), "v") }
  pipe100_bytes = pipe100_batch.to_bytes
  pipe_mixed_batch = Beat::Batch.new
  25.times do
    pipe_mixed_batch.set(k.call("pm"), "v").get(k.call("pm"))
                    .incr(k.call("pm-n")).has_set(k.call("set"), "member")
  end
  pipe_mixed_bytes = pipe_mixed_batch.to_bytes

  [
    ["PING", 1, ->(_i) { sdk.ping }, ->(_i) { raw.status(ping_line) }],
    ["GET hit", 1, ->(_i) { sdk.get(k.call("hit")) }, ->(_i) { raw.get(get_hit_line) }],
    ["GET miss", 1, ->(_i) { sdk.get(k.call("missing")) }, ->(_i) { raw.get(get_miss_line) }],
    ["SET", 1, ->(_i) { sdk.set(k.call("setk"), "value") }, ->(_i) { raw.status(set_line) }],
    ["DEL distinct", 1,
     ->(i) { sdk.del("#{PREFIX}:del#{i}") },
     ->(i) { raw.bool("DEL #{PREFIX}:del#{i}\n") }],
    ["INCR same key", 1, ->(_i) { sdk.incr(k.call("counter")) }, ->(_i) { raw.int(incr_line) }],
    ["INCR distinct", 1,
     ->(i) { sdk.incr("#{PREFIX}:incr#{i}") },
     ->(i) { raw.int("INCR #{PREFIX}:incr#{i}\n") }],
    ["ADDSET distinct member", 1,
     ->(i) { sdk.add_set(k.call("addset"), "m#{i}") },
     ->(i) { raw.status("ADDSET #{k.call('addset')} m#{i}\n") }],
    ["HASSET", 1, ->(_i) { sdk.has_set(k.call("set"), "member") }, ->(_i) { raw.bool(hasset_line) }],
    ["mixed (set/get/incr/hasset)", 4,
     lambda { |_i|
       sdk.set(k.call("mix"), "v")
       sdk.get(k.call("mix"))
       sdk.incr(k.call("mix-n"))
       sdk.has_set(k.call("set"), "member")
     },
     lambda { |_i|
       raw.status(mix_set_line)
       raw.get(mix_get_line)
       raw.int(mix_incr_line)
       raw.bool(hasset_line)
     }],
    ["pipeline depth 10", 10,
     ->(_i) { sdk.pipeline_batch(pipe10_batch) },
     ->(_i) { raw.pipeline(pipe10_bytes, 10) }],
    ["pipeline depth 100", 100,
     ->(_i) { sdk.pipeline_batch(pipe100_batch) },
     ->(_i) { raw.pipeline(pipe100_bytes, 100) }],
    ["pipeline mixed 100", 100,
     ->(_i) { sdk.pipeline_batch(pipe_mixed_batch) },
     ->(_i) { raw.pipeline(pipe_mixed_bytes, 100) }]
  ]
end

def burst(fn, calls, ops_per_call)
  GC.start
  started = now
  calls.times { |i| fn.call(i) }
  elapsed = now - started
  (calls * ops_per_call) / elapsed
end

puts "BEAT Ruby bench vs raw Ruby socket — server #{ADDR}, ruby #{RUBY_VERSION}"
puts "paired bursts: #{ROUNDS} rounds, alternating order, median ops/s"
puts "load: #{File.read('/proc/loadavg').split[0, 3].join(' ') rescue '?'}"
puts
puts format("%-30s %12s %12s %10s", "workload", "raw ops/s", "sdk ops/s", "sdk vs raw")

sdk = Beat.connect(host: HOST, port: PORT, timeout: 10)
raw = Raw.new
workloads = build_workloads(sdk, raw)

results = {}
workloads.each do |name, ops_per_call, sdk_fn, raw_fn|
  calls = [BURST / ops_per_call, 50].max
  burst(sdk_fn, [calls / 10, 10].max, ops_per_call)
  burst(raw_fn, [calls / 10, 10].max, ops_per_call)
  raw_rates = []
  sdk_rates = []
  ROUNDS.times do |round|
    if round.even?
      raw_rates << burst(raw_fn, calls, ops_per_call)
      sdk_rates << burst(sdk_fn, calls, ops_per_call)
    else
      sdk_rates << burst(sdk_fn, calls, ops_per_call)
      raw_rates << burst(raw_fn, calls, ops_per_call)
    end
  end
  raw_med = median(raw_rates)
  sdk_med = median(sdk_rates)
  results[name] = [raw_med, sdk_med]
  delta = ((sdk_med - raw_med) / raw_med * 100)
  puts format("%-30s %12.0f %12.0f %+9.1f%%", name, raw_med, sdk_med, delta)
end
sdk.close
raw.close

wins = results.count { |_, (r, s)| s > r }
puts "\nSDK faster on #{wins}/#{results.length} single-connection workloads"

# ---------------------------------------------------------------- concurrent
puts "\nconcurrent mixed (set/get/incr/hasset cycle), total ops fixed per level"
puts format("%-8s %-6s %12s %10s %10s %8s", "threads", "side", "ops/s", "p50 ms", "p99 ms", "errors")

def concurrent_run(threads, total_ops, side)
  per_thread = total_ops / threads
  latencies = Array.new(threads) { [] }
  errors = Array.new(threads, 0)
  pool = nil
  pool = Beat::Pool.new(host: HOST, port: PORT, size: threads, timeout: 10) if side == :sdk
  workers = Array.new(threads) do |t|
    Thread.new do
      key = "#{PREFIX}:conc#{t}"
      set_line = "SET #{key} v\n".freeze
      get_line = "GET #{key}\n".freeze
      incr_line = "INCR #{key}-n\n".freeze
      hasset_line = "HASSET #{PREFIX}:set member\n".freeze
      raw = Raw.new if side == :raw
      per_thread.times do |i|
        started = now
        begin
          case i % 4
          when 0 then side == :sdk ? pool.with { |c| c.set(key, "v") } : raw.status(set_line)
          when 1 then side == :sdk ? pool.with { |c| c.get(key) } : raw.get(get_line)
          when 2 then side == :sdk ? pool.with { |c| c.incr("#{key}-n") } : raw.int(incr_line)
          when 3 then side == :sdk ? pool.with { |c| c.has_set("#{PREFIX}:set", "member") } : raw.bool(hasset_line)
          end
        rescue StandardError
          errors[t] += 1
        end
        latencies[t] << (now - started) * 1000
      end
      raw&.close
    end
  end
  started = now
  workers.each(&:join)
  elapsed = now - started
  pool&.close
  all = latencies.flatten.sort
  [total_ops / elapsed, percentile(all, 0.50), percentile(all, 0.99), errors.sum]
end

[10, 50, 100].each do |threads|
  total = QUICK ? 4000 : 12_000
  %i[raw sdk].each do |side|
    ops, p50, p99, errs = concurrent_run(threads, total, side)
    puts format("%-8d %-6s %12.0f %10.2f %10.2f %8d", threads, side, ops, p50, p99, errs)
  end
end

# ---------------------------------------------------------------- ramp
puts "\nramp: N connections (one thread each), 20 mixed ops per connection"
puts format("%-8s %-6s %8s %8s %12s %10s %10s %10s",
            "conns", "side", "held", "errors", "ops/s", "p50 ms", "p99 ms", "rss MB")

def ramp_run(conns, ops_per_conn, side)
  latencies = Array.new(conns) { [] }
  errors = Array.new(conns, 0)
  held = Array.new(conns, false)
  ready = Queue.new
  go = Queue.new
  workers = Array.new(conns) do |t|
    Thread.new do
      client = nil
      raw = nil
      begin
        if side == :sdk
          client = Beat.connect(host: HOST, port: PORT, timeout: 15)
        else
          raw = Raw.new
        end
        held[t] = true
      rescue StandardError
        errors[t] += 1
      end
      ready << true
      go.pop
      if held[t]
        key = "#{PREFIX}:ramp#{t}"
        set_line = "SET #{key} v\n".freeze
        get_line = "GET #{key}\n".freeze
        incr_line = "INCR #{key}-n\n".freeze
        ops_per_conn.times do |i|
          started = now
          begin
            case i % 3
            when 0 then side == :sdk ? client.set(key, "v") : raw.status(set_line)
            when 1 then side == :sdk ? client.get(key) : raw.get(get_line)
            when 2 then side == :sdk ? client.incr("#{key}-n") : raw.int(incr_line)
            end
          rescue StandardError
            errors[t] += 1
          end
          latencies[t] << (now - started) * 1000
        end
      end
      client&.close
      raw&.close
    end
  end
  conns.times { ready.pop }
  started = now
  conns.times { go << true }
  workers.each(&:join)
  elapsed = now - started
  all = latencies.flatten.sort
  total_ops = conns * ops_per_conn
  [held.count(true), errors.sum, total_ops / elapsed,
   percentile(all, 0.50), percentile(all, 0.99), rss_mb]
end

RAMP.each do |conns|
  %i[raw sdk].each do |side|
    held, errs, ops, p50, p99, rss = ramp_run(conns, 20, side)
    puts format("%-8d %-6s %8d %8d %12.0f %10.2f %10.2f %10.1f",
                conns, side, held, errs, ops, p50, p99, rss)
  end
end

puts "\nload after: #{File.read('/proc/loadavg').split[0, 3].join(' ') rescue '?'}"
