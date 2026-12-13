# frozen_string_literal: true

# BEAT v2 Ruby bench: SDK vs raw hand-written v2 frame client, same
# run, 10 workloads (seqGET seqSET seqINCR mixed pipe10 pipe100
# batch100 concurrent pool pubsub). Raw collects values like a real
# client. Mock in a forked child (GVL). No v2 server on origin/main
# yet: measures client codec + loopback, NOT the real Zig server.
# Real server: BEAT_V2_ADDR=host:port.
#
#   ruby -Ilib bench/bench_v2.rb [ops_per_workload]

require_relative "../lib/beat/v2"
require "socket"

OPS = (ARGV[0] || 20_000).to_i
VAL = "x" * 16

class BenchMockV2
  attr_reader :port

  def initialize
    @store = {}
    @counters = Hash.new(0)
    @subs = Hash.new { |h, k| h[k] = [] }
    @seq = Hash.new(0)
    @lock = Mutex.new
    @srv = TCPServer.new("127.0.0.1", 0)
    @port = @srv.addr[1]
    Thread.new do
      loop do
        s = @srv.accept
        s.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
        Thread.new(s) { |sock| serve(sock) }
      end
    rescue IOError
      nil
    end
  end

  def serve(sock)
    buf = "".b
    loop do
      if buf.bytesize < 8
        chunk = sock.readpartial(65_536)
        return if chunk.nil? || chunk.empty?

        buf += chunk.b
        next
      end
      op, flags, klen, blen = buf.unpack("CCvV")
      total = 8 + blen
      if buf.bytesize < total
        chunk = sock.readpartial(65_536)
        return if chunk.nil? || chunk.empty?

        buf += chunk.b
        next
      end
      body = buf.byteslice(8, blen)
      buf = buf.byteslice(total..) || "".b
      out = handle(sock, op, klen, body)
      sock.write(out) if out && (flags & 0x01).zero?
    end
  rescue EOFError, SystemCallError, IOError
    nil
  end

  def reply(type, body = "".b)
    [type, 0, 0, body.bytesize].pack("CCvV") + body
  end

  def handle(sock, op, klen, body)
    key = body.byteslice(0, klen)
    args = body.byteslice(klen..) || "".b
    case op
    when 0x00
      fixed = [2, 0x3FF, 1024, 1_048_576, 16_777_216, 10_000, 1024,
               16_777_216, 262_144].pack("vVVVVVVVV") +
              [1, 3, 0, 0].pack("CCCC") + [7].pack("Q<") + [86_400_000].pack("V")
      reply(0x00, fixed)
    when 0x02
      v = @lock.synchronize { @store[key] }
      v ? reply(0x01, v) : reply(0x04)
    when 0x03
      @lock.synchronize { @store[key] = args }
      reply(0x00)
    when 0x05
      n = @lock.synchronize { @counters[key] += 1 }
      reply(0x02, [n].pack("q<"))
    when 0x12
      targets, seq = @lock.synchronize do
        @seq[key] += 1
        [@subs[key].dup, @seq[key]]
      end
      push = reply(0x08, [key.bytesize].pack("v") + key + [0].pack("v") +
                   [seq, 7].pack("Q<Q<") + args)
      delivered = 0
      targets.each do |t|
        begin
          t.write(push)
          delivered += 1
        rescue SystemCallError, IOError
          nil
        end
      end
      reply(0x02, [delivered].pack("q<"))
    when 0x13
      @lock.synchronize { @subs[key] << sock }
      reply(0x00)
    when 0x1A
      reply(0x00)
    when 0x17
      slots = "".b
      off = 0
      while off < body.bytesize
        sop, sflags, sklen, sblen = body.byteslice(off, 8).unpack("CCvV")
        out = handle(sock, sop, sklen, body.byteslice(off + 8, sblen))
        slots += out if out && (sflags & 0x01).zero?
        off += 8 + sblen
      end
      reply(0x09, slots)
    else
      reply(0x00)
    end
  end
end

def rss_mb
  File.read("/proc/self/status")[/VmRSS:\s+(\d+)/, 1].to_i / 1024.0
rescue StandardError
  0
end

def measure_once(ops)
  lat = []
  errors = 0
  cpu0 = Process.times
  t0 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  begin
    yield lat
  rescue StandardError => e
    errors += 1
    puts "  ERROR #{e.class}: #{e.message}"
  end
  dt = Process.clock_gettime(Process::CLOCK_MONOTONIC) - t0
  cpu = Process.times
  cpu_s = (cpu.utime + cpu.stime) - (cpu0.utime + cpu0.stime)
  lat.sort!
  { ops_s: ops / dt,
    p50: lat.empty? ? 0 : lat[lat.size / 2] * 1e6,
    p99: lat.empty? ? 0 : lat[(lat.size * 0.99).floor] * 1e6,
    cpu_s: cpu_s, rss_mb: rss_mb, errors: errors }
end

def report(name, r)
  puts format("%-28s %9.0f ops/s  p50 %7.1fus p99 %8.1fus  cpu %.2fs rss %.0fMB errors %d",
              name, r[:ops_s], r[:p50], r[:p99], r[:cpu_s], r[:rss_mb],
              r[:errors])
end

# 3 reps alternating order, median; win = sdk > raw.
def pair(name, ops, sdk_fn, raw_fn)
  sdk_res = []
  raw_res = []
  3.times do |rep|
    if rep.even?
      sdk_res << measure_once(ops, &sdk_fn)
      raw_res << measure_once(ops, &raw_fn)
    else
      raw_res << measure_once(ops, &raw_fn)
      sdk_res << measure_once(ops, &sdk_fn)
    end
  end
  s = sdk_res.sort_by { |r| r[:ops_s] }[1]
  r = raw_res.sort_by { |x| x[:ops_s] }[1]
  report("sdk #{name}", s)
  report("raw v2 #{name}", r)
  win = s[:ops_s] > r[:ops_s] && s[:errors].zero?
  puts format("  -> %s %.2fx raw", win ? "WIN" : "LOSS", s[:ops_s] / r[:ops_s])
  win ? 1 : 0
end

def fork_mock
  rd, wr = IO.pipe
  pid = fork do
    rd.close
    m = BenchMockV2.new
    wr.write(m.port.to_s)
    wr.close
    sleep
  end
  wr.close
  port = rd.read.to_i
  rd.close
  at_exit do
    begin
      Process.kill("TERM", pid)
    rescue StandardError
      nil
    end
  end
  port
end

mock_port = fork_mock
addr2 = ENV["BEAT_V2_ADDR"] || "127.0.0.1:#{mock_port}"
host2, port2 = addr2.rpartition(":").values_at(0, 2)
port2 = port2.to_i
puts "BEAT v2 Ruby bench, #{OPS} ops/workload, value 16B, " \
     "server=#{ENV['BEAT_V2_ADDR'] ? addr2 : 'forked mock (loopback)'}, 3 reps alternating, median"

seed = Beat::V2.connect(addr: addr2)
seed.set("bench:k", VAL)
seed.close

# ---- raw client: prebuilt frames, values collected ----
class Raw
  def initialize(host, port)
    @sock = TCPSocket.new(host, port)
    @sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
    @buf = "".b
    @sock.write(Beat::V2::Codec.frame(0x00, "", Beat::V2::Codec.hello_body))
    read_reply
  end

  def write(bytes)
    @sock.write(bytes)
  end

  def read_reply
    loop do
      buf = @buf
      if buf.bytesize >= 8
        type = buf.getbyte(0)
        flags = buf.getbyte(1)
        blen = buf.byteslice(4, 4).unpack1("V")
        id_len = (flags & 0x02) != 0 ? 4 : 0
        total = 8 + id_len + blen
        if buf.bytesize >= total
          body = buf.byteslice(8 + id_len, blen) || "".b
          @buf = buf.byteslice(total..) || "".b
          if (flags & 0x10) != 0
            ext_len = body.unpack1("v")
            body = body.byteslice(ext_len..) || "".b
          end
          return case type
                 when 0x00 then true
                 when 0x01, 0x08 then body
                 when 0x02 then body.unpack1("q<")
                 when 0x03 then body.getbyte(0) == 1
                 when 0x09 then decode_slots(body)
                 end
        end
      end
      @buf += @sock.readpartial(65_536).b
    end
  end

  def decode_slots(body)
    slots = []
    off = 0
    while off < body.bytesize
      type = body.getbyte(off)
      flags = body.getbyte(off + 1)
      blen = body.byteslice(off + 4, 4).unpack1("V")
      id_len = (flags & 0x02) != 0 ? 4 : 0
      sbody = body.byteslice(off + 8 + id_len, blen) || "".b
      if (flags & 0x10) != 0
        ext_len = sbody.unpack1("v")
        sbody = sbody.byteslice(ext_len..) || "".b
      end
      slots << case type
               when 0x00 then true
               when 0x01 then sbody
               when 0x02 then sbody.unpack1("q<")
               when 0x03 then sbody.getbyte(0) == 1
               end
      off += 8 + id_len + blen
    end
    slots
  end

  def close
    @sock.close
  end
end

GET_F = Beat::V2::Codec.frame(0x02, "bench:k")
SET_F = Beat::V2::Codec.frame(0x03, "bench:k", VAL)
INCR_F = Beat::V2::Codec.frame(0x05, "bench:ctr")
PUB_F = Beat::V2::Codec.frame(0x12, "bench:chan", VAL)
SUB_F = Beat::V2::Codec.frame(0x13, "bench:chan")

def sdk_seq(addr, kind)
  lambda do |lat|
    c = Beat::V2.connect(addr: addr)
    OPS.times do |i|
      t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      case kind == 3 ? i % 3 : kind
      when 0 then c.get("bench:k")
      when 1 then c.set("bench:k", VAL)
      else c.incr("bench:ctr")
      end
      lat << Process.clock_gettime(Process::CLOCK_MONOTONIC) - t if (i % 10).zero?
    end
    c.close
  end
end

def raw_seq(host, port, kind)
  lambda do |lat|
    r = Raw.new(host, port)
    OPS.times do |i|
      t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      r.write(case kind == 3 ? i % 3 : kind
              when 0 then GET_F
              when 1 then SET_F
              else INCR_F
              end)
      r.read_reply
      lat << Process.clock_gettime(Process::CLOCK_MONOTONIC) - t if (i % 10).zero?
    end
    r.close
  end
end

def cmds_for(depth)
  Array.new(depth) { |i| i.even? ? [:get, "bench:k"] : [:set, "bench:k", VAL] }
end

def pipe_wire(depth)
  Array.new(depth) { |i| i.even? ? GET_F : SET_F }.join
end

wins = 0
wins += pair("seqGET", OPS, sdk_seq(addr2, 0), raw_seq(host2, port2, 0))
wins += pair("seqSET", OPS, sdk_seq(addr2, 1), raw_seq(host2, port2, 1))
wins += pair("seqINCR", OPS, sdk_seq(addr2, 2), raw_seq(host2, port2, 2))
wins += pair("mixed", OPS, sdk_seq(addr2, 3), raw_seq(host2, port2, 3))

[10, 100].each do |depth|
  wins += pair("pipe#{depth}", OPS,
               lambda { |lat|
                 c = Beat::V2.connect(addr: addr2)
                 cmds = cmds_for(depth)
                 (OPS / depth).times do
                   t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                   c.pipeline(cmds)
                   lat << (Process.clock_gettime(Process::CLOCK_MONOTONIC) - t) / depth
                 end
                 c.close
               },
               lambda { |lat|
                 r = Raw.new(host2, port2)
                 wire = pipe_wire(depth)
                 (OPS / depth).times do
                   t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                   r.write(wire)
                   depth.times { r.read_reply }
                   lat << (Process.clock_gettime(Process::CLOCK_MONOTONIC) - t) / depth
                 end
                 r.close
               })
end

wins += pair("batch100", OPS,
             lambda { |lat|
               c = Beat::V2.connect(addr: addr2)
               (OPS / 100).times do
                 t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                 c.batch do |b|
                   100.times { |i| i.even? ? b.get("bench:k") : b.set("bench:k", VAL) }
                 end
                 lat << (Process.clock_gettime(Process::CLOCK_MONOTONIC) - t) / 100
               end
               c.close
             },
             lambda { |lat|
               r = Raw.new(host2, port2)
               wire = Beat::V2::Codec.frame(0x17, "", pipe_wire(100))
               (OPS / 100).times do
                 t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                 r.write(wire)
                 r.read_reply
                 lat << (Process.clock_gettime(Process::CLOCK_MONOTONIC) - t) / 100
               end
               r.close
             })

wins += pair("concurrent", OPS,
             lambda { |_lat|
               per = OPS / 8
               threads = 8.times.map do
                 Thread.new do
                   c = Beat::V2.connect(addr: addr2)
                   per.times { |i| i.even? ? c.get("bench:k") : c.set("bench:k", VAL) }
                   c.close
                 end
               end
               threads.each(&:join)
             },
             lambda { |_lat|
               per = OPS / 8
               threads = 8.times.map do
                 Thread.new do
                   r = Raw.new(host2, port2)
                   per.times do |i|
                     r.write(i.even? ? GET_F : SET_F)
                     r.read_reply
                   end
                   r.close
                 end
               end
               threads.each(&:join)
             })

wins += pair("pool", OPS,
             lambda { |_lat|
               pool = Beat::V2::Pool.new(size: 8, acquire_timeout: 60.0, addr: addr2)
               per = OPS / 32
               threads = 32.times.map do
                 Thread.new do
                   per.times do |i|
                     pool.with { |c| i.even? ? c.get("bench:k") : c.set("bench:k", VAL) }
                   end
                 end
               end
               threads.each(&:join)
               pool.close
             },
             lambda { |_lat|
               queue = Queue.new
               8.times { queue << Raw.new(host2, port2) }
               per = OPS / 32
               threads = 32.times.map do
                 Thread.new do
                   per.times do |i|
                     r = queue.pop
                     begin
                       r.write(i.even? ? GET_F : SET_F)
                       r.read_reply
                     ensure
                       queue << r
                     end
                   end
                 end
               end
               threads.each(&:join)
               8.times { queue.pop.close }
             })

wins += pair("pubsub", OPS,
             lambda { |lat|
               sub = Beat::V2.connect(addr: addr2)
               sub.subscribe("bench:chan")
               pub = Beat::V2.connect(addr: addr2)
               reader = Thread.new { OPS.times { sub.next_push(timeout: 30) } }
               OPS.times do |i|
                 t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                 pub.publish("bench:chan", VAL)
                 lat << Process.clock_gettime(Process::CLOCK_MONOTONIC) - t if (i % 10).zero?
               end
               reader.join(30)
               pub.close
               sub.close
             },
             lambda { |lat|
               sub = Raw.new(host2, port2)
               sub.write(SUB_F)
               sub.read_reply
               pub = Raw.new(host2, port2)
               reader = Thread.new { OPS.times { sub.read_reply } }
               OPS.times do |i|
                 t = Process.clock_gettime(Process::CLOCK_MONOTONIC)
                 pub.write(PUB_F)
                 pub.read_reply
                 lat << Process.clock_gettime(Process::CLOCK_MONOTONIC) - t if (i % 10).zero?
               end
               reader.join(30)
               pub.close
               sub.close
             })

puts "WINS #{wins}/10"
