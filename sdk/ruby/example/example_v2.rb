# frozen_string_literal: true

# BEAT v2 example: HELLO, ops, batch, pub/sub, pool.
require_relative "../lib/beat/v2"

addr = ARGV[0] || "127.0.0.1:5555"
c = Beat::V2.connect(addr: addr, fallback_v1: true)
puts "protocol v#{c.protocol_version}"
c.set("greeting", "hello")
puts c.get("greeting")
puts c.incr("visits")
results = c.batch do |b|
  b.set("a", "1")
  b.get("a")
  b.incr("visits")
end
puts "#{results.size} batch results"
c.subscribe("news")
pub = Beat::V2.connect(addr: addr)
pub.publish("news", "hello subscribers")
push = c.next_push(timeout: 5)
puts "push seq=#{push.seq} payload=#{push.payload}"
pub.close
c.close

pool = Beat::V2::Pool.new(size: 8, addr: addr)
puts "pool get: #{pool.with { |conn| conn.get('greeting') }}"
pool.close
