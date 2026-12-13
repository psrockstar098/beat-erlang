# frozen_string_literal: true

#   BEAT_ADDR=127.0.0.1:5555 ruby -Ilib example/example.rb

require_relative "../lib/beat"

addr = ENV.fetch("BEAT_ADDR", "127.0.0.1:5555")
client = Beat.connect(addr: addr, timeout: 5)

client.set("greeting", "hello")
puts client.get("greeting")            # hello
puts client.incr("visits")             # 1, 2, 3... across runs
client.add_set("tags", "ruby")
p client.members("tags")               # ["ruby"]

results = client.pipeline_batch(
  Beat::Batch.new.set("a", "1").get("a").incr("visits")
)
p results                              # [true, "1", 2]

pool = Beat::Pool.new(addr: addr, size: 8)
pool.with { |c| puts c.get("greeting") }
pool.close

client.close
