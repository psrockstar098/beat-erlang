# frozen_string_literal: true

require_relative "lib/beat"

Gem::Specification.new do |spec|
  spec.name = "beat"
  spec.version = Beat::VERSION
  spec.summary = "BEAT client SDK for Ruby (zero dependencies)"
  spec.description = "Client for the BEAT line protocol: pooling, " \
                     "pipelining, reconnect with backoff, mTLS via OpenSSL."
  spec.authors = ["Dominic"]
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.0"
  spec.files = ["lib/beat.rb", "README.md"]
  spec.require_paths = ["lib"]
end
