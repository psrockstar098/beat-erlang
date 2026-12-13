# frozen_string_literal: true

# BEAT client SDK for Ruby. Zero dependencies (stdlib socket/openssl only).
#
# One connection per Client; a Client is NOT thread-safe. Concurrency goes
# through Beat::Pool (exclusive checkout). No hidden retries: a failed write
# may or may not have applied. Reconnect is explicit, retries dialing only,
# and never replays an operation.
#
# Protocol: docs/protocol.md. Design parity: docs/sdk.md (C/Go/JS).

require "socket"

module Beat
  VERSION = "0.1.0"
  DEFAULT_PORT = 5555
  TOKEN_MAX = 256
  VALUE_MAX = 4096

  # ---- errors -----------------------------------------------------------
  # Every SDK failure is a Beat::Error with a #kind symbol matching the
  # cross-language taxonomy: :invalid_token, :server, :io, :timeout,
  # :closed, :protocol, :pool_exhausted, :tls.
  class Error < StandardError
    attr_reader :kind

    def initialize(kind, message = nil)
      @kind = kind
      super(message || kind.to_s)
    end
  end

  class InvalidTokenError < Error
    def initialize(message = "invalid token")
      super(:invalid_token, message)
    end
  end

  class ServerError < Error
    attr_reader :server_message

    def initialize(server_message)
      @server_message = server_message
      super(:server, "-ERR #{server_message}")
    end
  end

  class IOError < Error
    def initialize(message = "io error")
      super(:io, message)
    end
  end

  class TimeoutError < Error
    def initialize(message = "timeout")
      super(:timeout, message)
    end
  end

  class ClosedError < Error
    def initialize(message = "client closed")
      super(:closed, message)
    end
  end

  class ProtocolError < Error
    def initialize(message = "protocol error")
      super(:protocol, message)
    end
  end

  class PoolExhaustedError < Error
    def initialize(message = "pool exhausted")
      super(:pool_exhausted, message)
    end
  end

  class TLSError < Error
    def initialize(message = "tls error")
      super(:tls, message)
    end
  end

  # Raised when a pipeline fails part-way. #results holds the values
  # received before the failure (server errors inside a pipeline are
  # returned as ServerError entries, not raised; this is for transport
  # failure, after which the remaining writes may or may not have applied).
  class PipelineError < Error
    attr_reader :results

    def initialize(kind, message, results)
      @results = results
      super(kind, message)
    end
  end

  def self.kind(err)
    err.is_a?(Error) ? err.kind : nil
  end

  # Only dial failures worth retrying. TLS verify, invalid token and
  # server errors stop immediately (parity with Go/C/JS).
  def self.dial_retryable?(err)
    k = kind(err)
    k == :io || k == :timeout
  end

  # ---- validation -------------------------------------------------------
  TOKEN_RE = /\A[!-~]{1,256}\z/
  VALUE_RE = /\A[!-~]{1,4096}\z/

  def self.valid_token?(t)
    t.is_a?(String) && TOKEN_RE.match?(t)
  end

  def self.valid_value?(v)
    v.is_a?(String) && VALUE_RE.match?(v)
  end

  def self.check_token!(t, what = "key")
    return t if t.is_a?(String) && TOKEN_RE.match?(t)

    raise InvalidTokenError, "#{what} must be printable ASCII, 1-256 bytes"
  end

  def self.check_value!(v, what = "value")
    return v if v.is_a?(String) && VALUE_RE.match?(v)

    raise InvalidTokenError, "#{what} must be printable ASCII, 1-4096 bytes"
  end

  def self.check_int!(n, what, min, max)
    return n if n.is_a?(Integer) && n >= min && n <= max

    raise InvalidTokenError, "#{what} must be an integer in #{min}..#{max}"
  end

  # ---- backoff ----------------------------------------------------------
  Backoff = Struct.new(:attempts, :initial, :max, :multiplier, :jitter, keyword_init: true)

  def self.default_backoff
    Backoff.new(attempts: 5, initial: 0.1, max: 5.0, multiplier: 2.0, jitter: 0.25)
  end

  def self.normalize_backoff(b)
    d = default_backoff
    return d if b.nil?
    return b if b.is_a?(Backoff)

    Backoff.new(
      attempts: b[:attempts] || d.attempts,
      initial: b[:initial] || d.initial,
      max: b[:max] || d.max,
      multiplier: b[:multiplier] || d.multiplier,
      jitter: b.key?(:jitter) ? b[:jitter] : d.jitter
    )
  end

  # Retry dialing only. The block must only dial; never replay an operation.
  def self.dial_with_backoff(backoff)
    b = normalize_backoff(backoff)
    delay = b.initial
    attempt = 0
    begin
      attempt += 1
      yield
    rescue Error => e
      raise unless dial_retryable?(e) && attempt < b.attempts

      jittered = delay * (1.0 + (rand * 2.0 - 1.0) * b.jitter)
      sleep(jittered) if jittered.positive?
      delay = [delay * b.multiplier, b.max].min
      retry
    end
  end

  # ---- command construction ---------------------------------------------
  # A command is an Array: [:set, key, value], [:get, key], ...
  # build_line validates and returns the frozen wire line.
  def self.build_line(cmd)
    name = cmd[0]
    case name
    when :ping
      arity!(cmd, 1, "PING")
      "PING\n"
    when :get
      arity!(cmd, 2, "GET")
      check_token!(cmd[1])
      "GET #{cmd[1]}\n".freeze
    when :set
      arity!(cmd, 3, "SET")
      check_token!(cmd[1])
      check_value!(cmd[2])
      "SET #{cmd[1]} #{cmd[2]}\n".freeze
    when :del
      arity!(cmd, 2, "DEL")
      check_token!(cmd[1])
      "DEL #{cmd[1]}\n".freeze
    when :incr
      arity!(cmd, 2, "INCR")
      check_token!(cmd[1])
      "INCR #{cmd[1]}\n".freeze
    when :incr_by, :incrby
      arity!(cmd, 3, "INCRBY")
      check_token!(cmd[1])
      check_int!(cmd[2], "delta", -(2**63), (2**63) - 1)
      "INCRBY #{cmd[1]} #{cmd[2]}\n".freeze
    when :decr
      check_token!(cmd[1])
      if cmd.length == 2
        "DECR #{cmd[1]}\n".freeze
      elsif cmd.length == 3
        check_int!(cmd[2], "delta", 0, (2**63) - 1)
        "DECR #{cmd[1]} #{cmd[2]}\n".freeze
      else
        raise InvalidTokenError, "wrong number of arguments for DECR"
      end
    when :add_set, :addset
      arity!(cmd, 3, "ADDSET")
      check_token!(cmd[1])
      check_token!(cmd[2], "member")
      "ADDSET #{cmd[1]} #{cmd[2]}\n".freeze
    when :has_set, :hasset
      arity!(cmd, 3, "HASSET")
      check_token!(cmd[1])
      check_token!(cmd[2], "member")
      "HASSET #{cmd[1]} #{cmd[2]}\n".freeze
    when :del_set, :delset
      arity!(cmd, 3, "DELSET")
      check_token!(cmd[1])
      check_token!(cmd[2], "member")
      "DELSET #{cmd[1]} #{cmd[2]}\n".freeze
    when :card
      arity!(cmd, 2, "CARD")
      check_token!(cmd[1])
      "CARD #{cmd[1]}\n".freeze
    when :members
      arity!(cmd, 2, "MEMBERS")
      check_token!(cmd[1])
      "MEMBERS #{cmd[1]}\n".freeze
    when :expire
      arity!(cmd, 3, "EXPIRE")
      check_token!(cmd[1])
      check_int!(cmd[2], "seconds", 0, 2_147_483_647)
      "EXPIRE #{cmd[1]} #{cmd[2]}\n".freeze
    when :ttl
      arity!(cmd, 2, "TTL")
      check_token!(cmd[1])
      "TTL #{cmd[1]}\n".freeze
    when :publish
      arity!(cmd, 3, "PUBLISH")
      check_token!(cmd[1], "channel")
      check_value!(cmd[2], "message")
      "PUBLISH #{cmd[1]} #{cmd[2]}\n".freeze
    when :subscribe
      arity!(cmd, 2, "SUBSCRIBE")
      check_token!(cmd[1], "channel")
      "SUBSCRIBE #{cmd[1]}\n".freeze
    else
      raise InvalidTokenError, "unknown command #{name.inspect} (use #command for generic verbs)"
    end
  end

  def self.arity!(cmd, n, verb)
    return if cmd.length == n

    raise InvalidTokenError, "wrong number of arguments for #{verb}"
  end

  EXPECTS = {
    ping: :status, set: :status, add_set: :status, addset: :status,
    get: :bulk,
    del: :bool, has_set: :bool, hasset: :bool, del_set: :bool,
    delset: :bool, expire: :bool,
    incr: :int, incr_by: :int, incrby: :int, decr: :int, card: :int,
    ttl: :int, publish: :int,
    members: :members, subscribe: :status_int
  }.freeze

  # Reusable pipeline builder. The wire bytes are built (and validated)
  # once and cached, so repeating the same batch skips validation/building.
  class Batch
    def initialize
      @cmds = []
      @bytes = nil
      @expects = nil
    end

    def length
      @cmds.length
    end
    alias size length

    def empty?
      @cmds.empty?
    end

    def add(cmd)
      @cmds << cmd
      @bytes = nil
      @expects = nil
      self
    end

    def ping = add([:ping])
    def get(key) = add([:get, key])
    def set(key, value) = add([:set, key, value])
    def del(key) = add([:del, key])
    def incr(key) = add([:incr, key])
    def incr_by(key, delta) = add([:incr_by, key, delta])
    def decr(key, delta = nil) = add(delta.nil? ? [:decr, key] : [:decr, key, delta])
    def add_set(key, member) = add([:add_set, key, member])
    def has_set(key, member) = add([:has_set, key, member])
    def del_set(key, member) = add([:del_set, key, member])
    def card(key) = add([:card, key])
    def members(key) = add([:members, key])
    def expire(key, seconds) = add([:expire, key, seconds])
    def ttl(key) = add([:ttl, key])
    def publish(channel, message) = add([:publish, channel, message])

    def expects
      @expects ||= @cmds.map { |c| EXPECTS[c[0]] || :generic }.freeze
    end

    # Frozen wire bytes for the whole batch. Raises InvalidTokenError
    # before anything is sent if any command is invalid.
    def to_bytes
      @bytes ||= begin
        out = String.new(capacity: @cmds.length * 24)
        @cmds.each { |c| out << Beat.build_line(c) }
        out.freeze
      end
    end
  end

  # ---- client -----------------------------------------------------------
  class Client
    attr_reader :host, :port

    # Options:
    #   host:, port: (5555), addr: "host:port" (alternative)
    #   timeout: seconds for connect and per-operation socket timeout
    #            (SO_RCVTIMEO/SO_SNDTIMEO; nil/0 = no timeout). A timeout
    #            kills the connection: the reply stream can no longer be
    #            trusted in sync. Reconnect or release to the pool.
    #   tls: nil, or { ca_file:, cert_file:, key_file:, server_name:,
    #                  insecure_skip_verify: false } for mTLS (OpenSSL).
    def self.connect(host: nil, port: nil, addr: nil, timeout: 5.0, tls: nil)
      if addr
        h, _sep, p = addr.rpartition(":")
        host ||= h
        port ||= p.to_i
      end
      host ||= "127.0.0.1"
      port ||= DEFAULT_PORT
      client = new(host, port, timeout, tls)
      client.send(:dial!)
      client
    end

    def initialize(host, port, timeout, tls)
      @host = host
      @port = port
      @timeout = timeout
      @tls = tls
      @sock = nil
      @closed = true
      @broken = false
      @buf = String.new(encoding: Encoding::BINARY)
      @pos = 0 # consumed prefix of @buf (offset buffer, no per-line copy)
      @chunk = String.new(encoding: Encoding::BINARY, capacity: 16_384)
      @pushes = []
      @cache = {} # verb => [frozen arg copies..., frozen line]
    end

    def closed?
      @closed
    end

    # True after an IO/timeout/protocol failure: do not reuse; reconnect
    # or let the pool discard it.
    def broken?
      @broken || @closed
    end

    def close
      @closed = true
      sock = @sock
      @sock = nil
      begin
        sock&.close
      rescue ::IOError, SystemCallError
        nil
      end
      nil
    end

    # Redial in place with the original options (TLS identity kept),
    # bounded backoff. Never replays the failed operation.
    def reconnect(backoff = nil)
      close
      @broken = false
      @buf.clear
      @pos = 0
      @pushes.clear
      Beat.dial_with_backoff(backoff) { dial! }
      self
    end

    # Pub/sub deliveries that interleaved on this connection (only if you
    # SUBSCRIBE via #command on a request/response client; prefer
    # Beat.subscribe with a dedicated connection).
    def take_pushes
      pushes = @pushes
      @pushes = []
      pushes
    end

    # -- typed operations -------------------------------------------------
    # Return values: ping/set/add_set -> true; get -> String|nil;
    # del/has_set/del_set/expire -> bool; incr/incr_by/decr/card/ttl/
    # publish -> Integer; members -> Array<String>; subscribe -> Integer
    # (subscription count). Server -ERR raises ServerError.

    def ping
      exec_cached(:ping, nil, nil, :status)
    end

    def get(key)
      exec_cached(:get, key, nil, :bulk)
    end

    def set(key, value)
      exec_cached(:set, key, value, :status)
    end

    def del(key)
      exec_cached(:del, key, nil, :bool)
    end

    def incr(key)
      exec_cached(:incr, key, nil, :int)
    end

    def incr_by(key, delta)
      exec_cached(:incr_by, key, delta, :int)
    end
    alias incrby incr_by

    def decr(key, delta = nil)
      delta.nil? ? exec_cached(:decr, key, nil, :int) : exec_cached(:decr, key, delta, :int)
    end

    def add_set(key, member)
      exec_cached(:add_set, key, member, :status)
    end
    alias addset add_set

    def has_set(key, member)
      exec_cached(:has_set, key, member, :bool)
    end
    alias hasset has_set

    def del_set(key, member)
      exec_cached(:del_set, key, member, :bool)
    end
    alias delset del_set

    def card(key)
      exec_cached(:card, key, nil, :int)
    end

    def members(key)
      exec_line(Beat.build_line([:members, key]), :members)
    end

    def expire(key, seconds)
      exec_cached(:expire, key, seconds, :bool)
    end

    def ttl(key)
      exec_cached(:ttl, key, nil, :int)
    end

    def publish(channel, message)
      exec_cached(:publish, channel, message, :int)
    end

    def subscribe(channel)
      exec_line(Beat.build_line([:subscribe, channel]), :status_int)
    end

    # Generic verb: sends any protocol command, parses +/$/:/ * replies.
    # Args are validated as tokens (1-256) except the last arg may be a
    # value (1-4096) -- pass value: true for SET/PUBLISH-shaped verbs, or
    # use the typed helpers. Integers pass through as decimal.
    def command(name, *args, value: false)
      verb = name.to_s.upcase
      unless /\A[A-Z][A-Z0-9_]*\z/.match?(verb)
        raise InvalidTokenError, "invalid command name #{name.inspect}"
      end

      parts = [verb]
      args.each_with_index do |a, i|
        if a.is_a?(Integer)
          parts << a.to_s
        elsif value && i == args.length - 1
          Beat.check_value!(a)
          parts << a
        else
          Beat.check_token!(a)
          parts << a
        end
      end
      exec_line("#{parts.join(' ')}\n".freeze, :generic)
    end

    # -- pipeline ---------------------------------------------------------
    # cmds: Array of command Arrays, e.g. [[:set, "a", "1"], [:get, "a"]].
    # One write, N replies in order. Invalid token anywhere sends nothing.
    # Returns Array of values; a per-command server error is a ServerError
    # entry (connection stays usable). Transport failure raises
    # PipelineError with #results = values received so far.
    def pipeline(cmds)
      bytes = String.new(capacity: cmds.length * 24)
      cmds.each { |c| bytes << Beat.build_line(c) }
      run_pipeline(bytes, cmds.length, cmds.map { |c| EXPECTS[c[0]] || :generic })
    end

    # Same, with a reusable Batch (cached wire bytes).
    def pipeline_batch(batch)
      run_pipeline(batch.to_bytes, batch.length, batch.expects)
    end

    private

    # -- dial -------------------------------------------------------------
    def dial!
      sock = nil
      begin
        sock = if @timeout && @timeout.positive?
                 Socket.tcp(@host, @port, connect_timeout: @timeout)
               else
                 Socket.tcp(@host, @port)
               end
        sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
        if @timeout && @timeout.positive?
          tv = [@timeout.to_i, ((@timeout - @timeout.to_i) * 1_000_000).to_i].pack("l!l!")
          sock.setsockopt(Socket::SOL_SOCKET, Socket::SO_RCVTIMEO, tv)
          sock.setsockopt(Socket::SOL_SOCKET, Socket::SO_SNDTIMEO, tv)
        end
        sock = wrap_tls(sock) if @tls
      rescue Error
        close_quietly(sock)
        raise
      rescue Errno::ETIMEDOUT, IO::TimeoutError => e
        close_quietly(sock)
        raise TimeoutError, "connect timeout: #{e.message}"
      rescue SystemCallError, SocketError => e
        close_quietly(sock)
        raise IOError, "connect failed: #{e.message}"
      end
      @sock = sock
      @closed = false
      @broken = false
      @buf.clear
      @pos = 0
      self
    end

    def wrap_tls(sock)
      require "openssl"
      opts = @tls.is_a?(Hash) ? @tls : {}
      ctx = OpenSSL::SSL::SSLContext.new
      ctx.min_version = OpenSSL::SSL::TLS1_2_VERSION
      if opts[:insecure_skip_verify]
        ctx.verify_mode = OpenSSL::SSL::VERIFY_NONE
      else
        ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
        if opts[:ca_file]
          ctx.ca_file = opts[:ca_file]
        else
          ctx.set_default_verify_paths
        end
      end
      if opts[:cert_file]
        ctx.cert = OpenSSL::X509::Certificate.new(File.read(opts[:cert_file]))
      end
      if opts[:key_file]
        ctx.key = OpenSSL::PKey.read(File.read(opts[:key_file]))
      end
      ssl = OpenSSL::SSL::SSLSocket.new(sock, ctx)
      ssl.sync_close = true
      server_name = opts[:server_name] || @host
      ssl.hostname = server_name if ssl.respond_to?(:hostname=)
      begin
        ssl.connect
        ssl.post_connection_check(server_name) unless opts[:insecure_skip_verify]
      rescue OpenSSL::SSL::SSLError, SystemCallError => e
        raise TLSError, "tls handshake failed: #{e.message}"
      end
      ssl
    rescue OpenSSL::OpenSSLError, ArgumentError => e
      raise TLSError, "tls setup failed: #{e.message}"
    end

    def close_quietly(sock)
      sock&.close
    rescue ::IOError, SystemCallError
      nil
    end

    def fail!(err)
      @broken = true
      close
      raise err
    end

    # -- prepared-line cache ----------------------------------------------
    # Single-entry cache per verb: repeated identical commands skip
    # validation and line building (the bench/common case). Stored args
    # are frozen copies, so caller mutation cannot produce a stale hit.
    def exec_cached(verb, arg1, arg2, expect)
      raise ClosedError if @closed || @sock.nil?

      entry = @cache[verb]
      if entry && entry[0] == arg1 && entry[1] == arg2
        write_all(entry[2])
        return read_reply(expect)
      end

      cmd = arg2.nil? ? (arg1.nil? ? [verb] : [verb, arg1]) : [verb, arg1, arg2]
      line = Beat.build_line(cmd)
      @cache[verb] = [
        arg1.is_a?(String) ? arg1.dup.freeze : arg1,
        arg2.is_a?(String) ? arg2.dup.freeze : arg2,
        line
      ]
      write_all(line)
      read_reply(expect)
    end

    # -- transport ----------------------------------------------------------
    def exec_line(line, expect)
      raise ClosedError if @closed || @sock.nil?

      write_all(line)
      read_reply(expect)
    end

    def write_all(bytes)
      written = @sock.write(bytes)
      while written < bytes.bytesize
        written += @sock.write(bytes.byteslice(written, bytes.bytesize - written))
      end
      written
    rescue Errno::EAGAIN, Errno::EWOULDBLOCK
      fail!(TimeoutError.new("write timeout (connection closed; write may or may not have applied)"))
    rescue SystemCallError, ::IOError => e
      fail!(IOError.new("write failed: #{e.message} (write may or may not have applied)"))
    rescue StandardError => e
      raise unless defined?(OpenSSL) && e.is_a?(OpenSSL::SSL::SSLError)

      fail!(TLSError.new("tls write failed: #{e.message}"))
    end

    # Fast path: no buffered leftover, one readpartial returns exactly one
    # reply line -> parse in place in the reused chunk buffer, allocating
    # only the return value (String for GET, nothing for status/int/bool).
    def read_reply(expect)
      if @pos >= @buf.bytesize
        chunk = read_chunk
        if chunk.getbyte(-1) == 10 && chunk.index("\n") == chunk.bytesize - 1 &&
           chunk.getbyte(0) != 33 # '!' push -> slow path
          return parse_line(chunk, 0, chunk.bytesize - 1, expect, in_place: true)
        end

        @buf.clear
        @pos = 0
        @buf << chunk
      end
      read_reply_slow(expect)
    end

    def read_chunk
      # Ruby surfaces SO_RCVTIMEO expiry from readpartial as EOFError,
      # so distinguish a real close from a timeout by elapsed time.
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      chunk = @sock.readpartial(16_384, @chunk)
      fail!(timeout_or_eof(started)) if chunk.nil? || chunk.empty?

      chunk
    rescue EOFError
      fail!(timeout_or_eof(started))
    rescue Errno::EAGAIN, Errno::EWOULDBLOCK
      fail!(TimeoutError.new("read timeout (connection closed; operation may or may not have applied)"))
    rescue SystemCallError, ::IOError => e
      fail!(IOError.new("read failed: #{e.message}"))
    rescue StandardError => e
      raise unless defined?(OpenSSL) && e.is_a?(OpenSSL::SSL::SSLError)

      # TLS 1.3: a rejected client cert can surface here, not at connect.
      fail!(TLSError.new("tls read failed: #{e.message}"))
    end


    def timeout_or_eof(started)
      timed_out = @timeout&.positive? &&
                  (Process.clock_gettime(Process::CLOCK_MONOTONIC) - started) >= @timeout * 0.9
      if timed_out
        TimeoutError.new("read timeout (connection closed; operation may or may not have applied)")
      else
        IOError.new("connection closed by server")
      end
    rescue StandardError
      IOError.new("connection closed by server")
    end

    def read_reply_slow(expect)
      loop do
        line = next_line
        if line.getbyte(0) == 33 # '!' async delivery: stash, keep reading
          @pushes << parse_push(line)
          next
        end
        return parse_line(line, 0, line.bytesize, expect, in_place: false)
      end
    end

    # Next line without terminator, from @buf, refilling as needed.
    def next_line
      loop do
        idx = @buf.index("\n", @pos)
        if idx
          line = @buf.byteslice(@pos, idx - @pos)
          @pos = idx + 1
          if @pos >= @buf.bytesize
            @buf.clear
            @pos = 0
          end
          line.chomp!("\r")
          return line
        end
        if @pos.positive? # compact consumed prefix before appending
          @buf = @buf.byteslice(@pos, @buf.bytesize - @pos) ||
                 String.new(encoding: Encoding::BINARY)
          @pos = 0
        end
        @buf << read_chunk
      end
    end

    def parse_push(line)
      # "! <channel> <msg>"
      rest = line.byteslice(2, line.bytesize - 2) || ""
      channel, _sep, msg = rest.partition(" ")
      [channel, msg]
    end

    # Parse one reply occupying str[start...start+len] (no terminator).
    # For :members / generic :array the header is here and item lines are
    # read via next_line (they may already be buffered).
    def parse_line(str, start, len, expect, in_place:)
      first = str.getbyte(start)
      case first
      when 43 # '+'
        case expect
        when :status
          true
        when :status_int
          # "+OK <n>"
          sp = str.index(" ", start)
          sp ? parse_int(str, sp + 1, start + len) : 0
        when :generic
          str.byteslice(start + 1, len - 1)
        else
          protocol_fail!("unexpected status reply")
        end
      when 36 # '$'
        if len == 3 && str.getbyte(start + 1) == 45 && str.getbyte(start + 2) == 49
          return nil if expect == :bulk || expect == :generic

          protocol_fail!("unexpected nil bulk reply")
        end
        unless expect == :bulk || expect == :generic
          protocol_fail!("unexpected bulk reply")
        end

        str.byteslice(start + 1, len - 1)
      when 58 # ':'
        unless expect == :int || expect == :bool || expect == :generic
          protocol_fail!("unexpected integer reply")
        end

        n = parse_int(str, start + 1, start + len)
        expect == :bool ? n != 0 : n
      when 42 # '*'
        unless expect == :members || expect == :generic
          protocol_fail!("unexpected array reply")
        end

        count = parse_int(str, start + 1, start + len)
        protocol_fail!("negative array length") if count.negative?

        items = Array.new(count)
        count.times do |i|
          item = next_line
          protocol_fail!("array item is not bulk") unless item.getbyte(0) == 36

          items[i] = item.byteslice(1, item.bytesize - 1)
        end
        items
      when 45 # '-'
        # "-ERR <message>"
        msg = if len > 5
                str.byteslice(start + 5, len - 5)
              else
                "unknown error"
              end
        raise ServerError, msg
      else
        protocol_fail!("unexpected reply byte #{first.inspect}")
      end
    end

    def parse_int(str, from, upto)
      protocol_fail!("empty integer reply") if from >= upto

      i = from
      neg = false
      if str.getbyte(i) == 45 # '-'
        neg = true
        i += 1
        protocol_fail!("bad integer reply") if i >= upto
      end
      n = 0
      while i < upto
        digit = str.getbyte(i) - 48
        protocol_fail!("bad integer reply") if digit.negative? || digit > 9

        n = n * 10 + digit
        i += 1
      end
      neg ? -n : n
    end

    def protocol_fail!(message)
      fail!(ProtocolError.new(message))
    end

    # -- pipeline internals -------------------------------------------------
    # One write, then parse N replies in place in the offset buffer.
    # The common reply shapes (+OK, :int, $value, -ERR) are parsed
    # inline without per-reply method calls or line slices; array
    # (MEMBERS) and generic replies fall back to parse_line.
    def run_pipeline(bytes, count, expects)
      raise ClosedError if @closed || @sock.nil?
      return [] if count.zero?

      results = Array.new(count)
      i = 0
      begin
        write_all(bytes)
        while i < count
          idx = @buf.index("\n", @pos)
          if idx.nil?
            if @pos.positive?
              @buf = @buf.byteslice(@pos, @buf.bytesize - @pos) ||
                     String.new(encoding: Encoding::BINARY)
              @pos = 0
            end
            @buf << read_chunk
            next
          end
          start = @pos
          @pos = idx + 1
          len = idx - start
          expect = expects[i]
          case @buf.getbyte(start)
          when 43 # '+'
            results[i] = (expect == :status ? true : parse_line(@buf, start, len, expect, in_place: true))
          when 58 # ':' inline integer parse
            j = start + 1
            neg = false
            if @buf.getbyte(j) == 45
              neg = true
              j += 1
            end
            n = 0
            while j < idx
              digit = @buf.getbyte(j) - 48
              protocol_fail!("bad integer reply") if digit.negative? || digit > 9

              n = n * 10 + digit
              j += 1
            end
            n = -n if neg
            results[i] = (expect == :bool ? n != 0 : n)
          when 36 # '$'
            results[i] =
              if len == 3 && @buf.getbyte(start + 1) == 45 && @buf.getbyte(start + 2) == 49
                nil
              else
                @buf.byteslice(start + 1, len - 1)
              end
          when 45 # '-'
            results[i] = ServerError.new(len > 5 ? @buf.byteslice(start + 5, len - 5) : "unknown error")
          when 33 # '!' push: stash, does not count as a reply
            @pushes << parse_push(@buf.byteslice(start, len))
            next
          else
            begin
              results[i] = parse_line(@buf, start, len, expect, in_place: true)
            rescue ServerError => e
              results[i] = e
            end
          end
          i += 1
        end
        if @pos >= @buf.bytesize
          @buf.clear
          @pos = 0
        end
      rescue Error => e
        raise PipelineError.new(e.kind, e.message, results[0...i])
      end
      results
    end
  end

  def self.connect(**opts)
    Client.connect(**opts)
  end

  def self.connect_with_backoff(backoff = nil, **opts)
    dial_with_backoff(backoff) { Client.connect(**opts) }
  end

  # Dedicated pub/sub connection. Pushes would desync a request/response
  # client, so subscriptions get their own socket (JS parity).
  class Subscription
    def initialize(client, channel)
      @client = client
      @channel = channel
      @queue = client.take_pushes
    end

    attr_reader :channel

    # Next [channel, message], or nil on timeout (seconds; nil = wait
    # for the client's socket timeout / forever if none configured).
    def next_message(timeout: nil)
      return @queue.shift unless @queue.empty?

      @client.send(:next_push, timeout)
    end

    def each
      loop do
        msg = next_message
        break if msg.nil?

        yield msg[0], msg[1]
      end
    end

    def close
      @client.close
    end
  end

  def self.subscribe(channel, **opts)
    client = Client.connect(**opts)
    begin
      client.subscribe(channel)
    rescue StandardError
      client.close
      raise
    end
    Subscription.new(client, channel)
  end

  # Reopen Client for subscription reads (kept private-API internal).
  class Client
    private

    def next_push(timeout)
      return @pushes.shift unless @pushes.empty?

      deadline = timeout ? Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout : nil
      loop do
        if @pos >= @buf.bytesize && deadline
          remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          return nil if remaining <= 0
          return nil unless IO.select([@sock], nil, nil, remaining)
        end
        line = next_line
        return parse_push(line) if line.getbyte(0) == 33
        # Non-push line on a subscription connection (e.g. late +OK):
        # ignore and keep waiting.
      end
    end
  end

  # ---- pool ---------------------------------------------------------------
  # Bounded pool, exclusive checkout, lazy dial, broken-client discard.
  # The pool never retries an operation.
  class Pool
    def initialize(host: nil, port: nil, addr: nil, size: 8, timeout: 5.0,
                   tls: nil, prewarm: false, ping_on_acquire: false)
      if addr
        h, _sep, p = addr.rpartition(":")
        host ||= h
        port ||= p.to_i
      end
      @host = host || "127.0.0.1"
      @port = port || DEFAULT_PORT
      @size = size
      @timeout = timeout
      @tls = tls
      @ping_on_acquire = ping_on_acquire
      @mutex = Mutex.new
      @cond = ConditionVariable.new
      @idle = []
      @created = 0
      @closed = false
      prewarm! if prewarm
    end

    def prewarm!
      clients = Array.new(@size) { dial_new }
      @mutex.synchronize do
        @idle.concat(clients)
        @created += clients.length
      end
      self
    end

    # Checkout, yield, always release. Broken clients are discarded.
    def with(timeout: nil)
      client = acquire(timeout: timeout)
      begin
        yield client
      ensure
        release(client)
      end
    end

    # Blocking checkout. timeout: seconds to wait for a free client
    # (nil = wait forever); expiry raises TimeoutError.
    def acquire(timeout: nil)
      deadline = timeout ? Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout : nil
      loop do
        client = nil
        create = false
        @mutex.synchronize do
          raise ClosedError, "pool closed" if @closed

          if (idle = @idle.pop)
            client = idle
          elsif @created < @size
            @created += 1
            create = true
          else
            if deadline
              remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
              raise TimeoutError, "pool acquire timeout" if remaining <= 0

              @cond.wait(@mutex, remaining)
            else
              @cond.wait(@mutex)
            end
          end
        end
        if create
          begin
            return dial_new
          rescue StandardError
            @mutex.synchronize do
              @created -= 1
              @cond.signal
            end
            raise
          end
        end
        next if client.nil? # was waiting; re-check

        if client.broken?
          discard(client)
          next
        end
        if @ping_on_acquire
          begin
            client.ping
          rescue Error
            discard(client)
            next
          end
        end
        return client
      end
    end

    # Non-blocking checkout: PoolExhaustedError instead of waiting.
    def try_acquire
      client = nil
      create = false
      @mutex.synchronize do
        raise ClosedError, "pool closed" if @closed

        if (idle = @idle.pop)
          client = idle
        elsif @created < @size
          @created += 1
          create = true
        else
          raise PoolExhaustedError
        end
      end
      if create
        begin
          return dial_new
        rescue StandardError
          @mutex.synchronize do
            @created -= 1
            @cond.signal
          end
          raise
        end
      end
      if client.broken?
        discard(client)
        return try_acquire
      end
      client
    end

    def release(client)
      return if client.nil?

      if client.broken?
        discard(client)
        return
      end
      close_it = false
      @mutex.synchronize do
        if @closed
          @created -= 1
          close_it = true
        else
          @idle.push(client)
        end
        @cond.signal
      end
      client.close if close_it
      nil
    end

    # Idle clients close now; checked-out clients close on release.
    # Release after close is safe.
    def close
      idle = nil
      @mutex.synchronize do
        @closed = true
        idle = @idle
        @idle = []
        @created -= idle.length
        @cond.broadcast
      end
      idle.each(&:close)
      nil
    end

    private

    def dial_new
      Client.connect(host: @host, port: @port, timeout: @timeout, tls: @tls)
    end

    def discard(client)
      client.close
      @mutex.synchronize do
        @created -= 1
        @cond.signal
      end
    end
  end
end
