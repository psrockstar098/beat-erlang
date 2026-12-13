# frozen_string_literal: true

# BEAT Protocol v2.2.1 client (spec: docs/protocol-v2-design.md in the
# lab repo; frozen 2026-12-13). Zero dependencies: stdlib socket/openssl.
#
#   require "beat/v2"
#   c = Beat::V2.connect(addr: "127.0.0.1:5555")
#   c.set("k", "v"); c.get("k")          # binary-safe values, 1MB cap
#   c.batch { |b| b.set("a", "1"); b.get("a") }
#   c.close
#
# Contract highlights (spec sections in brackets):
# - 8-byte header, HAS_ID bit1, HAS_EXT bit4, QUIET/BATCH/PUSH [3]
# - HELLO negotiation, directional limits, feature intersection [6,15]
# - Errors carry execution_state; MAYBE_COMMITTED mutations are NEVER
#   auto-retried by this SDK [9E,22]. Reconnect redials + re-HELLOs +
#   resubscribes; it never replays writes [10].
# - BATCH is an envelope, not a transaction [9A]. MSET partial outcomes
#   surface APPLIED_COUNT + OUTCOME_BITMAP [17]. Idempotency keys are
#   single-key/single-shard only [18]. Durability L0-L3 [19].
# - No compression, no QUIC in v2 [7,13]. AUTH refused on plaintext
#   unless allow_insecure_auth: true [23].
# - v1 fallback only when fallback_v1: true (never silent, never with
#   auth token or binary values) [6].

require "socket"
require "openssl"
require "securerandom"

module Beat
  module V2
    VERSION = "2.2.1"

    # Opcodes [4]
    OP = {
      hello: 0x00, ping: 0x01, get: 0x02, set: 0x03, del: 0x04, incr: 0x05,
      incrby: 0x06, decrby: 0x07, setctr: 0x08, addset: 0x09, delset: 0x0A,
      hasset: 0x0B, card: 0x0C, members: 0x0D, expire: 0x0E, ttl: 0x0F,
      setex: 0x10, addsetex: 0x11, publish: 0x12, subscribe: 0x13,
      psubscribe: 0x14, unsubscribe: 0x15, channels: 0x16, batch: 0x17,
      stats: 0x18, auth: 0x19, quit: 0x1A, cancel: 0x1B,
      hset: 0x20, hget: 0x21, hdel: 0x22, hgetall: 0x23, hlen: 0x24,
      hincrby: 0x25, scan: 0x26, mget: 0x27, mset: 0x28
    }.freeze
    # Execution classes [9B]
    WRITE_OPS = %i[set del incr incrby decrby setctr addset delset expire
                   setex addsetex hset hdel hincrby mset].freeze
    IDEMPOTENT_OPS = %i[set del incr incrby decrby setctr addset delset
                        expire setex addsetex hset hdel hincrby].freeze
    # Feature bits [15]
    FEATURES = { batch: 1 << 0, push_same_conn: 1 << 1, quiet: 1 << 2,
                 has_id: 1 << 3, deadline: 1 << 4, idempotency: 1 << 5,
                 durability_levels: 1 << 6, auth: 1 << 7, hash_ops: 1 << 8,
                 mget_mset: 1 << 9 }.freeze
    ALL_FEATURES = FEATURES.values.reduce(0, :|)
    ERROR_NAMES = { 1 => "MALFORMED", 2 => "UNKNOWN_OP", 3 => "UNKNOWN_EXTENSION",
                    4 => "VERSION", 5 => "FEATURE", 6 => "NOT_NEGOTIATED",
                    7 => "ALREADY_NEGOTIATED", 8 => "UNAUTHENTICATED",
                    9 => "FORBIDDEN", 10 => "TOO_LARGE", 11 => "OVERLOADED",
                    12 => "DEADLINE_EXCEEDED", 13 => "CANCELLED", 14 => "TYPE_ERROR",
                    15 => "OVERFLOW", 16 => "IDEMPOTENCY_CONFLICT", 17 => "IN_PROGRESS",
                    18 => "DURABILITY_UNSUPPORTED", 19 => "CURSOR_EXPIRED",
                    20 => "UNAVAILABLE", 21 => "INTERNAL" }.freeze
    STATES = %i[not_executed maybe_committed executed_partial executed_failed].freeze
    MAX_VALUE = 1_048_576
    MAX_FRAME_BODY = 16_777_216
    MAX_KEY = 1024

    # ---- typed errors; every error carries execution_state [22] ----
    class Error < StandardError
      attr_reader :execution_state

      def initialize(msg, execution_state: :not_executed)
        super(msg)
        @execution_state = execution_state
      end

      def retryable? = false
      def maybe_committed? = @execution_state == :maybe_committed
    end

    class InvalidError < Error; end # client-side validation, nothing sent
    class ClosedError < Error; end
    class ProtocolError < Error; end # framing violation; connection closed
    class FeatureError < Error; end  # feature not negotiated [15]

    class IOError < Error; end       # state set by flush point [22]
    class TimeoutError < Error; end

    class ServerError < Error
      attr_reader :code, :details, :applied_count, :outcome_bitmap

      def initialize(code:, state:, retryable:, message:, details: {})
        super("#{ERROR_NAMES[code] || code}: #{message}", execution_state: state)
        @code = code
        @retryable = retryable
        @details = details
        @applied_count = details[:applied_count]
        @outcome_bitmap = details[:outcome_bitmap]
      end

      def name = ERROR_NAMES[@code]
      # retryable never overrides execution_state: MAYBE_COMMITTED is
      # never auto-retried [22].
      def retryable? = @retryable && @execution_state != :maybe_committed
    end

    Push = Struct.new(:channel, :pattern, :seq, :epoch, :payload, keyword_init: true)
    Hello = Struct.new(:proto, :features, :max_key, :max_value, :max_frame_body,
                       :max_batch_ops, :max_inflight_frames, :max_inflight_bytes,
                       :max_push_payload, :default_durability, :max_durability,
                       :auth_required, :server_epoch, :idempotency_window_ms,
                       :node_id, :server_version, :max_frame_body_to_server,
                       :max_value_to_server, keyword_init: true) do
      def feature?(name) = (features & FEATURES.fetch(name)) != 0
    end

    # ---- codec [3,14,15,16,21,22] ----
    module Codec
      module_function

      def ext_block(durability: nil, deadline_ms: nil, idempotency_key: nil, trace_id: nil)
        tlvs = +"".b
        tlvs << tlv(0x01, [durability].pack("C")) unless durability.nil?
        tlvs << tlv(0x02, [deadline_ms].pack("V")) unless deadline_ms.nil?
        tlvs << tlv(0x03, idempotency_key) unless idempotency_key.nil?
        tlvs << tlv(0x04, trace_id) unless trace_id.nil?
        return nil if tlvs.empty?

        [2 + tlvs.bytesize].pack("v") + tlvs
      end

      def tlv(type, value) = [type, value.bytesize].pack("Cv") + value.b

      # key/args binary strings. Returns wire bytes.
      def frame(op, key = "".b, args = "".b, quiet: false, id: nil, ext: nil)
        flags = 0
        flags |= 0x01 if quiet
        flags |= 0x02 unless id.nil?
        flags |= 0x04 if op == OP[:batch]
        flags |= 0x10 if ext
        body = (ext || "".b) + key.b + args.b
        head = [op, flags, key.bytesize, body.bytesize].pack("CCvV")
        head += [id].pack("V") unless id.nil?
        head + body
      end

      def hello_body(supported: ALL_FEATURES, required: 0,
                     max_frame_body_recv: MAX_FRAME_BODY, max_value_recv: MAX_VALUE,
                     max_push_payload_recv: 262_144, client_id: nil,
                     sdk_name: "beat-ruby", sdk_version: VERSION, client_name: nil)
        body = [2, 2, supported, required, max_frame_body_recv, max_value_recv,
                max_push_payload_recv].pack("vvVVVVV") + (client_id || ("\0".b * 16))
        body += tlv(0x01, client_name) if client_name
        body += tlv(0x02, sdk_name) if sdk_name
        body += tlv(0x03, sdk_version) if sdk_version
        body
      end

      # Parse one frame from buf (binary). Returns [frame_hash, consumed]
      # or nil if incomplete. Raises ProtocolError on framing violations
      # validated from the header before trusting body_len [3.1].
      def parse_frame(buf, max_body: MAX_FRAME_BODY)
        return nil if buf.bytesize < 8

        type, flags, hint, body_len = buf.unpack("CCvV")
        if (flags & 0xE8) != 0 # reserved bits 3,5,6,7
          raise ProtocolError.new("reserved flag bits set (#{flags})", execution_state: :maybe_committed)
        end
        if body_len > max_body
          raise ProtocolError.new("body_len #{body_len} > cap #{max_body}", execution_state: :maybe_committed)
        end

        total = 8 + ((flags & 0x02) != 0 ? 4 : 0) + body_len
        return nil if buf.bytesize < total

        off = 8
        id = nil
        if (flags & 0x02) != 0
          id = buf.byteslice(off, 4).unpack1("V")
          off += 4
        end
        body = buf.byteslice(off, body_len) || "".b
        ext = nil
        if (flags & 0x10) != 0
          raise ProtocolError, "ext block truncated" if body.bytesize < 2

          ext_len = body.unpack1("v")
          if ext_len < 2 || ext_len > body.bytesize
            raise ProtocolError, "ext_len #{ext_len} invalid"
          end

          ext = parse_ext(body.byteslice(2, ext_len - 2))
          body = body.byteslice(ext_len..) || "".b
        end
        [{ type: type, flags: flags, hint: hint, id: id, ext: ext, body: body }, total]
      end

      def parse_ext(bytes)
        out = {}
        off = 0
        while off < bytes.bytesize
          raise ProtocolError, "ext TLV truncated" if off + 3 > bytes.bytesize

          type, len = bytes.byteslice(off, 3).unpack("Cv")
          off += 3
          raise ProtocolError, "ext TLV overrun" if off + len > bytes.bytesize

          val = bytes.byteslice(off, len)
          off += len
          case type
          when 0x41 then out[:durability_achieved] = val.unpack1("C")
          when 0x42 then out[:applied_count] = val.unpack1("V")
          when 0x43 then out[:deduped] = val.unpack1("C") == 1
          when 0x44 then out[:server_epoch] = val.unpack1("Q<")
          when 0x45 then out[:outcome_bitmap] = val
          else
            raise ProtocolError, "critical unknown ext #{type}" if type >= 0x80
            # optional unknown: skip [14]
          end
        end
        out
      end

      def parse_hello_reply(body)
        raise ProtocolError, "HELLO reply < 50 bytes" if body.bytesize < 50

        f = body.unpack("vVVVVVVVVCCCCQ<V")
        h = Hello.new(proto: f[0], features: f[1], max_key: f[2], max_value: f[3],
                      max_frame_body: f[4], max_batch_ops: f[5],
                      max_inflight_frames: f[6], max_inflight_bytes: f[7],
                      max_push_payload: f[8], default_durability: f[9],
                      max_durability: f[10], auth_required: f[11] == 1,
                      server_epoch: f[13], idempotency_window_ms: f[14])
        each_tlv(body.byteslice(50..) || "".b) do |type, val|
          case type
          when 0x41 then h.node_id = val
          when 0x42 then h.server_version = val
          when 0x43 then h.max_frame_body_to_server = val.unpack1("V")
          when 0x44 then h.max_value_to_server = val.unpack1("V")
          end # unknown: skip [15]
        end
        h.max_frame_body_to_server ||= MAX_FRAME_BODY
        h.max_value_to_server ||= MAX_VALUE
        h
      end

      def each_tlv(bytes)
        off = 0
        while off < bytes.bytesize
          raise ProtocolError, "TLV truncated" if off + 3 > bytes.bytesize

          type, len = bytes.byteslice(off, 3).unpack("Cv")
          off += 3
          raise ProtocolError, "TLV overrun" if off + len > bytes.bytesize

          yield type, bytes.byteslice(off, len)
          off += len
        end
      end

      # Decode a reply frame body into a Ruby value [16]. ERROR raises
      # ServerError unless raise_error: false (batch slots).
      def decode_reply(fr, cursor: false, raise_error: true)
        body = fr[:body]
        case fr[:type]
        when 0x00 then true
        when 0x01 then body
        when 0x02
          raise ProtocolError, "INT body != 8" unless body.bytesize == 8

          body.unpack1("q<")
        when 0x03
          raise ProtocolError, "BOOL body invalid" unless body.bytesize == 1 && body.getbyte(0) <= 1

          body.getbyte(0) == 1
        when 0x04 then nil
        when 0x05
          if cursor
            raise ProtocolError, "cursor reply truncated" if body.bytesize < 12

            [body.unpack1("Q<"), decode_array(body.byteslice(8..))]
          else
            decode_array(body)
          end
        when 0x06 then decode_map(body)
        when 0x07
          err = decode_error(fr)
          raise err if raise_error

          err
        when 0x08 then decode_push(body)
        else raise ProtocolError, "unknown reply type #{fr[:type]}"
        end
      end

      def decode_element(bytes, off)
        raise ProtocolError, "element truncated" if off + 5 > bytes.bytesize

        tag, len = bytes.byteslice(off, 5).unpack("CV")
        off += 5
        raise ProtocolError, "element overrun" if off + len > bytes.bytesize

        payload = bytes.byteslice(off, len)
        val = case tag
              when 0
                raise ProtocolError, "NULL element len != 0" unless len == 0

                nil
              when 1 then payload
              when 2
                raise ProtocolError, "INT element len != 8" unless len == 8

                payload.unpack1("q<")
              when 3
                raise ProtocolError, "BOOL element invalid" unless len == 1 && payload.getbyte(0) <= 1

                payload.getbyte(0) == 1
              else raise ProtocolError, "bad element tag #{tag}"
              end
        [val, off + len]
      end

      def decode_array(bytes)
        raise ProtocolError, "ARRAY truncated" if bytes.bytesize < 4

        count = bytes.unpack1("V")
        raise ProtocolError, "ARRAY count > 40000" if count > 40_000

        off = 4
        out = Array.new(count) do
          v, off = decode_element(bytes, off)
          v
        end
        raise ProtocolError, "ARRAY tiling mismatch" unless off == bytes.bytesize

        out
      end

      def decode_map(bytes)
        raise ProtocolError, "MAP truncated" if bytes.bytesize < 4

        count = bytes.unpack1("V")
        raise ProtocolError, "MAP count > 40000" if count > 40_000

        off = 4
        out = {}
        count.times do
          raise ProtocolError, "MAP key truncated" if off + 2 > bytes.bytesize

          klen = bytes.byteslice(off, 2).unpack1("v")
          off += 2
          raise ProtocolError, "MAP key overrun" if off + klen > bytes.bytesize

          key = bytes.byteslice(off, klen)
          off += klen
          raise ProtocolError, "duplicate MAP key" if out.key?(key)

          v, off = decode_element(bytes, off)
          out[key] = v
        end
        raise ProtocolError, "MAP tiling mismatch" unless off == bytes.bytesize

        out
      end

      def decode_error(fr)
        body = fr[:body]
        raise ProtocolError, "ERROR body truncated" if body.bytesize < 6

        code, state, retryable, dlen = body.unpack("vCCv")
        raise ProtocolError, "ERROR detail overrun" if 6 + dlen > body.bytesize

        details = {}
        each_tlv(body.byteslice(6, dlen)) do |type, val|
          case type
          when 0x01 then details[:applied_count] = val.unpack1("V")
          when 0x02 then details[:missing_features] = val.unpack1("V")
          when 0x03 then details[:limit_name] = val
          when 0x04 then details[:limit_value] = val.unpack1("Q<")
          when 0x05 then details[:target_id] = val.unpack1("V")
          when 0x06 then details[:outcome_bitmap] = val
          when 0x07 then details[:trace_id] = val
          end
        end
        # Reply ext may also carry applied/bitmap [14]
        if fr[:ext]
          details[:applied_count] ||= fr[:ext][:applied_count]
          details[:outcome_bitmap] ||= fr[:ext][:outcome_bitmap]
        end
        ServerError.new(code: code, state: STATES[state] || :maybe_committed,
                        retryable: retryable == 1,
                        message: body.byteslice(6 + dlen..) || "",
                        details: details)
      end

      def decode_push(body)
        raise ProtocolError, "PUSH truncated" if body.bytesize < 2

        clen = body.unpack1("v")
        off = 2
        raise ProtocolError, "PUSH channel overrun" if off + clen + 2 > body.bytesize

        channel = body.byteslice(off, clen)
        off += clen
        plen = body.byteslice(off, 2).unpack1("v")
        off += 2
        raise ProtocolError, "PUSH pattern/seq overrun" if off + plen + 16 > body.bytesize

        pattern = plen.zero? ? nil : body.byteslice(off, plen)
        off += plen
        seq, epoch = body.byteslice(off, 16).unpack("Q<Q<")
        off += 16
        Push.new(channel: channel, pattern: pattern, seq: seq, epoch: epoch,
                 payload: body.byteslice(off..) || "".b)
      end

      # Split a BATCH_REPLY body into reply frames [9A,16].
      def decode_batch_reply(body)
        frames = []
        off = 0
        while off < body.bytesize
          parsed = parse_frame(body.byteslice(off..))
          raise ProtocolError, "BATCH_REPLY slot truncated" if parsed.nil?

          fr, used = parsed
          raise ProtocolError, "nested BATCH_REPLY" if fr[:type] == 0x09

          frames << fr
          off += used
        end
        frames
      end
    end

    def self.connect(**opts) = Client.connect(**opts)

    # Batch builder: sub-ops execute in envelope order, NOT atomically
    # [9A]. Results align with non-quiet sub-ops; per-op errors are
    # returned in place as ServerError values, never hidden.
    class Batch
      # Sub-op frames append straight into one wire buffer (no
      # per-op tuple array, no map/join at send time). Per-op
      # [quiet, cursor] meta is only materialized once an op needs
      # it; the common all-plain batch tracks just two counters.
      attr_reader :wire, :count, :expected_count

      def initialize(client)
        @client = client
        @wire = +"".b
        @count = 0
        @expected_count = 0 # non-quiet sub-ops
        @meta = nil # [[quiet, cursor], ...] once needed
      end

      def empty? = @count.zero?

      # nil when every sub-op is plain (non-quiet, no cursor reply).
      def meta = @meta

      def add(name, *args, **opts)
        if opts.empty? && %i[get del incr].include?(name)
          append(@client.send(:hot_frame, name, args[0].to_s.b), false, false)
        elsif opts.empty? && name == :set
          append(@client.send(:hot_set_frame, args[0].to_s.b, args[1].to_s.b),
                 false, false)
        else
          wire, cursor = @client.send(:build_op, name, args, opts, in_batch: true)
          append(wire, !!opts[:quiet], cursor)
        end
        self
      end

      # Explicit hot verbs: no define_method splat layer on the
      # plain path; opts (quiet/id/...) route through add().
      def get(key, **opts)
        return add(:get, key, **opts) unless opts.empty?

        append(@client.send(:hot_frame, :get, key.to_s.b), false, false)
      end

      def del(key, **opts)
        return add(:del, key, **opts) unless opts.empty?

        append(@client.send(:hot_frame, :del, key.to_s.b), false, false)
      end

      def incr(key, **opts)
        return add(:incr, key, **opts) unless opts.empty?

        append(@client.send(:hot_frame, :incr, key.to_s.b), false, false)
      end

      def set(key, value, **opts)
        return add(:set, key, value, **opts) unless opts.empty?

        append(@client.send(:hot_set_frame, key.to_s.b, value.to_s.b), false, false)
      end

      %i[ping incrby decrby setctr addset delset hasset card
         members expire ttl setex addsetex publish channels stats hset hget
         hdel hgetall hlen hincrby scan mget mset].each do |m|
        define_method(m) { |*a, **o| add(m, *a, **o) }
      end

      def append(frame, quiet, cursor)
        @wire << frame
        if quiet || cursor
          @meta ||= Array.new(@count) { [false, false] }
          @meta << [quiet, cursor]
        elsif @meta
          @meta << [false, false]
        end
        @count += 1
        @expected_count += 1 unless quiet
        self
      end

      # Connection-state ops are illegal inside BATCH [9A].
      %i[hello quit subscribe psubscribe unsubscribe batch].each do |m|
        define_method(m) { |*_a, **_o| raise InvalidError, "#{m} illegal inside BATCH [9A]" }
      end

      private :append
    end

    class Client
      attr_reader :hello, :protocol_version

      def self.connect(host: nil, port: nil, addr: nil, timeout: 5.0, tls: nil,
                       fallback_v1: false, auth_token: nil, allow_insecure_auth: false,
                       client_id: nil, client_name: nil, features_required: 0,
                       on_push: nil, hello_timeout: nil)
        if addr
          host, p = addr.rpartition(":").values_at(0, 2)
          port = Integer(p)
        end
        new(host || "127.0.0.1", port || 5555, timeout, tls, fallback_v1,
            auth_token, allow_insecure_auth, client_id, client_name,
            features_required, on_push, hello_timeout).tap(&:dial!)
      end

      def initialize(host, port, timeout, tls, fallback_v1, auth_token,
                     allow_insecure_auth, client_id, client_name,
                     features_required, on_push, hello_timeout)
        @host, @port, @timeout, @tls = host, port, timeout, tls
        @fallback_v1 = fallback_v1
        @auth_token = auth_token
        @allow_insecure_auth = allow_insecure_auth
        @client_id = client_id
        @client_name = client_name
        @features_required = features_required
        @on_push = on_push
        @hello_timeout = hello_timeout || timeout
        @buf = "".b
        @pushes = []
        @subs = {} # channel => :exact/:pattern, for resubscribe
        @closed = true
        @protocol_version = 2
        @v1 = nil
      end

      def closed? = @closed && @v1.nil?
      def v1? = @protocol_version == 1

      def dial!
        if @auth_token && !@tls && !@allow_insecure_auth
          raise InvalidError, "AUTH refused on plaintext (spec 23); pass tls: or allow_insecure_auth: true"
        end

        sock = TCPSocket.new(@host, @port)
        sock.setsockopt(Socket::IPPROTO_TCP, Socket::TCP_NODELAY, 1)
        @sock = @tls ? wrap_tls(sock) : sock
        @buf = "".b
        @closed = false
        begin
          negotiate!
        rescue Error
          close_quietly
          raise unless @fallback_v1 && @auth_token.nil?

          return fallback_to_v1!
        end
        auth! if @auth_token
        self
      rescue Error
        raise
      rescue SystemCallError, SocketError => e
        raise IOError, "dial #{@host}:#{@port}: #{e.message}"
      end

      # Redial + HELLO + resubscribe. Never replays writes [10].
      def reconnect
        subs = @subs.dup
        close_quietly
        @v1 = nil
        @protocol_version = 2
        dial!
        subs.each { |ch, kind| kind == :pattern ? psubscribe(ch) : subscribe(ch) } unless v1?
        self
      end

      def close
        return if @closed && @v1.nil?

        begin
          if !v1? && !@closed
            saved = @timeout
            @timeout = [saved, 0.25].min # QUIT ack must not stall close
            begin
              call(:quit)
            ensure
              @timeout = saved
            end
          end
        rescue Error
          nil
        end
        @v1&.close
        @v1 = nil
        close_quietly
        nil
      end

      # ---- operations (opts: quiet:, durability:, deadline_ms:,
      #      idempotency_key: (16B), trace_id: (16B)) ----
      def ping(payload = nil, **o) = call(:ping, payload, **o)
      def get(key, **o) = call(:get, key, **o)
      def set(key, value, **o) = call(:set, key, value, **o)
      def del(key, **o) = call(:del, key, **o)
      def incr(key, **o) = call(:incr, key, **o)
      def incrby(key, delta, **o) = call(:incrby, key, delta, **o)
      def decrby(key, delta, **o) = call(:decrby, key, delta, **o)
      def setctr(key, value, **o) = call(:setctr, key, value, **o)
      def addset(key, member, **o) = call(:addset, key, member, **o)
      def delset(key, member, **o) = call(:delset, key, member, **o)
      def hasset(key, member, **o) = call(:hasset, key, member, **o)
      def card(key, **o) = call(:card, key, **o)
      def members(key, cursor: 0, count: 1000, **o) = call(:members, key, cursor, count, **o)
      def expire(key, ttl_ms, **o) = call(:expire, key, ttl_ms, **o)
      def ttl(key, **o) = call(:ttl, key, **o)
      def setex(key, ttl_ms, value, **o) = call(:setex, key, ttl_ms, value, **o)
      def addsetex(key, ttl_ms, member, **o) = call(:addsetex, key, ttl_ms, member, **o)
      def publish(channel, message, **o) = call(:publish, channel, message, **o)
      def channels(pattern = nil, **o) = call(:channels, pattern, **o)
      def stats(**o) = call(:stats, **o)
      def hset(key, field, value, **o) = call(:hset, key, field, value, **o)
      def hget(key, field, **o) = call(:hget, key, field, **o)
      def hdel(key, field, **o) = call(:hdel, key, field, **o)
      def hgetall(key, **o) = call(:hgetall, key, **o)
      def hlen(key, **o) = call(:hlen, key, **o)
      def hincrby(key, field, delta, **o) = call(:hincrby, key, field, delta, **o)
      def scan(prefix, cursor: 0, count: 1000, **o) = call(:scan, prefix, cursor, count, **o)
      def mget(keys, **o) = call(:mget, keys, **o)
      def mset(pairs, **o) = call(:mset, pairs, **o)
      def cancel(target_id, **o) = call(:cancel, target_id, **o)

      def subscribe(channel, **o)
        r = call(:subscribe, channel, **o)
        @subs[channel.b] = :exact
        r
      end

      def psubscribe(pattern, **o)
        r = call(:psubscribe, pattern, **o)
        @subs[pattern.b] = :pattern
        r
      end

      def unsubscribe(channel = nil, **o)
        r = call(:unsubscribe, channel, **o)
        channel ? @subs.delete(channel.b) : @subs.clear
        r
      end

      # Next queued PUSH (blocks up to timeout). Pushes arriving during
      # other calls are stashed in order [9F].
      def next_push(timeout: @timeout)
        return @pushes.shift unless @pushes.empty?
        raise ClosedError, "client closed" if @closed

        deadline = monotonic + timeout
        loop do
          fr = read_frame(deadline, flushed: false)
          if fr[:type] == 0x08
            push = Codec.decode_reply(fr)
            @on_push&.call(push)
            return push
          end
          raise ProtocolError, "unexpected reply while waiting for PUSH"
        end
      end

      # Pipeline: N frames, one write, FIFO replies [5]. cmds are
      # [name, *args] or [name, *args, {opts}]. Quiet cmds yield :quiet.
      def pipeline(cmds)
        return v1_pipeline(cmds) if v1?
        if cmds.all? { |c| FAST_OPS.include?(c[0]) && !c.last.is_a?(Hash) }
          return pipeline_fast(cmds)
        end

        built = cmds.map do |c|
          opts = c.last.is_a?(Hash) ? c.last : {}
          args = opts.empty? ? c[1..] : c[1...-1]
          wire, cursor = build_op(c[0], args, opts)
          [wire, !!opts[:quiet], cursor]
        end
        results = []
        built.each_slice(inflight_cap) do |slice|
          write_all(slice.map(&:first).join, mutation: true)
          slice.each do |_wire, quiet, cursor|
            results << (quiet ? :quiet : read_reply(cursor: cursor))
          end
        end
        results
      end

      # BATCH envelope [9A]: one frame, per-op results/errors in place.
      def batch(durability: nil, deadline_ms: nil)
        raise FeatureError, "BATCH not negotiated" if @hello && !@hello.feature?(:batch)

        b = Batch.new(self)
        yield b
        return [] if b.empty?
        if @hello && b.count > @hello.max_batch_ops
          raise InvalidError, "batch #{b.count} > max_batch_ops #{@hello.max_batch_ops}"
        end

        ext = Codec.ext_block(durability: durability, deadline_ms: deadline_ms)
        wire = Codec.frame(OP[:batch], "".b, b.wire, ext: ext)
        write_all(wire, mutation: true)
        meta = b.meta
        if meta.nil? || meta.none? { |quiet, cursor| !quiet && cursor }
          results = read_batch_fast(b.expected_count)
          return results if results
        end
        expected = meta.reject { |quiet, _cursor| quiet }
        slots = []
        loop do
          fr = read_frame(monotonic + @timeout, flushed: true)
          if fr[:type] == 0x08
            stash_push(fr)
            next
          end
          raise ProtocolError, "expected BATCH_REPLY, got #{fr[:type]}" unless fr[:type] == 0x09

          slots.concat(Codec.decode_batch_reply(fr[:body]))
          break if (fr[:flags] & 0x04).zero? # MORE [16]
        end
        if slots.size != expected.size
          raise ProtocolError, "BATCH_REPLY slots #{slots.size} != non-quiet ops #{expected.size}"
        end

        slots.each_with_index.map do |fr, i|
          Codec.decode_reply(fr, cursor: expected[i][1], raise_error: false)
        end
      end

      # BATCH_REPLY slots decoded in place; returns nil to fall back
      # to generic decode when a frame needs it (ext/error slots are
      # still handled inline via generic slot decode).
      def read_batch_fast(expected_count)
        results = []
        deadline = monotonic + @timeout
        loop do
          buf = @buf
          if buf.bytesize >= 8
            type = buf.getbyte(0)
            flags = buf.getbyte(1)
            blen = buf.byteslice(4, 4).unpack1("V")
            id_len = (flags & 0x02) != 0 ? 4 : 0
            total = 8 + id_len + blen
            if buf.bytesize >= total
              if type == 0x08
                fr = read_frame(deadline, flushed: true)
                stash_push(fr)
                next
              end
              raise ProtocolError, "expected BATCH_REPLY, got #{type}" unless type == 0x09

              body = buf.byteslice(8 + id_len, blen) || "".b
              @buf = buf.byteslice(total..) || "".b
              if (flags & 0x10) != 0
                ext_len = body.unpack1("v")
                body = body.byteslice(ext_len..) || "".b
              end
              off = 0
              blen_total = body.bytesize
              while off < blen_total
                stype = body.getbyte(off)
                sflags = body.getbyte(off + 1)
                sblen = body.getbyte(off + 4) |
                        (body.getbyte(off + 5) << 8) |
                        (body.getbyte(off + 6) << 16) |
                        (body.getbyte(off + 7) << 24)
                if sflags.zero? && stype <= 0x04
                  # Only VALUE materializes a slice; OK/INT/BOOL/NULL
                  # decode in place.
                  results << case stype
                             when 0x00 then true
                             when 0x01 then body.byteslice(off + 8, sblen)
                             when 0x02 then body.byteslice(off + 8, 8).unpack1("q<")
                             when 0x03 then body.getbyte(off + 8) == 1
                             when 0x04 then nil
                             end
                  off += 8 + sblen
                  next
                end
                sid_len = (sflags & 0x02) != 0 ? 4 : 0
                sbody = body.byteslice(off + 8 + sid_len, sblen) || "".b
                begin
                  fr = { type: stype, flags: sflags, hint: 0, id: nil,
                         ext: nil, body: sbody }
                  if (sflags & 0x10) != 0
                    ext_len = sbody.unpack1("v")
                    fr[:ext] = Codec.parse_ext(sbody.byteslice(2, ext_len - 2))
                    fr[:body] = sbody.byteslice(ext_len..) || "".b
                  end
                  results << Codec.decode_reply(fr, raise_error: false)
                end
                off += 8 + sid_len + sblen
              end
              break if (flags & 0x04).zero? # MORE [16]

              next
            end
          end
          @buf += read_chunk(deadline)
        end
        if results.size != expected_count
          raise ProtocolError, "BATCH_REPLY slots #{results.size} != non-quiet ops #{expected_count}"
        end

        results
      end

      # Bulk pipeline for hot ops: one encode pass, one write, bulk
      # reply parse from as few reads as the kernel gives us.
      def pipeline_fast(cmds)
        raise ClosedError, "client closed" if @closed

        # Prepared wire for a repeated cmds array (Array#== is
        # C-level; a hit means identical commands, already validated).
        if @prep_cmds && @prep_cmds == cmds && @prep_wire
          wire = @prep_wire
          begin
            @sock.write(wire)
          rescue SystemCallError, IOError => e
            close_quietly
            raise IOError.new("write: #{e.message}", execution_state: :maybe_committed)
          end
          return read_replies_fast(cmds.size)
        end

        max_key = @hello ? @hello.max_key : MAX_KEY
        max_val = @hello ? @hello.max_value_to_server : MAX_VALUE
        wire = +"".b
        cmds.each do |c|
          key = c[1] ? c[1].to_s : "".b
          key = key.b unless key.encoding == Encoding::BINARY
          case c[0]
          when :get, :del, :incr
            raise InvalidError, "key empty/too long" if key.empty? || key.bytesize > max_key

            wire << hot_frame(c[0], key)
          when :ping
            payload = c[1] ? c[1].to_s.b : "".b
            wire << [0x01, 0, 0, payload.bytesize].pack("CCvV") << payload
          when :set
            val = c[2].to_s
            val = val.b unless val.encoding == Encoding::BINARY
            raise InvalidError, "key/value too large" if key.empty? || key.bytesize > max_key || val.bytesize > max_val

            wire << hot_set_frame(key, val)
          when :publish
            msg = c[2].to_s
            msg = msg.b unless msg.encoding == Encoding::BINARY
            cap = @hello ? @hello.max_push_payload : 262_144
            raise InvalidError, "publish payload too large" if msg.bytesize > cap

            wire << hot_publish_frame(key, msg)
          end
        end
        @prep_cmds = cmds.map(&:dup)
        @prep_wire = wire
        begin
          @sock.write(wire)
        rescue SystemCallError, IOError => e
          close_quietly
          raise IOError.new("write: #{e.message}", execution_state: :maybe_committed)
        end
        read_replies_fast(cmds.size)
      end

      def read_replies_fast(count)
        results = []
        deadline = monotonic + @timeout
        while results.size < count
          buf = @buf
          off = 0
          while results.size < count && buf.bytesize - off >= 8
            type = buf.getbyte(off)
            flags = buf.getbyte(off + 1)
            blen = buf.byteslice(off + 4, 4).unpack1("V")
            total = 8 + ((flags & 0x02) != 0 ? 4 : 0) + blen
            break if buf.bytesize - off < total

            body = buf.byteslice(off + 8 + ((flags & 0x02) != 0 ? 4 : 0), blen) || "".b
            off += total
            if type == 0x08
              stash_push({ type: type, flags: flags, hint: 0, id: nil, ext: nil, body: body })
              next
            end
            if (flags & 0x10) != 0 || type >= 0x05
              fr = { type: type, flags: flags, hint: 0, id: nil, ext: nil, body: body }
              if (flags & 0x10) != 0
                ext_len = body.unpack1("v")
                fr[:ext] = Codec.parse_ext(body.byteslice(2, ext_len - 2))
                fr[:body] = body.byteslice(ext_len..) || "".b
              end
              results << Codec.decode_reply(fr, raise_error: false)
            else
              results << case type
                         when 0x00 then true
                         when 0x01 then body
                         when 0x02 then body.unpack1("q<")
                         when 0x03 then body.getbyte(0) == 1
                         when 0x04 then nil
                         end
            end
          end
          @buf = buf.byteslice(off..) || "".b
          break if results.size >= count

          @buf += read_chunk(deadline)
        end
        results
      end

      private

      def inflight_cap = @hello ? [@hello.max_inflight_frames, 1].max : 1024
      def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)

      def wrap_tls(sock)
        ctx = OpenSSL::SSL::SSLContext.new
        ctx.min_version = OpenSSL::SSL::TLS1_2_VERSION
        if @tls[:ca] || @tls[:cacertfile]
          ctx.ca_file = @tls[:ca] || @tls[:cacertfile]
          ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
        elsif @tls[:insecure_skip_verify]
          ctx.verify_mode = OpenSSL::SSL::VERIFY_NONE
        else
          ctx.set_default_paths
          ctx.verify_mode = OpenSSL::SSL::VERIFY_PEER
        end
        if @tls[:cert] || @tls[:certfile] # mTLS client certificate
          ctx.cert = OpenSSL::X509::Certificate.new(File.read(@tls[:cert] || @tls[:certfile]))
          ctx.key = OpenSSL::PKey.read(File.read(@tls[:key] || @tls[:keyfile]))
        end
        ssl = OpenSSL::SSL::SSLSocket.new(sock, ctx)
        ssl.hostname = @tls[:server_name] || @host
        ssl.sync_close = true
        ssl.connect
        ssl
      rescue OpenSSL::SSL::SSLError => e
        raise IOError, "TLS: #{e.message}"
      end

      def negotiate!
        body = Codec.hello_body(required: @features_required,
                                client_id: @client_id, client_name: @client_name)
        write_all(Codec.frame(OP[:hello], "".b, body), mutation: false)
        fr = read_frame(monotonic + @hello_timeout, flushed: false, hello: true)
        if fr[:type] == 0x07
          raise Codec.decode_error(fr) # VERSION/FEATURE/... [6,15]
        end
        raise ProtocolError, "HELLO reply type #{fr[:type]}" unless fr[:type] == 0x00

        @hello = Codec.parse_hello_reply(fr[:body])
        raise ProtocolError, "proto_selected #{@hello.proto} != 2" unless @hello.proto == 2
      end

      def auth!
        call(:auth, @auth_token)
      end

      def fallback_to_v1!
        require_relative "../beat" unless defined?(Beat::Client)
        @v1 = Beat::Client.connect(host: @host, port: @port, timeout: @timeout, tls: @tls)
        @protocol_version = 1
        @closed = false
        self
      end

      def close_quietly
        @sock&.close
      rescue StandardError
        nil
      ensure
        @sock = nil
        @closed = true
      end

      def write_all(bytes, mutation:)
        raise ClosedError, "client closed" if @closed || @sock.nil?

        @sock.write(bytes)
      rescue SystemCallError, IOError => e
        state = mutation ? :maybe_committed : :not_executed
        close_quietly
        raise IOError.new("write: #{e.message}", execution_state: state)
      end

      def read_frame(deadline, flushed:, hello: false)
        loop do
          parsed = Codec.parse_frame(@buf, max_body: @hello ? @hello.max_frame_body : MAX_FRAME_BODY)
          if parsed
            fr, used = parsed
            @buf = @buf.byteslice(used..) || "".b
            return fr
          end
          # v1 server answering a v2 HELLO with "-ERR ..." [6]
          if hello && @buf.start_with?("-")
            raise ProtocolError, "server replied v1 error to HELLO (no v2)"
          end

          remaining = deadline - monotonic
          if remaining <= 0
            close_quietly
            raise TimeoutError.new("read timeout",
                                   execution_state: flushed ? :maybe_committed : :not_executed)
          end
          ready = IO.select([@sock], nil, nil, remaining)
          unless ready
            close_quietly
            raise TimeoutError.new("read timeout",
                                   execution_state: flushed ? :maybe_committed : :not_executed)
          end
          begin
            chunk = @sock.readpartial(65_536)
          rescue EOFError, SystemCallError, OpenSSL::SSL::SSLError => e
            close_quietly
            raise IOError.new("read: #{e.message}",
                              execution_state: flushed ? :maybe_committed : :not_executed)
          end
          if chunk.nil? || chunk.empty?
            close_quietly
            raise IOError.new("connection closed by server",
                              execution_state: flushed ? :maybe_committed : :not_executed)
          end
          @buf += chunk.b
        end
      rescue ProtocolError
        close_quietly
        raise
      end

      def stash_push(fr)
        push = Codec.decode_reply(fr)
        @on_push ? @on_push.call(push) : @pushes << push
      end

      def read_reply(cursor: false)
        loop do
          fr = read_frame(monotonic + @timeout, flushed: true)
          if fr[:type] == 0x08
            stash_push(fr)
            next
          end
          return Codec.decode_reply(fr, cursor: cursor)
        end
      end

      def call(name, *args, **opts)
        return v1_call(name, args, opts) if v1?
        return fast_call(name, args) if opts.empty? && FAST_OPS.include?(name)

        wire, cursor = build_op(name, args, opts)
        write_all(wire, mutation: WRITE_OPS.include?(name) || name == :publish)
        return :quiet if opts[:quiet]

        read_reply(cursor: cursor)
      end

      FAST_OPS = %i[get set incr del ping publish].freeze

      # Hot path: inline frame build + inline reply parse, no hash
      # allocation. Falls back to generic decode for ext/push/error.
      def fast_call(name, args)
        raise ClosedError, "client closed" if @closed

        # Single-entry last-frame cache: identical repeat args were
        # already validated; snapshot dups guard against mutation.
        if @last_fast && @last_fast[0] == name && @last_fast[1] == args
          wire = @last_fast[2]
          begin
            @sock.write(wire)
          rescue SystemCallError, IOError => e
            close_quietly
            raise IOError.new("write: #{e.message}", execution_state: :maybe_committed)
          end
          return read_reply_fast
        end

        key = args[0] ? args[0].to_s : "".b
        key = key.b unless key.encoding == Encoding::BINARY
        max_key = @hello ? @hello.max_key : MAX_KEY
        raise InvalidError, "key empty/too long" if name != :ping && (key.empty? || key.bytesize > max_key)

        wire = case name
               when :get, :del, :incr then hot_frame(name, key)
               when :ping
                 payload = args[0] ? args[0].to_s.b : "".b
                 [0x01, 0, 0, payload.bytesize].pack("CCvV") + payload
               when :set
                 val = args[1].to_s
                 val = val.b unless val.encoding == Encoding::BINARY
                 max_val = @hello ? @hello.max_value_to_server : MAX_VALUE
                 raise InvalidError, "value too large" if val.bytesize > max_val

                 hot_set_frame(key, val)
               when :publish
                 msg = args[1].to_s
                 msg = msg.b unless msg.encoding == Encoding::BINARY
                 cap = @hello ? @hello.max_push_payload : 262_144
                 raise InvalidError, "publish payload > max_push_payload" if msg.bytesize > cap

                 hot_publish_frame(key, msg)
               end
        @last_fast = [name, args.map { |a| a.is_a?(String) ? a.dup : a }, wire]
        begin
          @sock.write(wire)
        rescue SystemCallError, IOError => e
          close_quietly
          raise IOError.new("write: #{e.message}", execution_state: :maybe_committed)
        end
        read_reply_fast
      end

      def read_reply_fast
        loop do
          buf = @buf
          if buf.bytesize >= 8
            type = buf.getbyte(0)
            flags = buf.getbyte(1)
            blen = buf.byteslice(4, 4).unpack1("V")
            total = 8 + ((flags & 0x02) != 0 ? 4 : 0) + blen
            if buf.bytesize >= total
              body_off = 8 + ((flags & 0x02) != 0 ? 4 : 0)
              body = buf.byteslice(body_off, blen) || "".b
              @buf = buf.byteslice(total..) || "".b
              if (flags & 0x10) != 0 || type >= 0x05 # ext/array/map/error/push: generic
                fr = { type: type, flags: flags, hint: 0, id: nil,
                       ext: nil, body: body }
                if (flags & 0x10) != 0
                  ext_len = body.unpack1("v")
                  fr[:ext] = Codec.parse_ext(body.byteslice(2, ext_len - 2))
                  fr[:body] = body.byteslice(ext_len..) || "".b
                end
                if type == 0x08
                  stash_push(fr)
                  next
                end
                return Codec.decode_reply(fr)
              end
              return case type
                     when 0x00 then true
                     when 0x01 then body
                     when 0x02 then body.unpack1("q<")
                     when 0x03 then body.getbyte(0) == 1
                     when 0x04 then nil
                     end
            end
          end
          chunk = read_chunk(monotonic + @timeout)
          @buf += chunk
        end
      end

      # Nested-hash frame caches: no [a, b] array key allocation
      # or array hashing on the hot path.
      def hot_set_frame(key, val)
        @hot_set ||= {}
        by_val = @hot_set[key]
        if by_val
          frame = by_val[val]
          return frame if frame
        else
          @hot_set.clear if @hot_set.size >= 4096
          by_val = @hot_set[key] = {}
        end
        by_val.clear if by_val.size >= 4096
        by_val[val] =
          [0x03, 0, key.bytesize, key.bytesize + val.bytesize].pack("CCvV") + key + val
      end

      def hot_publish_frame(channel, msg)
        @hot_pub ||= {}
        by_msg = @hot_pub[channel]
        if by_msg
          frame = by_msg[msg]
          return frame if frame
        else
          @hot_pub.clear if @hot_pub.size >= 4096
          by_msg = @hot_pub[channel] = {}
        end
        by_msg.clear if by_msg.size >= 4096
        by_msg[msg] =
          [0x12, 0, channel.bytesize, channel.bytesize + msg.bytesize].pack("CCvV") + channel + msg
      end

      # Bounded cache of immutable encoded frames for key-only ops.
      def hot_frame(name, key)
        @hot ||= {}
        by_key = @hot[name]
        if by_key
          frame = by_key[key]
          return frame if frame
        else
          by_key = @hot[name] = {}
        end
        by_key.clear if by_key.size >= 4096
        by_key[key] = [OP[name], 0, key.bytesize, key.bytesize].pack("CCvV") + key
      end

      def read_chunk(deadline)
        remaining = deadline - monotonic
        if remaining <= 0
          close_quietly
          raise TimeoutError.new("read timeout", execution_state: :maybe_committed)
        end
        # Blocking readpartial (releases GVL); IO#timeout bounds it.
        # IO.select per read measurably stalls under thread contention.
        if @sock.respond_to?(:timeout=) && (@io_timeout.nil? || (remaining - @io_timeout).abs > 0.5)
          @io_timeout = remaining
          @sock.timeout = remaining
        end
        chunk = @sock.readpartial(65_536)
        if chunk.nil? || chunk.empty?
          close_quietly
          raise IOError.new("connection closed", execution_state: :maybe_committed)
        end
        chunk.b
      rescue IO::TimeoutError
        close_quietly
        raise TimeoutError.new("read timeout", execution_state: :maybe_committed)
      rescue EOFError, SystemCallError, OpenSSL::SSL::SSLError => e
        close_quietly
        raise IOError.new("read: #{e.message}", execution_state: :maybe_committed)
      end

      # Validate + encode one op. Returns [wire, cursor_reply?].
      def build_op(name, args, opts, in_batch: false)
        raise ClosedError, "client closed" if @closed
        if in_batch && %i[hello quit subscribe psubscribe unsubscribe batch].include?(name)
          raise InvalidError, "#{name} illegal inside BATCH [9A]"
        end

        validate_opts!(name, opts)
        key, argbytes, cursor = encode_args(name, args)
        ext = Codec.ext_block(durability: opts[:durability],
                              deadline_ms: opts[:deadline_ms],
                              idempotency_key: opts[:idempotency_key],
                              trace_id: opts[:trace_id])
        [Codec.frame(OP.fetch(name), key, argbytes, quiet: !!opts[:quiet], ext: ext), cursor]
      end

      def validate_opts!(name, opts)
        if opts[:quiet]
          unless WRITE_OPS.include?(name) || name == :publish
            raise InvalidError, "QUIET illegal on #{name} [5]"
          end
          raise FeatureError, "QUIET not negotiated" if @hello && !@hello.feature?(:quiet)
        end
        unless opts[:durability].nil?
          d = opts[:durability]
          raise InvalidError, "durability must be 0..3" unless (0..3).cover?(d)
          if @hello && !@hello.feature?(:durability_levels)
            raise FeatureError, "DURABILITY_LEVELS not negotiated"
          end
          if @hello && d > @hello.max_durability
            raise InvalidError, "durability #{d} > max_durability #{@hello.max_durability}"
          end
        end
        unless opts[:deadline_ms].nil?
          d = opts[:deadline_ms]
          raise InvalidError, "deadline_ms must be 0..600000" unless (0..600_000).cover?(d)
          raise FeatureError, "DEADLINE not negotiated" if @hello && !@hello.feature?(:deadline)
        end
        unless opts[:idempotency_key].nil?
          unless IDEMPOTENT_OPS.include?(name)
            raise InvalidError, "idempotency key illegal on #{name} (single-shard W only) [18]"
          end
          unless opts[:idempotency_key].bytesize == 16
            raise InvalidError, "idempotency_key must be 16 bytes"
          end
          if @hello && !@hello.feature?(:idempotency)
            raise FeatureError, "IDEMPOTENCY not negotiated"
          end
        end
        if opts[:trace_id] && opts[:trace_id].bytesize != 16
          raise InvalidError, "trace_id must be 16 bytes"
        end
        if %i[hset hget hdel hgetall hlen hincrby].include?(name) && @hello && !@hello.feature?(:hash_ops)
          raise FeatureError, "HASH_OPS not negotiated"
        end
        if %i[mget mset].include?(name) && @hello && !@hello.feature?(:mget_mset)
          raise FeatureError, "MGET_MSET not negotiated"
        end
      end

      def check_key!(key, what = "key")
        k = key.to_s.b
        max = @hello ? @hello.max_key : MAX_KEY
        raise InvalidError, "#{what} empty" if k.empty?
        raise InvalidError, "#{what} #{k.bytesize} > max_key #{max}" if k.bytesize > max

        k
      end

      def check_value!(value, what = "value")
        v = value.to_s.b
        max = @hello ? @hello.max_value_to_server : MAX_VALUE
        raise InvalidError, "#{what} #{v.bytesize} > max_value #{max}" if v.bytesize > max

        v
      end

      def member!(m)
        b = m.to_s.b
        raise InvalidError, "member > 65535" if b.bytesize > 65_535

        [b.bytesize].pack("v") + b
      end

      def ttl!(t)
        raise InvalidError, "ttl_ms must be 1..2^31-1 [23]" unless (1..2_147_483_647).cover?(t)

        [t].pack("q<")
      end

      def i64!(n, what)
        raise InvalidError, "#{what} out of i64 range" unless (-2**63...2**63).cover?(n)

        [n].pack("q<")
      end

      def encode_args(name, a)
        case name
        when :ping then ["".b, a[0] ? a[0].to_s.b : "".b, false]
        when :get, :del, :incr, :card, :ttl, :hgetall, :hlen
          [check_key!(a[0]), "".b, false]
        when :set then [check_key!(a[0]), check_value!(a[1]), false]
        when :incrby, :decrby, :setctr then [check_key!(a[0]), i64!(a[1], "delta"), false]
        when :addset, :delset, :hasset then [check_key!(a[0]), member!(a[1]), false]
        when :members, :scan
          count = a[2]
          raise InvalidError, "count must be 1..10000 [16]" unless (1..10_000).cover?(count)

          [check_key!(a[0], name == :scan ? "prefix" : "key"),
           [a[1], count].pack("Q<V"), true]
        when :expire then [check_key!(a[0]), ttl!(a[1]), false]
        when :setex then [check_key!(a[0]), ttl!(a[1]) + check_value!(a[2]), false]
        when :addsetex then [check_key!(a[0]), ttl!(a[1]) + member!(a[2]), false]
        when :publish
          msg = a[1].to_s.b
          cap = @hello ? @hello.max_push_payload : 262_144
          raise InvalidError, "publish payload > max_push_payload #{cap}" if msg.bytesize > cap

          [check_key!(a[0], "channel"), msg, false]
        when :subscribe, :psubscribe then [check_key!(a[0], "channel"), "".b, false]
        when :unsubscribe then [a[0] ? check_key!(a[0], "channel") : "".b, "".b, false]
        when :channels then [a[0] ? check_key!(a[0], "pattern") : "".b, "".b, false]
        when :stats, :quit then ["".b, "".b, false]
        when :auth
          tok = a[0].to_s.b
          raise InvalidError, "auth token > 4096" if tok.bytesize > 4096

          ["".b, tok, false]
        when :cancel then ["".b, [a[0]].pack("V"), false]
        when :hset then [check_key!(a[0]), member!(a[1]) + check_value!(a[2]), false]
        when :hget, :hdel then [check_key!(a[0]), member!(a[1]), false]
        when :hincrby then [check_key!(a[0]), member!(a[1]) + i64!(a[2], "delta"), false]
        when :mget
          keys = a[0].map { |k| check_key!(k) }
          raise InvalidError, "mget count 1..10000" unless (1..10_000).cover?(keys.size)

          ["".b, [keys.size].pack("V") + keys.map { |k| [k.bytesize].pack("v") + k }.join, false]
        when :mset
          pairs = a[0].is_a?(Hash) ? a[0].to_a : a[0]
          raise InvalidError, "mset count 1..10000" unless (1..10_000).cover?(pairs.size)

          body = [pairs.size].pack("V") + pairs.map do |k, v|
            kb = check_key!(k)
            vb = check_value!(v)
            [kb.bytesize].pack("v") + kb + [vb.bytesize].pack("V") + vb
          end.join
          ["".b, body, false]
        else raise InvalidError, "unknown op #{name}"
        end
      end

      # ---- v1 fallback adapter [6]: common ops only, binary rejected ----
      def v1_call(name, args, _opts)
        case name
        when :ping then @v1.ping
        when :get then @v1.get(args[0])
        when :set then @v1.set(args[0], args[1])
        when :del then @v1.del(args[0]) ? 1 : 0
        when :incr then @v1.incr(args[0])
        when :incrby then @v1.incr_by(args[0], args[1])
        when :addset then @v1.add_set(args[0], args[1]); 1
        when :hasset then @v1.has_set(args[0], args[1])
        when :card then @v1.card(args[0])
        when :members then [0, @v1.members(args[0])]
        when :publish then @v1.publish(args[0], args[1])
        else raise InvalidError, "#{name} unavailable on v1 fallback connection"
        end
      rescue Beat::Error => e
        raise IOError.new(e.message, execution_state: :maybe_committed)
      end

      def v1_pipeline(cmds)
        cmds.map { |c| v1_call(c[0], c[1..].reject { |x| x.is_a?(Hash) }, {}) }
      end
    end

    # Bounded pool, exclusive checkout (client is not thread-safe).
    class Pool
      def initialize(size: 16, acquire_timeout: 5.0, **connect_opts)
        @size = size
        @acquire_timeout = acquire_timeout
        @opts = connect_opts
        @idle = []
        @created = 0
        @mutex = Mutex.new
        @cond = ConditionVariable.new
        @waiters = 0
        @closed = false
      end

      def with
        c = checkout
        begin
          yield c
        ensure
          c.closed? ? discard(c) : checkin(c)
        end
      end

      # Direct ops: checkout + op + checkin, no block layer.
      def get(key, **opts)
        c = checkout
        begin
          c.get(key, **opts)
        ensure
          c.closed? ? discard(c) : checkin(c)
        end
      end

      def set(key, value, **opts)
        c = checkout
        begin
          c.set(key, value, **opts)
        ensure
          c.closed? ? discard(c) : checkin(c)
        end
      end

      def incr(key, **opts)
        c = checkout
        begin
          c.incr(key, **opts)
        ensure
          c.closed? ? discard(c) : checkin(c)
        end
      end

      def checkout
        deadline = nil # only computed once we actually have to wait
        @mutex.synchronize do
          loop do
            raise ClosedError, "pool closed" if @closed
            return @idle.pop unless @idle.empty?
            if @created < @size
              @created += 1
              break
            end
            deadline ||= Process.clock_gettime(Process::CLOCK_MONOTONIC) +
                         @acquire_timeout
            remaining = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
            raise TimeoutError, "pool acquire timeout" if remaining <= 0

            @waiters += 1
            begin
              @cond.wait(@mutex, remaining)
            ensure
              @waiters -= 1
            end
          end
        end
        begin
          Client.connect(**@opts)
        rescue StandardError
          @mutex.synchronize do
            @created -= 1
            @cond.signal if @waiters.positive?
          end
          raise
        end
      end

      def checkin(c)
        @mutex.synchronize do
          if @closed
            @created -= 1
            c.close
          else
            @idle << c
          end
          @cond.signal if @waiters.positive?
        end
      end

      def close
        idle = @mutex.synchronize do
          @closed = true
          @cond.broadcast
          @idle.tap { @idle = [] }
        end
        idle.each(&:close)
        nil
      end

      private

      def discard(c)
        c.close
        @mutex.synchronize do
          @created -= 1
          @cond.signal if @waiters.positive?
        end
      end
    end
  end
end
