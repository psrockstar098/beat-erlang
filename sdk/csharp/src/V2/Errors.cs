using System;
using System.Collections.Generic;

namespace Beat.V2
{
    /// <summary>
    /// Execution-state contract (spec section 22): the vocabulary SDK
    /// retry logic keys on. MAYBE_COMMITTED mutations are never
    /// auto-retried; retryable never overrides execution state.
    /// </summary>
    public enum ExecutionState
    {
        NotExecuted = 0,
        MaybeCommitted = 1,
        ExecutedPartial = 2,
        ExecutedFailed = 3,
    }

    /// <summary>Base BEAT v2 error; every error carries execution state.</summary>
    public class BeatV2Exception : Exception
    {
        public ExecutionState ExecutionState { get; }

        public BeatV2Exception(string message, ExecutionState state)
            : base(message)
        {
            ExecutionState = state;
        }

        public bool MaybeCommitted => ExecutionState == ExecutionState.MaybeCommitted;
        public virtual bool Retryable => false;
    }

    /// <summary>Client-side validation; nothing was sent.</summary>
    public sealed class InvalidException : BeatV2Exception
    {
        public InvalidException(string m) : base(m, ExecutionState.NotExecuted) { }
    }

    /// <summary>Feature not negotiated in HELLO (spec 15); nothing sent.</summary>
    public sealed class FeatureException : BeatV2Exception
    {
        public FeatureException(string m) : base(m, ExecutionState.NotExecuted) { }
    }

    public sealed class ClosedException : BeatV2Exception
    {
        public ClosedException(string m) : base(m, ExecutionState.NotExecuted) { }
    }

    /// <summary>Framing violation; connection closed, no resync (spec 3.1).</summary>
    public sealed class ProtocolException : BeatV2Exception
    {
        public ProtocolException(string m) : base(m, ExecutionState.MaybeCommitted) { }
    }

    public sealed class IoException : BeatV2Exception
    {
        public IoException(string m, ExecutionState s) : base(m, s) { }
    }

    public sealed class TimeoutException : BeatV2Exception
    {
        public TimeoutException(string m, ExecutionState s) : base(m, s) { }
    }

    /// <summary>Structured server ERROR reply (spec 22).</summary>
    public sealed class ServerException : BeatV2Exception
    {
        public int Code { get; }
        public IReadOnlyDictionary<string, object> Details { get; }
        private readonly bool _retryable;

        public ServerException(int code, ExecutionState state, bool retryable,
                               string message,
                               IReadOnlyDictionary<string, object> details)
            : base(Name(code) + ": " + message, state)
        {
            Code = code;
            _retryable = retryable;
            Details = details;
        }

        public string ErrorName => Name(Code);

        /// <summary>MSET/BATCH partial: positions definitely applied.</summary>
        public int? AppliedCount =>
            Details.TryGetValue("applied_count", out var v) && v is int i ? i : (int?)null;

        /// <summary>MSET partial outcome bitmap, LSB-first (spec 17).</summary>
        public byte[] OutcomeBitmap =>
            Details.TryGetValue("outcome_bitmap", out var v) && v is byte[] b ? b : null;

        public override bool Retryable => _retryable && !MaybeCommitted;

        public static string Name(int code)
        {
            switch (code)
            {
                case 1: return "MALFORMED";
                case 2: return "UNKNOWN_OP";
                case 3: return "UNKNOWN_EXTENSION";
                case 4: return "VERSION";
                case 5: return "FEATURE";
                case 6: return "NOT_NEGOTIATED";
                case 7: return "ALREADY_NEGOTIATED";
                case 8: return "UNAUTHENTICATED";
                case 9: return "FORBIDDEN";
                case 10: return "TOO_LARGE";
                case 11: return "OVERLOADED";
                case 12: return "DEADLINE_EXCEEDED";
                case 13: return "CANCELLED";
                case 14: return "TYPE_ERROR";
                case 15: return "OVERFLOW";
                case 16: return "IDEMPOTENCY_CONFLICT";
                case 17: return "IN_PROGRESS";
                case 18: return "DURABILITY_UNSUPPORTED";
                case 19: return "CURSOR_EXPIRED";
                case 20: return "UNAVAILABLE";
                case 21: return "INTERNAL";
                default: return "UNKNOWN_" + code;
            }
        }
    }
}
