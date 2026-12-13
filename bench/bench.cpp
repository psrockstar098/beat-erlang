// beat-erlang benchmark harness — C++17, stdlib + POSIX only.
//
// C++ because the previous load generator was the bottleneck: ramp
// ops/s measured the client, not the server. Measurement semantics
// are preserved from the previous harness so results stay comparable:
//
//   * same deterministic workload (mixed rotation / ping), one request
//     at a time per connection by default (--pipeline N to change,
//     labelled in output when not 1);
//   * ramp mode: cumulative connection levels, batches of 500 connects
//     with a 15 s batch deadline, per-level held/ops/p50/p99/RSS/
//     connect+measure errors with client-vs-server classification,
//     ceiling report;
//   * fixed mode: N connections, reconnect on failure, peak held;
//   * kill-test and failover checks with the same JSON fields;
//   * compare mode: zig-single, zig-multi, zig-uring, zig-vm, Erlang
//     sequentially with
//     identical parameters, results/<stamp>.json + .md, exit 2 if any
//     impl is skipped/errored (no hollow green);
//   * server RSS from /proc (VmHWM peak, VmRSS current), fd soft limit
//     raised toward hard, ephemeral-port range reported.
//
// What changed: the client is epoll-based with multiple threads
// (--client-threads, default CPU count), so it stops being the limit.
// Client and server CPU seconds are reported per level as evidence.
// Headline ramp (Dominic, 2026-12-12): 1k/5k/10k/30k/50k/80k/
// 100k/150k/200k/350k. 350k sits below the ~400k-held connect
// cliff measured on the CI runner, so a held 350k level is a
// measured result, not a wall attempt. Measure window: 2 s at
// levels below 50k, --duration (5 s in CI) at 50k and above —
// identical for every impl, recorded per level as
// measure_duration_s, so 10 levels x 4 impls fit the CI budget;
// one source IP caps ~28k ephemeral ports per destination, so the
// client auto-binds across 127/8 loopback aliases above 20k
// connections (--source-ips / --source-ip-base to override), which
// is what makes 50k+ from one machine possible at all.
//
// Open-loop mode (--rate R offered ops/s, or --rate-per-conn X for
// R = X * held target per level) fixes the closed-loop coordinated
// omission: requests are scheduled at intended send times
// (start + i/R) whether or not earlier replies have arrived, so a
// server stall shows up as latency instead of silently reducing
// the offered load. Per level it reports offered / sent /
// completed / late (send lag > --late-ms) / dropped (no idle
// connection, stale beyond --max-lag-ms, or send error), send lag
// (actual - intended), service latency (reply - actual send, the
// legacy p50_ms/p99_ms fields) and corrected latency
// (reply - intended). All latencies go through a log-bucket
// histogram (0.5% buckets, every completed op counted, no
// reservoir sample), so p99.9 is measured, not sampled away.
// Closed-loop remains the default for comparability with earlier
// runs; its corrected latency equals service latency by
// construction and is labelled load_mode=closed_loop.
//
// Usage:
//   bench compare [--ramp A,B,C] [--connections N] [--duration S]
//                 [--workload mixed|ping] [--pipeline N]
//                 [--rate R | --rate-per-conn X]
//                 [--late-ms M] [--max-lag-ms M]
//   bench run --impl zig|erlang|dryrun [--ramp A,B,C]
//             [--connections N] [--duration S] [--port P]
//             --data-dir D [--workload W] [--workers W] [--vm] [--uring]
//             [--kill-test] [--failover] [--out FILE]
//             [--rate R | --rate-per-conn X] [--late-ms M]
//             [--max-lag-ms M]  (open-loop; with --connections and
//             no --ramp, runs as a single held level)
//   bench dryrun-server --port P --data-dir D   (reference server)
//
// Exit codes: 0 ok, 2 impl not built / bad arguments, 1 harness error.

#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <fcntl.h>
#include <fstream>
#include <iostream>
#include <limits.h>
#include <map>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include <atomic>
#include <algorithm>

namespace {

constexpr long kMaxConnections = 1000000;

// ------------------------------------------------------------------ utils

double now_s() {
  using namespace std::chrono;
  return duration_cast<duration<double>>(steady_clock::now().time_since_epoch())
      .count();
}

void sleep_s(double s) {
  if (s > 0) std::this_thread::sleep_for(std::chrono::duration<double>(s));
}

double round_to(double v, int decimals) {
  double f = std::pow(10.0, decimals);
  return std::round(v * f) / f;
}

// Format like str(round(v, d)): shortest decimal, always a
// fractional part ("57859.0", "23.695", "17.0").
std::string fmt_py(double v) {
  char buf[64];
  std::snprintf(buf, sizeof(buf), "%.10g", v);
  std::string s = buf;
  if (s.find_first_of(".eEnN") == std::string::npos) s += ".0";
  return s;
}

std::string trim(const std::string& s) {
  size_t a = s.find_first_not_of(" \t\r\n");
  if (a == std::string::npos) return "";
  size_t b = s.find_last_not_of(" \t\r\n");
  return s.substr(a, b - a + 1);
}

std::string to_upper(std::string s) {
  for (char& c : s) c = static_cast<char>(std::toupper((unsigned char)c));
  return s;
}

std::string to_lower(std::string s) {
  for (char& c : s) c = static_cast<char>(std::tolower((unsigned char)c));
  return s;
}

bool read_file(const std::string& path, std::string& out) {
  std::ifstream f(path, std::ios::binary);
  if (!f) return false;
  std::ostringstream ss;
  ss << f.rdbuf();
  out = ss.str();
  return true;
}

bool path_exists(const std::string& path) {
  struct stat st;
  return ::stat(path.c_str(), &st) == 0;
}

std::string exe_dir() {
  char buf[PATH_MAX];
  ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
  if (n <= 0) return ".";
  buf[n] = '\0';
  std::string p = buf;
  size_t slash = p.rfind('/');
  return slash == std::string::npos ? "." : p.substr(0, slash);
}

std::string expand_path(const std::string& path, const std::string& root) {
  std::string p = path;
  if (!p.empty() && p[0] == '~' && (p.size() == 1 || p[1] == '/')) {
    const char* home = std::getenv("HOME");
    if (home) p = std::string(home) + p.substr(1);
  }
  // $VAR expansion (simple, like os.path.expandvars for our templates)
  std::string out;
  for (size_t i = 0; i < p.size();) {
    if (p[i] == '$' && i + 1 < p.size() &&
        (std::isalpha((unsigned char)p[i + 1]) || p[i + 1] == '_')) {
      size_t j = i + 1;
      while (j < p.size() &&
             (std::isalnum((unsigned char)p[j]) || p[j] == '_'))
        ++j;
      const char* v = std::getenv(p.substr(i + 1, j - i - 1).c_str());
      out += v ? v : p.substr(i, j - i);
      i = j;
    } else {
      out += p[i++];
    }
  }
  if (out.empty() || out[0] != '/') out = root + "/" + out;
  return out;
}

// Minimal shlex.split equivalent (whitespace, single/double quotes,
// backslash escapes) — config command templates are simple.
std::vector<std::string> shlex_split(const std::string& s) {
  std::vector<std::string> out;
  std::string cur;
  bool in_token = false;
  char quote = 0;
  for (size_t i = 0; i < s.size(); ++i) {
    char c = s[i];
    if (quote) {
      if (c == quote) {
        quote = 0;
      } else if (c == '\\' && quote == '"' && i + 1 < s.size()) {
        cur += s[++i];
      } else {
        cur += c;
      }
      in_token = true;
    } else if (c == '\'' || c == '"') {
      quote = c;
      in_token = true;
    } else if (c == '\\' && i + 1 < s.size()) {
      cur += s[++i];
      in_token = true;
    } else if (std::isspace((unsigned char)c)) {
      if (in_token) {
        out.push_back(cur);
        cur.clear();
        in_token = false;
      }
    } else {
      cur += c;
      in_token = true;
    }
  }
  if (in_token) out.push_back(cur);
  return out;
}

std::string replace_all(std::string s, const std::string& from,
                        const std::string& to) {
  size_t pos = 0;
  while ((pos = s.find(from, pos)) != std::string::npos) {
    s.replace(pos, from.size(), to);
    pos += to.size();
  }
  return s;
}

void mkdir_p(const std::string& path) {
  std::string cur;
  size_t i = 0;
  if (!path.empty() && path[0] == '/') {
    cur = "/";
    i = 1;
  }
  while (i <= path.size()) {
    size_t slash = path.find('/', i);
    std::string part = path.substr(i, slash == std::string::npos
                                           ? std::string::npos
                                           : slash - i);
    if (!part.empty() && part != ".") {
      if (!cur.empty() && cur.back() != '/') cur += "/";
      cur += part;
      ::mkdir(cur.c_str(), 0777);
    }
    if (slash == std::string::npos) break;
    i = slash + 1;
  }
}

// ------------------------------------------------------------------- JSON

struct Json {
  enum Type { Null, Bool, Int, Double, String, Array, Object } type = Null;
  bool b = false;
  long long i = 0;
  double d = 0;
  std::string s;
  std::vector<Json> arr;
  std::vector<std::pair<std::string, Json>> obj;

  Json() = default;
  Json(std::nullptr_t) {}
  Json(bool v) : type(Bool), b(v) {}
  Json(int v) : type(Int), i(v) {}
  Json(long v) : type(Int), i(v) {}
  Json(long long v) : type(Int), i(v) {}
  Json(size_t v) : type(Int), i((long long)v) {}
  Json(double v) : type(Double), d(v) {}
  Json(const char* v) : type(String), s(v) {}
  Json(const std::string& v) : type(String), s(v) {}

  static Json array() {
    Json j;
    j.type = Array;
    return j;
  }
  static Json object() {
    Json j;
    j.type = Object;
    return j;
  }
  void set(const std::string& key, Json value) {
    for (auto& kv : obj)
      if (kv.first == key) {
        kv.second = std::move(value);
        return;
      }
    obj.emplace_back(key, std::move(value));
  }
  const Json* get(const std::string& key) const {
    if (type != Object) return nullptr;
    for (const auto& kv : obj)
      if (kv.first == key) return &kv.second;
    return nullptr;
  }
  std::string as_string(const std::string& fallback = "") const {
    return type == String ? s : fallback;
  }
  double as_double(double fallback = 0) const {
    if (type == Double) return d;
    if (type == Int) return (double)i;
    return fallback;
  }
  bool is_null() const { return type == Null; }

  std::string dump(int indent = -1) const {
    std::string out;
    dump_into(out, indent, 0);
    return out;
  }

 private:
  static void dump_string(std::string& out, const std::string& s) {
    out += '"';
    for (size_t k = 0; k < s.size();) {
      unsigned char c = s[k];
      switch (c) {
        case '"': out += "\\\""; ++k; continue;
        case '\\': out += "\\\\"; ++k; continue;
        case '\n': out += "\\n"; ++k; continue;
        case '\r': out += "\\r"; ++k; continue;
        case '\t': out += "\\t"; ++k; continue;
        case '\b': out += "\\b"; ++k; continue;
        case '\f': out += "\\f"; ++k; continue;
        default: break;
      }
      if (c < 0x20) {
        char buf[8];
        std::snprintf(buf, sizeof(buf), "\\u%04x", c);
        out += buf;
        ++k;
      } else if (c < 0x80) {
        out += (char)c;
        ++k;
      } else {
        // Decode UTF-8, emit \uXXXX like ensure_ascii.
        uint32_t cp = 0;
        int len = (c >= 0xF0) ? 4 : (c >= 0xE0) ? 3 : 2;
        if (k + len > s.size()) len = 1;
        if (len == 1) {
          cp = c;
        } else {
          cp = c & (0x7F >> len);
          for (int m = 1; m < len; ++m)
            cp = (cp << 6) | (s[k + m] & 0x3F);
        }
        char buf[16];
        if (cp > 0xFFFF) {
          uint32_t v = cp - 0x10000;
          std::snprintf(buf, sizeof(buf), "\\u%04x\\u%04x",
                        0xD800 + (v >> 10), 0xDC00 + (v & 0x3FF));
        } else {
          std::snprintf(buf, sizeof(buf), "\\u%04x", cp);
        }
        out += buf;
        k += len;
      }
    }
    out += '"';
  }

  void dump_into(std::string& out, int indent, int level) const {
    switch (type) {
      case Null: out += "null"; return;
      case Bool: out += b ? "true" : "false"; return;
      case Int: out += std::to_string(i); return;
      case Double: out += fmt_py(d); return;
      case String: dump_string(out, s); return;
      case Array: {
        if (arr.empty()) {
          out += "[]";
          return;
        }
        out += "[";
        for (size_t k = 0; k < arr.size(); ++k) {
          if (k) out += ",";
          if (indent >= 0) out += "\n" + std::string(indent * (level + 1), ' ');
          arr[k].dump_into(out, indent, level + 1);
        }
        if (indent >= 0) out += "\n" + std::string(indent * level, ' ');
        out += "]";
        return;
      }
      case Object: {
        if (obj.empty()) {
          out += "{}";
          return;
        }
        out += "{";
        for (size_t k = 0; k < obj.size(); ++k) {
          if (k) out += ",";
          if (indent >= 0) out += "\n" + std::string(indent * (level + 1), ' ');
          dump_string(out, obj[k].first);
          out += ": ";
          obj[k].second.dump_into(out, indent, level + 1);
        }
        if (indent >= 0) out += "\n" + std::string(indent * level, ' ');
        out += "}";
        return;
      }
    }
  }
};

struct JsonParser {
  const char* p;
  const char* end;
  bool ok = true;

  void ws() {
    while (p < end && std::isspace((unsigned char)*p)) ++p;
  }
  bool eat(char c) {
    ws();
    if (p < end && *p == c) {
      ++p;
      return true;
    }
    return false;
  }
  Json parse_value() {
    ws();
    if (p >= end) {
      ok = false;
      return Json();
    }
    switch (*p) {
      case '{': return parse_object();
      case '[': return parse_array();
      case '"': return Json(parse_string());
      case 't':
        if (match("true")) return Json(true);
        break;
      case 'f':
        if (match("false")) return Json(false);
        break;
      case 'n':
        if (match("null")) return Json();
        break;
      default: return parse_number();
    }
    ok = false;
    return Json();
  }
  bool match(const char* lit) {
    size_t n = std::strlen(lit);
    if ((size_t)(end - p) >= n && std::strncmp(p, lit, n) == 0) {
      p += n;
      return true;
    }
    return false;
  }
  Json parse_object() {
    Json j = Json::object();
    ++p;  // {
    if (eat('}')) return j;
    while (true) {
      ws();
      if (p >= end || *p != '"') {
        ok = false;
        return j;
      }
      std::string key = parse_string();
      if (!eat(':')) {
        ok = false;
        return j;
      }
      j.set(key, parse_value());
      if (eat('}')) return j;
      if (!eat(',')) {
        ok = false;
        return j;
      }
    }
  }
  Json parse_array() {
    Json j = Json::array();
    ++p;  // [
    if (eat(']')) return j;
    while (true) {
      j.arr.push_back(parse_value());
      if (eat(']')) return j;
      if (!eat(',')) {
        ok = false;
        return j;
      }
    }
  }
  std::string parse_string() {
    std::string out;
    ++p;  // opening quote
    while (p < end && *p != '"') {
      char c = *p++;
      if (c == '\\' && p < end) {
        char e = *p++;
        switch (e) {
          case 'n': out += '\n'; break;
          case 't': out += '\t'; break;
          case 'r': out += '\r'; break;
          case 'b': out += '\b'; break;
          case 'f': out += '\f'; break;
          case '/': out += '/'; break;
          case '\\': out += '\\'; break;
          case '"': out += '"'; break;
          case 'u': {
            if (end - p < 4) {
              ok = false;
              break;
            }
            uint32_t cp = (uint32_t)std::strtoul(
                std::string(p, p + 4).c_str(), nullptr, 16);
            p += 4;
            if (cp >= 0xD800 && cp <= 0xDBFF && end - p >= 6 &&
                p[0] == '\\' && p[1] == 'u') {
              uint32_t lo = (uint32_t)std::strtoul(
                  std::string(p + 2, p + 6).c_str(), nullptr, 16);
              if (lo >= 0xDC00 && lo <= 0xDFFF) {
                cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00);
                p += 6;
              }
            }
            if (cp < 0x80) {
              out += (char)cp;
            } else if (cp < 0x800) {
              out += (char)(0xC0 | (cp >> 6));
              out += (char)(0x80 | (cp & 0x3F));
            } else if (cp < 0x10000) {
              out += (char)(0xE0 | (cp >> 12));
              out += (char)(0x80 | ((cp >> 6) & 0x3F));
              out += (char)(0x80 | (cp & 0x3F));
            } else {
              out += (char)(0xF0 | (cp >> 18));
              out += (char)(0x80 | ((cp >> 12) & 0x3F));
              out += (char)(0x80 | ((cp >> 6) & 0x3F));
              out += (char)(0x80 | (cp & 0x3F));
            }
            break;
          }
          default: out += e; break;
        }
      } else {
        out += c;
      }
    }
    if (p < end) ++p;  // closing quote
    return out;
  }
  Json parse_number() {
    const char* start = p;
    if (p < end && *p == '-') ++p;
    bool is_double = false;
    while (p < end && (std::isdigit((unsigned char)*p) || *p == '.' ||
                       *p == 'e' || *p == 'E' || *p == '+' || *p == '-')) {
      if (*p == '.' || *p == 'e' || *p == 'E') is_double = true;
      ++p;
    }
    std::string num(start, p);
    if (num.empty() || num == "-") {
      ok = false;
      return Json();
    }
    if (is_double) return Json(std::strtod(num.c_str(), nullptr));
    return Json((long long)std::strtoll(num.c_str(), nullptr, 10));
  }
};

bool parse_json(const std::string& text, Json& out) {
  JsonParser parser{text.data(), text.data() + text.size(), true};
  out = parser.parse_value();
  return parser.ok;
}

// ------------------------------------------------------- fd limit / ports

Json raise_fd_limit() {
  Json result = Json::object();
  result.set("soft_before", Json());
  result.set("soft_after", Json());
  result.set("hard", Json());
  result.set("raised", Json(false));
  result.set("error", Json());
  struct rlimit rl;
  if (::getrlimit(RLIMIT_NOFILE, &rl) != 0) {
    result.set("error",
               Json(std::string("OSError: ") + std::strerror(errno)));
    return result;
  }
  auto as_py = [](rlim_t v) -> Json {
    if (v == RLIM_INFINITY) return Json(-1LL);
    return Json((long long)v);
  };
  result.set("soft_before", as_py(rl.rlim_cur));
  result.set("soft_after", as_py(rl.rlim_cur));
  result.set("hard", as_py(rl.rlim_max));
  // previous harness raised soft->hard only when hard was finite. When
  // hard is unlimited, raise soft to a sane cap instead of leaving it
  // at the default (needed for large ramps on tuned hosts).
  rlim_t target = rl.rlim_cur;
  if (rl.rlim_max == RLIM_INFINITY) {
    target = std::max<rlim_t>(rl.rlim_cur, 1048576);
  } else if (rl.rlim_cur < rl.rlim_max) {
    target = rl.rlim_max;
  }
  if (target > rl.rlim_cur) {
    struct rlimit want = rl;
    want.rlim_cur = target;
    if (::setrlimit(RLIMIT_NOFILE, &want) == 0) {
      struct rlimit after;
      if (::getrlimit(RLIMIT_NOFILE, &after) == 0) {
        result.set("soft_after", as_py(after.rlim_cur));
        result.set("raised", Json(after.rlim_cur > rl.rlim_cur));
      }
    } else {
      result.set("error",
                 Json(std::string("OSError: ") + std::strerror(errno)));
    }
  }
  return result;
}

Json ephemeral_port_range() {
  std::string text;
  if (!read_file("/proc/sys/net/ipv4/ip_local_port_range", text))
    return Json();
  long low = 0, high = 0;
  if (std::sscanf(text.c_str(), "%ld %ld", &low, &high) != 2) return Json();
  Json j = Json::object();
  j.set("low", Json(low));
  j.set("high", Json(high));
  j.set("count", Json(high - low + 1));
  return j;
}

// ------------------------------------------------------------ error kinds

struct ErrorCounts {
  long total = 0;
  long client = 0, server = 0, ambiguous = 0;
  std::map<std::string, long> by_category;

  void add(const std::string& side, const std::string& category,
           long count = 1) {
    total += count;
    if (side == "client")
      client += count;
    else if (side == "server")
      server += count;
    else
      ambiguous += count;
    by_category[category] += count;
  }
  void merge(const ErrorCounts& other) {
    total += other.total;
    client += other.client;
    server += other.server;
    ambiguous += other.ambiguous;
    for (const auto& kv : other.by_category) by_category[kv.first] += kv.second;
  }
  Json as_dict() const {
    Json j = Json::object();
    j.set("total", Json(total));
    Json sides = Json::object();
    sides.set("client", Json(client));
    sides.set("server", Json(server));
    sides.set("ambiguous", Json(ambiguous));
    j.set("by_side", sides);
    Json cats = Json::object();
    for (const auto& kv : by_category) cats.set(kv.first, Json(kv.second));
    j.set("by_category", cats);
    return j;
  }
};

// Same classification tables as the previous harness: label failures as
// client, server, or ambiguous instead of blaming the server whenever
// a target cannot be reached.
std::pair<std::string, std::string> classify_error(int err_no,
                                                   const std::string& phase,
                                                   bool server_alive,
                                                   bool timeout = false) {
  if (!server_alive) return {"server", "server_process_exited"};
  if (timeout) return {"ambiguous", phase + "_timeout"};
  switch (err_no) {
    case EMFILE: return {"client", "client_fd_limit"};
    case ENFILE: return {"client", "client_system_fd_limit"};
    case EADDRNOTAVAIL:
      return {"client", "client_ephemeral_port_exhaustion"};
    case EADDRINUSE: return {"client", "client_local_address_in_use"};
    case ENOBUFS: return {"client", "client_kernel_buffer_exhaustion"};
    case ENOMEM: return {"client", "client_memory_exhaustion"};
    case ECONNREFUSED: return {"server", "server_connection_refused"};
    case ECONNRESET: return {"server", "server_connection_reset"};
    case EPIPE: return {"server", "server_connection_closed"};
    case ECONNABORTED: return {"server", "server_connection_aborted"};
    case ETIMEDOUT: return {"ambiguous", phase + "_timeout"};
    default: break;
  }
  const char* name = err_no ? ::strerrorname_np(err_no) : nullptr;
  std::string cat = phase + "_" +
                    (name ? to_lower(name) : std::string("unknown"));
  return {"ambiguous", cat};
}

// ---------------------------------------------------------------- workload

// Deterministic per-worker command sequence, identical to the previous
// harness (no randomness). One command per step.
std::string workload_command(long worker_id, long step,
                             const std::string& workload) {
  if (workload == "ping") return "PING";
  std::string key =
      "k" + std::to_string(worker_id) + ":" + std::to_string(step % 50);
  switch (step % 8) {
    case 0: return "PING";
    case 1: return "SET " + key + " v" + std::to_string(step);
    case 2: return "GET " + key;
    case 3: return "INCR cnt" + std::to_string(worker_id);
    case 4:
      return "ADDSET s" + std::to_string(worker_id) + " m" +
             std::to_string(step % 10);
    case 5:
      return "HASSET s" + std::to_string(worker_id) + " m" +
             std::to_string(step % 10);
    case 6: return "GET " + key;
    default: return "PING";
  }
}

// ------------------------------------------------------------- /proc bits

bool read_rss_mb(pid_t pid, const char* field, double& out_mb) {
  std::string text;
  if (!read_file("/proc/" + std::to_string(pid) + "/status", text))
    return false;
  std::string needle = std::string(field) + ":";
  size_t pos = text.find(needle);
  if (pos == std::string::npos) return false;
  long kb = std::strtol(text.c_str() + pos + needle.size(), nullptr, 10);
  out_mb = kb / 1024.0;
  return true;
}

bool read_cpu_s(pid_t pid, double& out_s) {
  std::string text;
  if (!read_file("/proc/" + std::to_string(pid) + "/stat", text))
    return false;
  // comm may contain spaces/parens; fields after the last ')'.
  size_t close = text.rfind(')');
  if (close == std::string::npos) return false;
  std::istringstream ss(text.substr(close + 1));
  std::string field;
  long long utime = 0, stime = 0;
  // After comm: state is field 3 overall; utime=14, stime=15.
  for (int idx = 3; idx <= 15 && (ss >> field); ++idx) {
    if (idx == 14) utime = std::strtoll(field.c_str(), nullptr, 10);
    if (idx == 15) stime = std::strtoll(field.c_str(), nullptr, 10);
  }
  long ticks = ::sysconf(_SC_CLK_TCK);
  if (ticks <= 0) return false;
  out_s = (double)(utime + stime) / (double)ticks;
  return true;
}

double self_cpu_s() {
  struct rusage ru;
  if (::getrusage(RUSAGE_SELF, &ru) != 0) return 0;
  return ru.ru_utime.tv_sec + ru.ru_utime.tv_usec / 1e6 +
         ru.ru_stime.tv_sec + ru.ru_stime.tv_usec / 1e6;
}

}  // namespace

namespace {

// ------------------------------------------------------------------ config

struct BenchConfig {
  std::string bench_dir;  // directory containing config.json
  std::string root;       // repo root (parent of bench/)
  Json json;

  static bool load(BenchConfig& cfg, std::string& err) {
    std::vector<std::string> candidates = {
        exe_dir() + "/config.json",
        "bench/config.json",
        "config.json",
    };
    for (const std::string& path : candidates) {
      std::string text;
      if (!read_file(path, text)) continue;
      if (!parse_json(text, cfg.json)) {
        err = "cannot parse " + path;
        return false;
      }
      char resolved[PATH_MAX];
      std::string dir = path.substr(0, path.rfind('/'));
      if (dir.empty()) dir = ".";
      if (::realpath(dir.c_str(), resolved)) dir = resolved;
      cfg.bench_dir = dir;
      size_t slash = dir.rfind('/');
      cfg.root = slash == std::string::npos ? "." : dir.substr(0, slash);
      if (cfg.root.empty()) cfg.root = "/";
      return true;
    }
    err = "bench/config.json not found (looked beside the binary and "
          "in ./bench)";
    return false;
  }

  const Json* impl_entry(const std::string& impl) const {
    return json.get(impl);
  }
  const Json* defaults() const { return json.get("defaults"); }
};

// --------------------------------------------------------- server process

class Server {
 public:
  Server(const BenchConfig& cfg, std::string impl, int port,
         std::string data_dir, std::string peers = "",
         std::string workers = "", bool has_workers = false,
         std::string extra_args = "")
      : impl_(std::move(impl)), port_(port), data_dir_(std::move(data_dir)) {
    const Json* entry = cfg.impl_entry(impl_);
    std::string raw = entry ? entry->get("command")->as_string() : "";
    raw = replace_all(raw, "{port}", std::to_string(port_));
    raw = replace_all(raw, "{data_dir}", data_dir_);
    raw = replace_all(raw, "{root}", cfg.root);
    if (!peers.empty()) raw += " --peers " + peers;
    if (has_workers && impl_ == "zig") raw += " --workers " + workers;
    if (!extra_args.empty() && impl_ == "zig") raw += " " + extra_args;
    for (const std::string& tok : shlex_split(raw)) {
      // Leading VAR=value tokens become environment for the child
      // (e.g. ERL_FLAGS="+Q 1048576" so Erlang's port limit does not
      // cap the 50k+ ramp before the server itself does).
      if (argv_.empty()) {
        size_t eq = tok.find('=');
        if (eq != std::string::npos && eq > 0 &&
            tok.find('/') > eq &&
            std::all_of(tok.begin(), tok.begin() + eq, [](char c) {
              return std::isupper((unsigned char)c) || c == '_' ||
                     std::isdigit((unsigned char)c);
            })) {
          env_.emplace_back(tok.substr(0, eq), tok.substr(eq + 1));
          continue;
        }
      }
      argv_.push_back(tok.find('/') != std::string::npos
                          ? expand_path(tok, cfg.root)
                          : tok);
    }
  }

  ~Server() { stop(); }

  int port() const { return port_; }
  // Server stdout/stderr lines matching a needle (serving-path
  // evidence: io_uring active vs epoll fallback must never be
  // mislabeled in results).
  std::string log_evidence() {
    std::lock_guard<std::mutex> lock(lines_mu_);
    std::string out;
    for (const std::string& line : lines_) {
      if (line.find("io_uring") != std::string::npos ||
          line.find("falling back") != std::string::npos ||
          line.find("listening on") != std::string::npos) {
        if (!out.empty()) out += " | ";
        out += line;
      }
    }
    return out;
  }
  pid_t pid() const { return pid_; }

  bool alive() {
    if (pid_ <= 0) return false;
    if (exited_) return false;
    int status = 0;
    pid_t r = ::waitpid(pid_, &status, WNOHANG);
    if (r == pid_) {
      exited_ = true;
      exit_status_ = status;
      return false;
    }
    return true;
  }

  // Throws std::runtime_error with the server's stdout on failure,
  // failing fast if the server exits early (same as previous harness).
  void start(double timeout_s = 30) {
    mkdir_p(data_dir_);
    int pipefd[2];
    if (::pipe(pipefd) != 0)
      throw std::runtime_error(std::string("pipe: ") + std::strerror(errno));
    pid_t pid = ::fork();
    if (pid < 0)
      throw std::runtime_error(std::string("fork: ") + std::strerror(errno));
    if (pid == 0) {
      ::dup2(pipefd[1], STDOUT_FILENO);
      ::dup2(pipefd[1], STDERR_FILENO);
      ::close(pipefd[0]);
      ::close(pipefd[1]);
      for (const auto& kv : env_)
        ::setenv(kv.first.c_str(), kv.second.c_str(), 1);
      std::vector<char*> cargv;
      for (auto& a : argv_) cargv.push_back(a.data());
      cargv.push_back(nullptr);
      ::execvp(cargv[0], cargv.data());
      std::fprintf(stderr, "exec %s failed: %s\n", cargv[0],
                   std::strerror(errno));
      _exit(127);
    }
    ::close(pipefd[1]);
    pid_ = pid;
    exited_ = false;
    ready_ = false;
    {
      std::lock_guard<std::mutex> lock(lines_mu_);
      lines_.clear();
    }
    reader_stop_ = false;
    int read_fd = pipefd[0];
    reader_ = std::thread([this, read_fd] { drain_stdout(read_fd); });

    double deadline = now_s() + timeout_s;
    while (true) {
      if (ready_) break;
      if (!alive()) {
        int code = exit_code();
        std::string out = join_lines(0);
        stop();
        throw std::runtime_error("server exited early with code " +
                                 std::to_string(code) + "; stdout: " + out);
      }
      if (now_s() >= deadline) {
        std::string out = join_lines(20);
        stop();
        throw std::runtime_error(
            "server did not print 'listening on 0.0.0.0:" +
            std::to_string(port_) + "' within " +
            fmt_py(timeout_s) + "s; stdout so far: " + out);
      }
      sleep_s(0.02);
    }
    if (!alive())
      throw std::runtime_error("server exited early with code " +
                               std::to_string(exit_code()));
  }

  void kill_hard() {  // SIGKILL, wait for exit
    if (pid_ > 0 && alive()) {
      ::kill(pid_, SIGKILL);
      int status = 0;
      ::waitpid(pid_, &status, 0);
      exited_ = true;
      exit_status_ = status;
    }
    join_reader();
    pid_ = -1;
  }

  void stop() {
    if (pid_ > 0 && alive()) {
      ::kill(pid_, SIGTERM);
      double deadline = now_s() + 5;
      while (now_s() < deadline && alive()) sleep_s(0.02);
      if (alive()) {
        ::kill(pid_, SIGKILL);
        int status = 0;
        ::waitpid(pid_, &status, 0);
        exited_ = true;
        exit_status_ = status;
      }
    }
    join_reader();
    pid_ = -1;
  }

  Json current_rss_mb() {
    double mb;
    if (pid_ > 0 && alive() && read_rss_mb(pid_, "VmRSS", mb))
      return Json(round_to(mb, 1));
    return Json();
  }

  void poll_rss() {
    double mb;
    if (pid_ > 0 && alive() && read_rss_mb(pid_, "VmHWM", mb)) {
      if (!has_max_rss_ || mb > max_rss_mb_) {
        max_rss_mb_ = mb;
        has_max_rss_ = true;
      }
    }
  }
  void reset_max_rss() { has_max_rss_ = false; }
  Json max_rss_mb() const {
    return has_max_rss_ ? Json(round_to(max_rss_mb_, 1)) : Json();
  }

  bool cpu_s(double& out) {
    return pid_ > 0 && read_cpu_s(pid_, out);
  }

 private:
  int exit_code() const {
    if (WIFEXITED(exit_status_)) return WEXITSTATUS(exit_status_);
    if (WIFSIGNALED(exit_status_)) return -WTERMSIG(exit_status_);
    return exit_status_;
  }

  std::string join_lines(size_t tail) {
    std::lock_guard<std::mutex> lock(lines_mu_);
    size_t begin = 0;
    if (tail && lines_.size() > tail) begin = lines_.size() - tail;
    std::string out;
    for (size_t i = begin; i < lines_.size(); ++i) {
      if (i > begin) out += " | ";
      out += lines_[i];
    }
    return out;
  }

  void drain_stdout(int fd) {
    std::string expect = "listening on 0.0.0.0:" + std::to_string(port_);
    std::string buf;
    char chunk[4096];
    while (!reader_stop_) {
      struct pollfd pfd { fd, POLLIN, 0 };
      int r = ::poll(&pfd, 1, 100);
      if (r < 0) {
        if (errno == EINTR) continue;
        break;
      }
      if (r == 0) continue;
      ssize_t n = ::read(fd, chunk, sizeof(chunk));
      if (n <= 0) break;
      buf.append(chunk, (size_t)n);
      size_t pos;
      while ((pos = buf.find('\n')) != std::string::npos) {
        std::string line = trim(buf.substr(0, pos));
        buf.erase(0, pos + 1);
        {
          std::lock_guard<std::mutex> lock(lines_mu_);
          lines_.push_back(line);
          if (lines_.size() > 1000) lines_.erase(lines_.begin());
        }
        if (line.find(expect) != std::string::npos) ready_ = true;
      }
    }
    ::close(fd);
  }

  void join_reader() {
    reader_stop_ = true;
    if (reader_.joinable()) reader_.join();
  }

  std::string impl_;
  int port_;
  std::string data_dir_;
  std::vector<std::string> argv_;
  std::vector<std::pair<std::string, std::string>> env_;
  pid_t pid_ = -1;
  bool exited_ = false;
  int exit_status_ = 0;
  std::atomic<bool> ready_{false};
  std::atomic<bool> reader_stop_{false};
  std::thread reader_;
  std::mutex lines_mu_;
  std::vector<std::string> lines_;
  bool has_max_rss_ = false;
  double max_rss_mb_ = 0;
};

// ------------------------------------------------------------ one command

void set_nodelay(int fd) {
  int one = 1;
  ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

// Send one command on a fresh connection. Returns reply (trimmed) or
// empty + ok=false. Latency includes connect, like the previous harness.
bool one_cmd(int port, const std::string& cmd, std::string& reply,
             double& latency_ms, double timeout_s = 5.0) {
  double t0 = now_s();
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return false;
  struct timeval tv;
  tv.tv_sec = (time_t)timeout_s;
  tv.tv_usec = (suseconds_t)((timeout_s - tv.tv_sec) * 1e6);
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
  ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  if (::connect(fd, (sockaddr*)&addr, sizeof(addr)) != 0) {
    ::close(fd);
    return false;
  }
  set_nodelay(fd);
  std::string wire = cmd + "\n";
  size_t sent = 0;
  while (sent < wire.size()) {
    ssize_t n = ::send(fd, wire.data() + sent, wire.size() - sent,
                       MSG_NOSIGNAL);
    if (n <= 0) {
      ::close(fd);
      return false;
    }
    sent += (size_t)n;
  }
  std::string buf;
  char chunk[4096];
  while (buf.find('\n') == std::string::npos) {
    ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
    if (n <= 0) {
      ::close(fd);
      return false;
    }
    buf.append(chunk, (size_t)n);
  }
  ::close(fd);
  reply = trim(buf.substr(0, buf.find('\n')));
  latency_ms = (now_s() - t0) * 1000;
  return true;
}

// ------------------------------------------------------ dryrun ref server
// Tiny reference implementation of the wire protocol, used only to
// prove the harness measures correctly. NOT a contender. Persists
// state as JSON in --data-dir on mutation (SET/INCR/ADDSET; DEL does
// not persist, matching the original reference exactly) so
// kill-test can be exercised. --peers accepted and ignored.

struct DryStore {
  std::string dir;
  std::string path;
  std::map<std::string, std::string> kv;
  std::map<std::string, std::set<std::string>> sets;

  void load() {
    std::string text;
    if (!read_file(path, text)) return;
    Json j;
    if (!parse_json(text, j)) return;
    if (const Json* kvj = j.get("kv"))
      for (const auto& e : kvj->obj) kv[e.first] = e.second.as_string();
    if (const Json* sj = j.get("sets"))
      for (const auto& e : sj->obj)
        for (const auto& m : e.second.arr) sets[e.first].insert(m.as_string());
  }
  void save() {
    mkdir_p(dir);
    Json j = Json::object();
    Json kvj = Json::object();
    for (const auto& e : kv) kvj.set(e.first, Json(e.second));
    Json sj = Json::object();
    for (const auto& e : sets) {
      Json arr = Json::array();
      for (const auto& m : e.second) arr.arr.push_back(Json(m));
      sj.set(e.first, arr);
    }
    j.set("kv", kvj);
    j.set("sets", sj);
    std::string tmp = path + ".tmp";
    {
      std::ofstream f(tmp, std::ios::binary);
      f << j.dump();
    }
    ::rename(tmp.c_str(), path.c_str());
  }
};

// Returns reply, or empty with close_conn=true (QUIT/CRASH).
std::string dry_handle(DryStore& store, const std::string& line,
                       bool& close_conn) {
  close_conn = false;
  std::vector<std::string> parts;
  size_t start = 0;
  while (true) {
    size_t sp = line.find(' ', start);
    if (sp == std::string::npos) {
      parts.push_back(line.substr(start));
      break;
    }
    parts.push_back(line.substr(start, sp - start));
    start = sp + 1;
  }
  std::string cmd = parts.empty() ? "" : to_upper(parts[0]);
  if (cmd == "PING") return "+PONG";
  if (cmd == "SET" && parts.size() == 3) {
    store.kv[parts[1]] = parts[2];
    store.save();
    return "+OK";
  }
  if (cmd == "GET" && parts.size() == 2) {
    auto it = store.kv.find(parts[1]);
    return it == store.kv.end() ? "$-1" : "$" + it->second;
  }
  if (cmd == "DEL" && parts.size() == 2) {
    return store.kv.erase(parts[1]) ? ":1" : ":0";
  }
  if (cmd == "INCR" && parts.size() == 2) {
    std::string cur = "0";
    auto it = store.kv.find(parts[1]);
    if (it != store.kv.end()) cur = it->second;
    char* endp = nullptr;
    long long v = std::strtoll(cur.c_str(), &endp, 10);
    if (endp == cur.c_str() || *endp != '\0') return "-ERR bad value";
    ++v;
    store.kv[parts[1]] = std::to_string(v);
    store.save();
    return ":" + std::to_string(v);
  }
  if (cmd == "ADDSET" && parts.size() == 3) {
    store.sets[parts[1]].insert(parts[2]);
    store.save();
    return "+OK";
  }
  if (cmd == "HASSET" && parts.size() == 3) {
    auto it = store.sets.find(parts[1]);
    bool has = it != store.sets.end() && it->second.count(parts[2]);
    return has ? ":1" : ":0";
  }
  if (cmd == "QUIT" || cmd == "CRASH") {
    close_conn = true;
    return "";
  }
  return "-ERR unknown command";
}

int dryrun_server_main(int port, const std::string& data_dir) {
  DryStore store;
  store.dir = data_dir;
  store.path = data_dir + "/dryrun.json";
  mkdir_p(data_dir);
  store.load();

  int listen_fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int one = 1;
  ::setsockopt(listen_fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_ANY);
  addr.sin_port = htons((uint16_t)port);
  if (::bind(listen_fd, (sockaddr*)&addr, sizeof(addr)) != 0 ||
      ::listen(listen_fd, 4096) != 0) {
    std::fprintf(stderr, "dryrun listen failed: %s\n", std::strerror(errno));
    return 1;
  }
  ::fcntl(listen_fd, F_SETFL, O_NONBLOCK);
  int ep = ::epoll_create1(0);
  epoll_event ev{};
  ev.events = EPOLLIN;
  ev.data.fd = listen_fd;
  ::epoll_ctl(ep, EPOLL_CTL_ADD, listen_fd, &ev);
  std::printf("listening on 0.0.0.0:%d\n", port);
  std::fflush(stdout);

  struct Client {
    std::string inbuf;
    std::string outbuf;
    size_t out_off = 0;
  };
  std::map<int, Client> clients;
  std::vector<epoll_event> events(1024);
  while (true) {
    int n = ::epoll_wait(ep, events.data(), (int)events.size(), -1);
    if (n < 0) {
      if (errno == EINTR) continue;
      return 1;
    }
    for (int i = 0; i < n; ++i) {
      int fd = events[i].data.fd;
      if (fd == listen_fd) {
        while (true) {
          int c = ::accept4(listen_fd, nullptr, nullptr, SOCK_NONBLOCK);
          if (c < 0) break;
          set_nodelay(c);
          clients[c] = Client{};
          epoll_event cev{};
          cev.events = EPOLLIN;
          cev.data.fd = c;
          ::epoll_ctl(ep, EPOLL_CTL_ADD, c, &cev);
        }
        continue;
      }
      auto it = clients.find(fd);
      if (it == clients.end()) continue;
      Client& cl = it->second;
      bool dead = false;
      if (events[i].events & EPOLLIN) {
        char buf[65536];
        ssize_t r = ::recv(fd, buf, sizeof(buf), 0);
        if (r <= 0) {
          dead = true;
        } else {
          cl.inbuf.append(buf, (size_t)r);
          size_t pos;
          while ((pos = cl.inbuf.find('\n')) != std::string::npos) {
            std::string line = trim(cl.inbuf.substr(0, pos));
            cl.inbuf.erase(0, pos + 1);
            bool close_conn = false;
            std::string reply = dry_handle(store, line, close_conn);
            if (close_conn) {
              dead = true;
              break;
            }
            cl.outbuf += reply + "\n";
          }
        }
      }
      if (!dead && cl.out_off < cl.outbuf.size()) {
        ssize_t w = ::send(fd, cl.outbuf.data() + cl.out_off,
                           cl.outbuf.size() - cl.out_off, MSG_NOSIGNAL);
        if (w > 0) {
          cl.out_off += (size_t)w;
          if (cl.out_off == cl.outbuf.size()) {
            cl.outbuf.clear();
            cl.out_off = 0;
          }
        } else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
          dead = true;
        }
      }
      if (dead) {
        ::epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);
        ::close(fd);
        clients.erase(it);
      } else {
        epoll_event cev{};
        cev.events = EPOLLIN | (cl.out_off < cl.outbuf.size() ? (uint32_t)EPOLLOUT : 0u);
        cev.data.fd = fd;
        ::epoll_ctl(ep, EPOLL_CTL_MOD, fd, &cev);
      }
    }
  }
}

}  // namespace

namespace {

// ------------------------------------------------------------ load client

struct ClientOptions {
  int port = 5555;
  std::string workload = "mixed";
  int pipeline = 1;         // outstanding requests per connection
  int client_threads = 0;   // 0 = CPU count
  double rate = 0;          // open-loop offered ops/s; 0 = closed-loop
  double rate_per_conn = 0; // open-loop offered ops/s per held conn
  double late_ms = 10;      // send lag above this counts as late
  double max_lag_ms = 1000; // slots staler than this are dropped

  bool open_loop() const { return rate > 0 || rate_per_conn > 0; }
  double rate_for(long held_target) const {
    return rate > 0 ? rate : rate_per_conn * (double)held_target;
  }
  std::vector<std::string> source_ips;  // bind round-robin if non-empty
  int source_ip_base = 0;   // 127.<base>.x.y when auto-generating

  int threads() const {
    if (client_threads > 0) return client_threads;
    unsigned hc = std::thread::hardware_concurrency();
    return hc ? (int)hc : 4;
  }

  // One source IP caps ~28k ephemeral ports per destination, so
  // levels above 20k auto-bind across 127/8 loopback aliases
  // (127.<base>.0.1, 127.<base>.0.2, ...; Linux treats all of 127/8
  // as loopback, verified locally). ~20k connections per source IP
  // leaves headroom under the ephemeral range. Compare mode gives
  // each impl a different base so TIME_WAIT sockets from the
  // previous impl cannot exhaust the next impl's port space.
  void ensure_source_ips(long max_connections) {
    if (!source_ips.empty() || max_connections <= 20000) return;
    long count = (max_connections + 19999) / 20000;
    for (long i = 0; i < count; ++i) {
      source_ips.push_back("127." + std::to_string(source_ip_base) + "." +
                           std::to_string(i / 250) + "." +
                           std::to_string((i % 250) + 1));
    }
  }
};

struct Conn {
  int fd = -1;
  long worker_id = 0;
  long step = 0;
  std::string inbuf;
  std::string outbuf;
  size_t out_off = 0;
  struct Stamp {
    double intended;  // scheduled send time (open-loop); = sent if closed
    double sent;      // actual queue-to-socket attempt time
  };
  std::deque<Stamp> stamps;  // one per outstanding command
  uint32_t interest = 0;     // current epoll mask
  bool dead = false;
  bool idle_listed = false;  // open-loop idle deque membership

  size_t awaiting() const { return stamps.size(); }
  bool out_pending() const { return out_off < outbuf.size(); }
};

int make_client_socket(const ClientOptions& opts, long attempt_index,
                       int& err_out) {
  int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK, 0);
  if (fd < 0) {
    err_out = errno;
    return -1;
  }
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  // Small client socket buffers (kernel doubles these): at 500k
  // connections the client holds as many sockets as the server,
  // and autotuned buffers waste kernel memory / trip tcp_mem
  // pressure. Replies are tiny and pipeline depth is 1, so 4 KiB
  // costs nothing measurable. Same for every impl.
  int buf = 4096;
  ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &buf, sizeof(buf));
  ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf, sizeof(buf));
  if (!opts.source_ips.empty()) {
    const std::string& ip =
        opts.source_ips[(size_t)(attempt_index %
                                 (long)opts.source_ips.size())];
    sockaddr_in local{};
    local.sin_family = AF_INET;
    local.sin_port = 0;
    if (::inet_pton(AF_INET, ip.c_str(), &local.sin_addr) != 1 ||
        ::bind(fd, (sockaddr*)&local, sizeof(local)) != 0) {
      err_out = errno ? errno : EADDRNOTAVAIL;
      ::close(fd);
      return -1;
    }
  }
  err_out = 0;
  return fd;
}

sockaddr_in server_addr(int port) {
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons((uint16_t)port);
  ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
  return addr;
}

// ------------------------------------------------------- ramp: connect

struct RampClient {
  ClientOptions opts;
  std::vector<std::unique_ptr<Conn>> conns;
  long next_worker_id = 0;
  long attempt_index = 0;

  long held() const { return (long)conns.size(); }

  void close_all() {
    for (auto& c : conns)
      if (c->fd >= 0) ::close(c->fd);
    conns.clear();
  }

  // Settle between ramp levels: read-and-discard replies still
  // in flight from the measure phase until the sockets go quiet
  // (500 ms with no data) or the cap hits. At 200k held the
  // measure ends with ~89k requests still queued server-side
  // (p99 queueing 3.4 s); starting the next level's connects
  // while the server is still chewing that backlog — and its
  // replies sit unread in client buffers — starves the accept
  // path (350k connect measured 585-814 s, runs 48969891844 /
  // 48972877041, vs ~15 s to 400k held on a fresh connect-only
  // attempt). Settle is not measured load: no commands are sent,
  // ops/latency are untouched, and settle_s/drained/remaining
  // are recorded per level. Same for every impl.
  struct SettleResult {
    double settle_s = 0;
    long drained_replies = 0;
    long errors = 0;
  };
  SettleResult settle(Server& server, double cap_s = 20.0) {
    SettleResult res;
    double started = now_s();
    if (conns.empty() || !server.alive()) return res;
    int ep = ::epoll_create1(0);
    std::map<int, Conn*> by_fd;
    for (auto& c : conns) {
      if (c->fd < 0) continue;
      epoll_event ev{};
      ev.events = EPOLLIN;
      ev.data.fd = c->fd;
      if (::epoll_ctl(ep, EPOLL_CTL_ADD, c->fd, &ev) == 0)
        by_fd[c->fd] = c.get();
    }
    std::vector<epoll_event> events(4096);
    char buf[65536];
    double last_data = started;
    while (now_s() - started < cap_s) {
      int n = ::epoll_wait(ep, events.data(), (int)events.size(),
                           100);
      if (n > 0) {
        for (int i = 0; i < n; ++i) {
          int fd = events[i].data.fd;
          auto it = by_fd.find(fd);
          if (it == by_fd.end()) continue;
          ssize_t r = ::recv(fd, buf, sizeof(buf), 0);
          if (r > 0) {
            last_data = now_s();
            for (ssize_t k = 0; k < r; ++k)
              if (buf[k] == '\n') ++res.drained_replies;
          } else if (r == 0 ||
                     (errno != EAGAIN && errno != EWOULDBLOCK)) {
            ++res.errors;
            ::epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);
            ::close(fd);
            it->second->fd = -1;
            it->second->dead = true;
            by_fd.erase(it);
          }
        }
      }
      if (!server.alive()) break;
      if (now_s() - last_data > 0.5 &&
          now_s() - started > 0.5)
        break;
    }
    ::close(ep);
    if (res.errors) {
      conns.erase(std::remove_if(conns.begin(), conns.end(),
                                 [](const std::unique_ptr<Conn>& c) {
                                   return c->dead;
                                 }),
                  conns.end());
    }
    res.settle_s = round_to(now_s() - started, 3);
    return res;
  }

  void accept_connected(int fd) {
    set_nodelay(fd);
    auto conn = std::make_unique<Conn>();
    conn->fd = fd;
    conn->worker_id = next_worker_id++;
    conns.push_back(std::move(conn));
  }

  // Open enough new connections to reach target, in bounded batches.
  // Mirrors the original ramp: batch 500, 15 s batch deadline, stop the
  // level on any error, client-side errors stop further attempts.
  Json connect_to(long target, Server& server) {
    ErrorCounts errors;
    long held_before = held();
    long attempted = 0, added = 0, not_attempted = 0;
    double started = now_s();
    double last_rss_poll = 0;
    long last_progress_mark = held() / 25000;
    int ep = ::epoll_create1(0);

    if (target > 200000) {
      // Parallel sliding-window connect, no batch barrier.
      // Measured 2026-12-12 across runs 48969891844 /
      // 48972877041 / 48976335568 / 48979832299: cumulative ramp
      // connects in ~2 s per level up to 200k held, then the
      // 350k level completes at only ~250 connects/s however it
      // is issued single-threaded (batch barrier 786.8 s,
      // window 5000 548-814 s, window 500 hit the 600 s level
      // cap at 346500-348500 held, 0 errors) — while a fresh
      // connect-only attempt reached 400k held in ~15 s. The
      // single connect thread is the suspect bottleneck (socket/
      // bind/connect/epoll syscalls against 200k+ existing
      // sockets), so issuing is parallelised across the client
      // threads, same count as measure. If the server accept
      // path is the real limit this changes nothing and the
      // level cap still records held/errors exactly.
      //
      // Semantics: 500 in flight per thread, 60 s per-connect
      // deadline; timeouts/refusals recorded as connect errors
      // AND replaced (bounded: +10% attempts cap, 120 s
      // no-progress stop, 600 s level cap); client-side errors
      // and server death stop issuing. A level reaching target
      // after retries is fully held with its connect errors
      // shown. Same for every impl; levels <= 200k keep the
      // historical single-thread batches.
      const long kWindowPerThread = 500;
      const double kConnectDeadlineS = 60.0;
      const long kAttemptsCap =
          (target - held_before) +
          std::max(1000L, (target - held_before) / 10);
      const int nthreads = std::max(1, opts.threads());
      std::atomic<long> slots_claimed{held_before};
      std::atomic<long> held_count{held_before};
      std::atomic<long> attempted_total{0};
      std::atomic<long> added_total{0};
      std::atomic<bool> stop_all{false};
      std::atomic<bool> server_dead{false};
      std::atomic<double> last_progress_at{started};
      std::mutex shared_mu;
      ErrorCounts shared_errors;

      auto record_error = [&](const std::string& side,
                              const std::string& cat) {
        std::lock_guard<std::mutex> lock(shared_mu);
        shared_errors.add(side, cat);
        if (side == "client") stop_all = true;
      };
      auto accept_fd = [&](int fd) {
        set_nodelay(fd);
        auto conn = std::make_unique<Conn>();
        conn->fd = fd;
        {
          std::lock_guard<std::mutex> lock(shared_mu);
          conn->worker_id = next_worker_id++;
          conns.push_back(std::move(conn));
        }
        held_count += 1;
        added_total += 1;
        last_progress_at = now_s();
      };

      auto worker = [&]() {
        int ep = ::epoll_create1(0);
        std::map<int, double> pending;  // fd -> deadline
        while (!stop_all.load()) {
          // Refill window.
          while (!stop_all.load() &&
                 (long)pending.size() < kWindowPerThread &&
                 held_count.load() < target) {
            if (attempted_total.load() >= kAttemptsCap) {
              stop_all = true;
              break;
            }
            long claim = slots_claimed.fetch_add(1);
            if (claim >= target) {
              slots_claimed -= 1;
              break;
            }
            attempted_total += 1;
            long attempt_idx;
            {
              std::lock_guard<std::mutex> lock(shared_mu);
              attempt_idx = attempt_index++;
            }
            int err = 0;
            int fd = make_client_socket(opts, attempt_idx, err);
            if (fd < 0) {
              slots_claimed -= 1;
              auto [side, cat] = classify_error(
                  err, "connect", !server_dead.load());
              record_error(side, cat);
              break;
            }
            sockaddr_in addr = server_addr(opts.port);
            int r = ::connect(fd, (sockaddr*)&addr, sizeof(addr));
            if (r == 0) {
              accept_fd(fd);
            } else if (errno == EINPROGRESS || errno == EALREADY ||
                       errno == EWOULDBLOCK) {
              pending[fd] = now_s() + kConnectDeadlineS;
              epoll_event ev{};
              ev.events = EPOLLOUT;
              ev.data.fd = fd;
              ::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
            } else {
              auto [side, cat] = classify_error(
                  errno, "connect", !server_dead.load());
              ::close(fd);
              slots_claimed -= 1;
              record_error(side, cat);
            }
          }
          if (held_count.load() >= target) break;
          if (pending.empty()) {
            if (stop_all.load()) break;
            // All slots claimed by other threads; wait briefly.
            sleep_s(0.05);
            continue;
          }
          std::vector<epoll_event> events(1024);
          int n = ::epoll_wait(ep, events.data(),
                               (int)events.size(), 100);
          for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;
            if (!pending.count(fd)) continue;
            pending.erase(fd);
            ::epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);
            int err = 0;
            socklen_t len = sizeof(err);
            ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
            if (err == 0) {
              accept_fd(fd);
            } else {
              auto [side, cat] = classify_error(
                  err, "connect", !server_dead.load());
              ::close(fd);
              slots_claimed -= 1;
              record_error(side, cat);
            }
          }
          double now = now_s();
          for (auto it = pending.begin(); it != pending.end();) {
            if (now < it->second) {
              ++it;
              continue;
            }
            auto [side, cat] = classify_error(
                0, "connect", !server_dead.load(),
                /*timeout=*/!server_dead.load());
            ::epoll_ctl(ep, EPOLL_CTL_DEL, it->first, nullptr);
            ::close(it->first);
            it = pending.erase(it);
            slots_claimed -= 1;
            record_error(side, cat);
          }
        }
        for (auto& kv : pending) ::close(kv.first);
        ::close(ep);
      };

      std::vector<std::thread> workers;
      for (int t = 0; t < nthreads; ++t) workers.emplace_back(worker);
      // Monitor: server death, RSS, progress, caps. Server::
      // alive()/poll_rss() are not thread-safe, so only this
      // thread calls them.
      while (held_count.load() < target && !stop_all.load()) {
        if (!server.alive()) {
          server_dead = true;
          stop_all = true;
          break;
        }
        double now = now_s();
        if (now - last_rss_poll >= 0.25) {
          server.poll_rss();
          last_rss_poll = now;
        }
        if (held_count.load() / 25000 > last_progress_mark) {
          last_progress_mark = held_count.load() / 25000;
          std::fprintf(stderr,
                       "connect progress: held %ld / %ld at %.1fs\n",
                       held_count.load(), target, now - started);
          std::fflush(stderr);
        }
        if (now - last_progress_at.load() > 120.0 ||
            now - started > 600.0)
          stop_all = true;
        sleep_s(0.05);
      }
      for (auto& w : workers) w.join();

      attempted = attempted_total.load();
      added = added_total.load();
      errors = shared_errors;
      if (server_dead.load() && held() < target) {
        long remaining = target - held();
        errors.add("server", "server_process_exited", remaining);
        not_attempted += remaining;
      } else if (held() < target) {
        not_attempted += target - held();
        if (errors.total == 0) {
          // Level/no-progress cap hit with no connect errors:
          // say so instead of limiting_factor "none".
          errors.add("ambiguous", "connect_level_cap", 1);
        }
      }
      ::close(ep);
      server.poll_rss();
      Json j = Json::object();
      j.set("held_before", Json(held_before));
      j.set("attempted", Json(attempted));
      j.set("added", Json(added));
      j.set("held_after_connect", Json(held()));
      j.set("not_attempted", Json(not_attempted));
      j.set("connect_errors", errors.as_dict());
      j.set("connect_s", Json(round_to(now_s() - started, 3)));
      j.set("connect_threads", Json(nthreads));
      return j;
    }

    while (held() < target) {
      if (!server.alive()) {
        long remaining = target - held();
        errors.add("server", "server_process_exited", remaining);
        not_attempted += remaining;
        break;
      }
      // Batch barrier cost: above ~400k held, a few % of SYNs drop
      // and each 500-batch waits out retransmit backoff (~5 s per
      // batch measured 2026-12-11). Larger batches for large
      // targets let retransmits overlap thousands of good connects
      // instead of serialising behind the slowest SYN. Same for
      // every impl; levels <= 200k keep the historical 500/15 s.
      long batch_cap = target > 200000 ? 5000L : 500L;
      long batch_size = std::min(batch_cap, target - held());
      std::map<int, int> pending;  // fd -> fd
      bool stop_after_batch = false;

      for (long i = 0; i < batch_size; ++i) {
        ++attempted;
        int err = 0;
        int fd = make_client_socket(opts, attempt_index++, err);
        if (fd < 0) {
          auto [side, cat] = classify_error(err, "connect", server.alive());
          errors.add(side, cat);
          if (side == "client") stop_after_batch = true;
          continue;
        }
        sockaddr_in addr = server_addr(opts.port);
        int r = ::connect(fd, (sockaddr*)&addr, sizeof(addr));
        if (r == 0) {
          accept_connected(fd);
          ++added;
        } else if (errno == EINPROGRESS || errno == EALREADY ||
                   errno == EWOULDBLOCK) {
          pending[fd] = fd;
          epoll_event ev{};
          ev.events = EPOLLOUT;
          ev.data.fd = fd;
          ::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
        } else {
          auto [side, cat] =
              classify_error(errno, "connect", server.alive());
          errors.add(side, cat);
          ::close(fd);
          if (side == "client") stop_after_batch = true;
        }
      }

      double batch_deadline = now_s() + (batch_cap > 500 ? 60.0 : 15.0);
      std::vector<epoll_event> events(1024);
      while (!pending.empty() && now_s() < batch_deadline) {
        double now = now_s();
        if (now - last_rss_poll >= 0.25) {
          server.poll_rss();
          last_rss_poll = now;
        }
        int timeout_ms =
            (int)(std::min(0.25, std::max(0.0, batch_deadline - now)) * 1000);
        int n = ::epoll_wait(ep, events.data(), (int)events.size(),
                             timeout_ms);
        for (int i = 0; i < n; ++i) {
          int fd = events[i].data.fd;
          if (!pending.count(fd)) continue;
          pending.erase(fd);
          ::epoll_ctl(ep, EPOLL_CTL_DEL, fd, nullptr);
          int err = 0;
          socklen_t len = sizeof(err);
          ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
          if (err == 0) {
            accept_connected(fd);
            ++added;
          } else {
            auto [side, cat] =
                classify_error(err, "connect", server.alive());
            errors.add(side, cat);
            ::close(fd);
            if (side == "client") stop_after_batch = true;
          }
        }
        if (!server.alive()) break;
      }

      if (!pending.empty()) {
        auto [side, cat] = classify_error(0, "connect", server.alive(),
                                          /*timeout=*/server.alive());
        errors.add(side, cat, (long)pending.size());
        for (auto& kv : pending) {
          ::epoll_ctl(ep, EPOLL_CTL_DEL, kv.first, nullptr);
          ::close(kv.first);
        }
        pending.clear();
      }

      server.poll_rss();
      // Progress evidence for large ramps: if a 500k attempt times
      // out, the log must show how far connecting actually got.
      if (held() / 25000 > last_progress_mark) {
        last_progress_mark = held() / 25000;
        std::fprintf(stderr, "connect progress: held %ld / %ld at %.1fs\n",
                     held(), target, now_s() - started);
        std::fflush(stderr);
      }
      if (stop_after_batch && held() < target) {
        not_attempted += target - held();
        break;
      }
      if (errors.total && held() < target) {
        not_attempted += target - held();
        break;
      }
    }
    ::close(ep);

    Json j = Json::object();
    j.set("held_before", Json(held_before));
    j.set("attempted", Json(attempted));
    j.set("added", Json(added));
    j.set("held_after_connect", Json(held()));
    j.set("not_attempted", Json(not_attempted));
    j.set("connect_errors", errors.as_dict());
    j.set("connect_s", Json(round_to(now_s() - started, 3)));
    return j;
  }
};

// ------------------------------------------------------- ramp: measure

// Log-bucket latency histogram: bucket i covers
// (1.005^i, 1.005^(i+1)] microseconds, percentiles return the
// bucket upper bound (<=0.5% high). Every op is counted, unlike
// the old 200k reservoir sample, which could not resolve p99.9
// at 50k+ ops/s. Memory is a few thousand counters per histogram.
struct LatencyHistogram {
  static constexpr double kRatio = 1.005;
  std::vector<unsigned long long> buckets;
  unsigned long long count = 0;
  double sum_ms = 0;
  double max_ms = -1;

  void add(double ms) {
    if (ms < 0) ms = 0;
    ++count;
    sum_ms += ms;
    if (ms > max_ms) max_ms = ms;
    double us = ms * 1000.0;
    size_t idx = us <= 1.0
                     ? 0
                     : (size_t)(std::log(us) / std::log(kRatio));
    if (idx >= buckets.size()) buckets.resize(idx + 1, 0);
    buckets[idx] += 1;
  }
  void merge(const LatencyHistogram& other) {
    if (other.buckets.size() > buckets.size())
      buckets.resize(other.buckets.size(), 0);
    for (size_t i = 0; i < other.buckets.size(); ++i)
      buckets[i] += other.buckets[i];
    count += other.count;
    sum_ms += other.sum_ms;
    if (other.max_ms > max_ms) max_ms = other.max_ms;
  }
  // -1 when empty. p in (0,1]; rank = ceil(p*count).
  double percentile(double p) const {
    if (count == 0) return -1;
    unsigned long long target =
        (unsigned long long)std::ceil(p * (double)count);
    if (target < 1) target = 1;
    unsigned long long seen = 0;
    for (size_t i = 0; i < buckets.size(); ++i) {
      seen += buckets[i];
      if (seen >= target)
        return round_to(std::exp((double)(i + 1) * std::log(kRatio)) /
                            1000.0,
                        3);
    }
    return round_to(max_ms, 3);
  }
  double mean() const {
    return count ? round_to(sum_ms / (double)count, 3) : -1;
  }
};

// Emit <prefix>p50_ms/p99_ms/p99_9_ms/max_ms/mean_ms (prefix may
// be "" for the legacy service-latency field names).
void hist_fields(Json& j, const std::string& prefix,
                 const LatencyHistogram& h) {
  auto put = [&](const char* name, double v) {
    j.set(prefix + name, v < 0 ? Json() : Json(v));
  };
  put("p50_ms", h.percentile(0.50));
  put("p99_ms", h.percentile(0.99));
  put("p99_9_ms", h.percentile(0.999));
  put("max_ms", h.max_ms < 0 ? -1 : round_to(h.max_ms, 3));
  put("mean_ms", h.mean());
}

struct MeasureStats {
  long ops = 0;  // completed replies
  LatencyHistogram service;    // reply - actual send
  LatencyHistogram corrected;  // reply - intended send
  LatencyHistogram send_lag;   // actual - intended send (sent only)
  long offered = 0;            // scheduled slots (open-loop)
  long sent = 0;
  long late_sends = 0;         // send lag > late_ms
  long dropped_no_idle = 0;    // no connection below pipeline depth
  long dropped_stale = 0;      // lag > max_lag_ms, or past deadline
  long dropped_send_error = 0;
  long completed_after_deadline = 0;
  ErrorCounts errors;
  long in_flight = 0;
  long held_after = 0;
  long dropped() const {
    return dropped_no_idle + dropped_stale + dropped_send_error;
  }
};

struct MeasureShared {
  ClientOptions opts;
  double start = 0;
  double deadline = 0;
  double drain_deadline = 0;
  double rate = 0;  // effective offered ops/s for this level
  int threads = 1;
  std::atomic<bool> server_dead{false};
};

// Queue one command on conn; try to flush immediately. Returns false
// on send error (errno in err_out).
bool queue_command(Conn& conn, const ClientOptions& opts, int ep,
                   int& err_out, double intended = -1) {
  std::string cmd =
      workload_command(conn.worker_id, conn.step, opts.workload);
  conn.step += 1;
  conn.outbuf += cmd;
  conn.outbuf += '\n';
  double sent = now_s();
  conn.stamps.push_back({intended >= 0 ? intended : sent, sent});
  err_out = 0;
  while (conn.out_pending()) {
    ssize_t n = ::send(conn.fd, conn.outbuf.data() + conn.out_off,
                       conn.outbuf.size() - conn.out_off, MSG_NOSIGNAL);
    if (n > 0) {
      conn.out_off += (size_t)n;
    } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      break;
    } else {
      err_out = errno ? errno : EPIPE;
      return false;
    }
  }
  if (!conn.out_pending()) {
    conn.outbuf.clear();
    conn.out_off = 0;
  }
  uint32_t want = EPOLLIN | (conn.out_pending() ? (uint32_t)EPOLLOUT : 0u);
  if (want != conn.interest) {
    epoll_event ev{};
    ev.events = want;
    ev.data.ptr = &conn;
    ::epoll_ctl(ep, EPOLL_CTL_MOD, conn.fd, &ev);
    conn.interest = want;
  }
  return true;
}

void measure_worker(std::vector<Conn*> partition, MeasureShared& shared,
                    MeasureStats& stats, int thread_index) {
  int ep = ::epoll_create1(0);
  long alive_conns = 0;
  const bool open = shared.rate > 0;
  std::deque<Conn*> idle;  // open-loop: conns below pipeline depth
  for (Conn* conn : partition) {
    conn->inbuf.clear();
    conn->outbuf.clear();
    conn->out_off = 0;
    conn->stamps.clear();
    conn->dead = false;
    conn->idle_listed = false;
    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.ptr = conn;
    ::epoll_ctl(ep, EPOLL_CTL_ADD, conn->fd, &ev);
    conn->interest = EPOLLIN;
    ++alive_conns;
    if (open) {
      idle.push_back(conn);
      conn->idle_listed = true;
    }
  }

  auto remove_conn = [&](Conn* conn) {
    if (conn->dead) return;
    conn->dead = true;
    conn->idle_listed = false;  // stale idle entries are skipped
    ::epoll_ctl(ep, EPOLL_CTL_DEL, conn->fd, nullptr);
    ::close(conn->fd);
    conn->fd = -1;
    --alive_conns;
  };
  auto mark_idle = [&](Conn* conn) {
    if (open && !conn->dead && !conn->idle_listed &&
        (int)conn->awaiting() < shared.opts.pipeline) {
      idle.push_back(conn);
      conn->idle_listed = true;
    }
  };

  // Open-loop schedule: this thread owns global slots
  // thread_index, thread_index+threads, ...; slot i is intended
  // at start + i/rate, for every i with intended < deadline.
  // Slots are attempted at their intended time regardless of
  // replies (that is the coordinated-omission fix); a slot with
  // no idle connection, or staler than max_lag_ms when the
  // client finally reaches it, is dropped and counted, never
  // silently merged into a later send.
  long next_slot = thread_index;
  auto next_intended = [&]() {
    return shared.start + (double)next_slot / shared.rate;
  };
  if (open) {
    double window = shared.deadline - shared.start;
    long total_slots = (long)std::ceil(shared.rate * window - 1e-9);
    for (long i = thread_index; i < total_slots; i += shared.threads)
      stats.offered += 1;
  }
  auto send_due_slots = [&]() {
    double now = now_s();
    while (next_intended() <= now && next_intended() < shared.deadline) {
      double intended = next_intended();
      next_slot += shared.threads;
      double lag_ms = (now - intended) * 1000.0;
      if (lag_ms > shared.opts.max_lag_ms) {
        stats.dropped_stale += 1;
        continue;
      }
      Conn* conn = nullptr;
      while (!idle.empty()) {
        Conn* cand = idle.front();
        idle.pop_front();
        cand->idle_listed = false;
        if (!cand->dead &&
            (int)cand->awaiting() < shared.opts.pipeline) {
          conn = cand;
          break;
        }
      }
      if (!conn) {
        stats.dropped_no_idle += 1;
        continue;
      }
      int err = 0;
      if (!queue_command(*conn, shared.opts, ep, err, intended)) {
        auto [side, cat] =
            classify_error(err, "measure", !shared.server_dead.load());
        stats.errors.add(side, cat);
        stats.dropped_send_error += 1;
        remove_conn(conn);
        continue;
      }
      stats.sent += 1;
      double actual_lag_ms =
          (conn->stamps.back().sent - intended) * 1000.0;
      stats.send_lag.add(actual_lag_ms);
      if (actual_lag_ms > shared.opts.late_ms) stats.late_sends += 1;
      mark_idle(conn);  // pipeline > 1: still has room
      now = now_s();
    }
  };

  if (!open) {
    // Closed-loop initial commands on every connection.
    for (Conn* conn : partition) {
      for (int k = 0; k < shared.opts.pipeline; ++k) {
        int err = 0;
        if (!queue_command(*conn, shared.opts, ep, err)) {
          auto [side, cat] =
              classify_error(err, "measure", !shared.server_dead.load());
          stats.errors.add(side, cat);
          remove_conn(conn);
          break;
        }
        stats.sent += 1;
        stats.send_lag.add(0);
      }
    }
    stats.offered = stats.sent;  // grows with top-ups below
  }

  std::vector<epoll_event> events(4096);
  char buf[65536];
  double last_awaiting_scan = 0;
  long awaiting_cached = 1;
  while (alive_conns > 0) {
    double now = now_s();
    if (now >= shared.drain_deadline) break;
    // Scanning every partition conn to count awaiting replies is
    // O(n) per epoll loop — at 500k conns that burns client CPU
    // that should be generating load. Rescan at most every 50 ms;
    // the deadline/drain semantics are unchanged within 50 ms.
    if (now >= shared.deadline || now - last_awaiting_scan >= 0.05) {
      awaiting_cached = 0;
      for (Conn* conn : partition)
        if (!conn->dead) awaiting_cached += (long)conn->awaiting();
      last_awaiting_scan = now;
    }
    if (now >= shared.deadline && awaiting_cached == 0) break;

    double wait_s =
        std::min(0.1, std::max(0.0, shared.drain_deadline - now));
    if (open && now < shared.deadline &&
        next_intended() < shared.deadline)
      wait_s = std::min(wait_s, std::max(0.0, next_intended() - now));
    int timeout_ms = (int)(wait_s * 1000);
    int n = ::epoll_wait(ep, events.data(), (int)events.size(), timeout_ms);
    if (shared.server_dead.load() && n <= 0) break;
    if (n < 0) {
      if (errno == EINTR) continue;
      break;
    }
    for (int i = 0; i < n; ++i) {
      Conn* conn = (Conn*)events[i].data.ptr;
      if (conn->dead) continue;
      uint32_t mask = events[i].events;
      bool failed = false;
      int fail_err = 0;

      if ((mask & EPOLLOUT) && conn->out_pending()) {
        while (conn->out_pending()) {
          ssize_t w = ::send(conn->fd, conn->outbuf.data() + conn->out_off,
                             conn->outbuf.size() - conn->out_off,
                             MSG_NOSIGNAL);
          if (w > 0) {
            conn->out_off += (size_t)w;
          } else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
          } else {
            failed = true;
            fail_err = errno ? errno : EPIPE;
            break;
          }
        }
        if (!conn->out_pending()) {
          conn->outbuf.clear();
          conn->out_off = 0;
          if (conn->interest != EPOLLIN) {
            epoll_event ev{};
            ev.events = EPOLLIN;
            ev.data.ptr = conn;
            ::epoll_ctl(ep, EPOLL_CTL_MOD, conn->fd, &ev);
            conn->interest = EPOLLIN;
          }
        }
      }
      if (failed) {
        auto [side, cat] =
            classify_error(fail_err, "measure", !shared.server_dead.load());
        stats.errors.add(side, cat);
        remove_conn(conn);
        continue;
      }

      if (mask & (EPOLLIN | EPOLLHUP | EPOLLERR)) {
        ssize_t r = ::recv(conn->fd, buf, sizeof(buf), 0);
        if (r == 0) {
          auto [side, cat] = classify_error(ECONNRESET, "measure",
                                            !shared.server_dead.load());
          stats.errors.add(side, cat);
          remove_conn(conn);
          continue;
        }
        if (r < 0) {
          if (errno == EAGAIN || errno == EWOULDBLOCK) continue;
          auto [side, cat] =
              classify_error(errno, "measure", !shared.server_dead.load());
          stats.errors.add(side, cat);
          remove_conn(conn);
          continue;
        }
        conn->inbuf.append(buf, (size_t)r);
        size_t pos;
        bool conn_failed = false;
        while ((pos = conn->inbuf.find('\n')) != std::string::npos) {
          std::string reply = trim(conn->inbuf.substr(0, pos));
          conn->inbuf.erase(0, pos + 1);
          if (reply.rfind("-ERR", 0) == 0) {
            stats.errors.add("server", "server_error_reply");
            remove_conn(conn);
            conn_failed = true;
            break;
          }
          if (!conn->stamps.empty()) {
            double done = now_s();
            Conn::Stamp stamp = conn->stamps.front();
            conn->stamps.pop_front();
            stats.ops += 1;
            stats.service.add((done - stamp.sent) * 1000.0);
            stats.corrected.add((done - stamp.intended) * 1000.0);
            if (done >= shared.deadline)
              stats.completed_after_deadline += 1;
          }
          if (open) {
            mark_idle(conn);
          } else {
            // Closed-loop top-up while before the deadline.
            while ((int)conn->awaiting() < shared.opts.pipeline &&
                   now_s() < shared.deadline) {
              int err = 0;
              if (!queue_command(*conn, shared.opts, ep, err)) {
                auto [side, cat] = classify_error(
                    err, "measure", !shared.server_dead.load());
                stats.errors.add(side, cat);
                remove_conn(conn);
                conn_failed = true;
                break;
              }
              stats.sent += 1;
              stats.offered += 1;
              stats.send_lag.add(0);
            }
          }
          if (conn_failed) break;
          if (shared.opts.pipeline == 1) {
            // One outstanding command per connection; any extra
            // buffered line is protocol drift, not another op
            // (matches reference). It stays buffered for the next event.
            break;
          }
        }
      }
    }
    // Replies above freed connections first, so a slot due now
    // is not dropped for a connection that just became idle.
    if (open && now_s() < shared.deadline) send_due_slots();
  }

  if (open) {
    // Slots never attempted because the window ended (worker
    // behind, or server died) are stale drops, so
    // offered == sent + dropped always holds.
    long accounted = stats.sent + stats.dropped();
    if (stats.offered > accounted)
      stats.dropped_stale += stats.offered - accounted;
  }
  for (Conn* conn : partition) {
    if (!conn->dead) {
      stats.in_flight += (long)conn->awaiting();
      ::epoll_ctl(ep, EPOLL_CTL_DEL, conn->fd, nullptr);
      conn->stamps.clear();
      conn->outbuf.clear();
      conn->out_off = 0;
      conn->inbuf.clear();
      conn->interest = 0;
      conn->idle_listed = false;
    }
  }
  stats.held_after = alive_conns;
  ::close(ep);
}

// Idle baseline: server RSS + CPU with 0 connections, sampled over a
// 1 s window after start, so bytes-per-connection is honest.
Json idle_baseline(Server& server) {
  double cpu0 = 0, cpu1 = 0;
  bool have_cpu = server.cpu_s(cpu0);
  double t0 = now_s();
  sleep_s(1.0);
  double elapsed = now_s() - t0;
  Json j = Json::object();
  j.set("idle_rss_mb", server.current_rss_mb());
  if (have_cpu && server.cpu_s(cpu1) && elapsed > 0) {
    j.set("idle_cpu_pct",
          Json(round_to(100.0 * (cpu1 - cpu0) / elapsed, 1)));
  } else {
    j.set("idle_cpu_pct", Json());
  }
  j.set("idle_window_s", Json(round_to(elapsed, 3)));
  return j;
}

// CPU/memory derived fields shared by ramp levels and fixed runs.
// cpu_pct is normalized so 100% = one core saturated; cpu_cores is
// cores consumed; ops_per_core = ops_sec / server cores consumed.
// bytes_per_conn divides by peak held connections (established for
// the level), not survivors after errors: the memory was allocated
// serving the peak, and dividing by survivors would inflate the
// figure for a server that drops connections.
void add_cpu_fields(Json& j, double server_cpu_delta, bool have_server_cpu,
                    double client_cpu_delta, double elapsed, double ops_sec,
                    Json rss_after_mb, const Json& idle, long held) {
  if (have_server_cpu && elapsed > 0) {
    double cores = server_cpu_delta / elapsed;
    j.set("server_cpu_s", Json(round_to(server_cpu_delta, 3)));
    j.set("server_cpu_pct", Json(round_to(100.0 * cores, 1)));
    j.set("server_cpu_cores", Json(round_to(cores, 2)));
    if (cores > 0.001)
      j.set("ops_per_core", Json(round_to(ops_sec / cores, 1)));
    else
      j.set("ops_per_core", Json());
  } else {
    j.set("server_cpu_s", Json());
    j.set("server_cpu_pct", Json());
    j.set("server_cpu_cores", Json());
    j.set("ops_per_core", Json());
  }
  if (elapsed > 0) {
    double cores = client_cpu_delta / elapsed;
    j.set("client_cpu_s", Json(round_to(client_cpu_delta, 3)));
    j.set("client_cpu_pct", Json(round_to(100.0 * cores, 1)));
    j.set("client_cpu_cores", Json(round_to(cores, 2)));
  }
  const Json* idle_rss = idle.get("idle_rss_mb");
  if (held > 0 && !rss_after_mb.is_null() && idle_rss &&
      !idle_rss->is_null()) {
    double bytes = (rss_after_mb.as_double() - idle_rss->as_double()) *
                   1024.0 * 1024.0 / (double)held;
    j.set("bytes_per_conn", Json((long long)std::llround(bytes)));
  } else {
    j.set("bytes_per_conn", Json());
  }
}

std::string limiting_factor(const ErrorCounts& connect_errors,
                            const ErrorCounts& measure_errors,
                            bool server_alive) {
  long client = connect_errors.client + measure_errors.client;
  long server = connect_errors.server + measure_errors.server;
  long ambiguous = connect_errors.ambiguous + measure_errors.ambiguous;
  if (!server_alive || server > client) return "server";
  if (client > 0 && client >= server) return "client";
  if (ambiguous > 0) return "ambiguous";
  return "none";
}

Json run_ramp(Server& server, const std::vector<long>& levels,
              double duration, const ClientOptions& opts,
              const Json& fd_limit) {
  Json idle = idle_baseline(server);
  RampClient client;
  client.opts = opts;
  Json level_results = Json::array();
  long highest_full_level = 0;
  long max_held = 0;
  Json ceiling;

  for (size_t level_idx = 0; level_idx < levels.size();
       ++level_idx) {
    long target = levels[level_idx];
    // Shorter measure below 50k (see header): low levels connect
    // fast and saturate quickly; the full window is spent where
    // the ceiling actually is. Same schedule for every impl.
    // Open-loop keeps the full window at every level: cutting it
    // would cut the offered load the operator asked for.
    double level_duration =
        (!opts.open_loop() && target < 50000)
            ? std::min(duration, 2.0)
            : duration;
    double level_rate = opts.rate_for(target);
    server.reset_max_rss();
    server.poll_rss();
    Json rss_before = server.current_rss_mb();
    Json connect = client.connect_to(target, server);
    long held_after_connect = connect.get("held_after_connect")->i;
    max_held = std::max(max_held, held_after_connect);

    Json measure = Json::object();
    ErrorCounts measure_errors;
    double server_cpu0 = 0, server_cpu1 = 0;
    bool have_server_cpu = server.cpu_s(server_cpu0);
    double client_cpu0 = self_cpu_s();
    if (client.held() > 0 && server.alive()) {
      MeasureShared shared;
      shared.opts = opts;
      int threads = std::max(1, std::min(opts.threads(),
                                         (int)client.conns.size()));
      std::vector<std::vector<Conn*>> partitions(threads);
      for (size_t i = 0; i < client.conns.size(); ++i)
        partitions[i % threads].push_back(client.conns[i].get());
      std::vector<MeasureStats> per_thread(threads);
      // Small lead-in so every worker thread is inside its loop
      // before slot 0 is intended; without it thread-start skew
      // would be billed as send lag on the first slots.
      double started = now_s() + (level_rate > 0 ? 0.25 : 0.0);
      shared.start = started;
      shared.rate = level_rate;
      shared.threads = threads;
      shared.deadline = started + level_duration;
      shared.drain_deadline =
          shared.deadline +
          (level_rate > 0
               ? std::min(5.0, std::max(1.0, level_duration))
               : std::min(2.0, std::max(0.25, level_duration)));
      std::vector<std::thread> workers;
      for (int t = 0; t < threads; ++t)
        workers.emplace_back(measure_worker, partitions[t],
                             std::ref(shared), std::ref(per_thread[t]), t);
      // Monitor: RSS polling + server-death flag for workers.
      double last_poll = 0;
      bool any_alive = true;
      while (any_alive) {
        if (!server.alive()) shared.server_dead = true;
        double now = now_s();
        if (now - last_poll >= 0.25) {
          server.poll_rss();
          last_poll = now;
        }
        if (now >= shared.drain_deadline + 1.0) break;
        sleep_s(0.02);
        // Workers exit on their own at drain deadline; join below
        // bounds the wait. Peek via deadline only.
        if (now >= shared.drain_deadline) break;
        any_alive = true;
      }
      for (auto& w : workers) w.join();
      double elapsed = now_s() - started;

      MeasureStats total;
      for (auto& s : per_thread) {
        total.ops += s.ops;
        total.service.merge(s.service);
        total.corrected.merge(s.corrected);
        total.send_lag.merge(s.send_lag);
        total.offered += s.offered;
        total.sent += s.sent;
        total.late_sends += s.late_sends;
        total.dropped_no_idle += s.dropped_no_idle;
        total.dropped_stale += s.dropped_stale;
        total.dropped_send_error += s.dropped_send_error;
        total.completed_after_deadline += s.completed_after_deadline;
        total.errors.merge(s.errors);
        total.in_flight += s.in_flight;
        total.held_after += s.held_after;
      }
      // Drop dead connections from the carried set.
      client.conns.erase(
          std::remove_if(client.conns.begin(), client.conns.end(),
                         [](const std::unique_ptr<Conn>& c) {
                           return c->dead;
                         }),
          client.conns.end());
      long in_flight = total.in_flight;
      if (!server.alive() && client.held() > 0) {
        total.errors.add("server", "server_process_exited", client.held());
        client.close_all();
        in_flight = 0;
        total.held_after = 0;
      }
      measure_errors = total.errors;
      // Open-loop ops_sec is completions per offered window, not
      // per wall clock including drain; closed-loop keeps the
      // legacy wall-clock denominator.
      double ops_sec =
          level_rate > 0
              ? round_to(total.ops / level_duration, 1)
              : (elapsed > 0 ? round_to(total.ops / elapsed, 1) : 0);
      measure.set("held_before_measure", Json(held_after_connect));
      measure.set("held_after_measure", Json(total.held_after));
      measure.set("load_mode",
                  Json(level_rate > 0 ? "open_loop" : "closed_loop"));
      measure.set("offered_rate", Json(level_rate));
      measure.set("offered", Json(total.offered));
      measure.set("sent", Json(total.sent));
      measure.set("completed", Json(total.ops));
      measure.set("late", Json(total.late_sends));
      measure.set("late_sends", Json(total.late_sends));
      measure.set("late_threshold_ms", Json(opts.late_ms));
      measure.set("dropped", Json(total.dropped()));
      measure.set("dropped_no_idle", Json(total.dropped_no_idle));
      measure.set("dropped_stale", Json(total.dropped_stale));
      measure.set("dropped_send_error",
                  Json(total.dropped_send_error));
      measure.set("completed_after_deadline",
                  Json(total.completed_after_deadline));
      measure.set("ops_total", Json(total.ops));
      measure.set("ops_sec", Json(ops_sec));
      hist_fields(measure, "", total.service);
      hist_fields(measure, "service_", total.service);
      hist_fields(measure, "corrected_", total.corrected);
      hist_fields(measure, "send_lag_", total.send_lag);
      measure.set("latency_sample_size",
                  Json((long long)total.service.count));
      measure.set("latency_histogram_bucket_ratio",
                  Json(LatencyHistogram::kRatio));
      measure.set("errors", total.errors.as_dict());
      measure.set("in_flight_at_end", Json(in_flight));
      measure.set("duration_s", Json(round_to(elapsed, 3)));
      // CPU fields filled after rss_after is known, below.
      measure.set("_elapsed", Json(elapsed));
      measure.set("_ops_sec_raw", Json(ops_sec));
      measure.set("_held_after", Json(total.held_after));
    } else {
      measure.set("held_before_measure", Json(client.held()));
      measure.set("held_after_measure", Json(client.held()));
      measure.set("load_mode",
                  Json(level_rate > 0 ? "open_loop" : "closed_loop"));
      measure.set("offered_rate", Json(level_rate));
      measure.set("offered", Json(0L));
      measure.set("sent", Json(0L));
      measure.set("completed", Json(0L));
      measure.set("late", Json(0L));
      measure.set("late_sends", Json(0L));
      measure.set("late_threshold_ms", Json(opts.late_ms));
      measure.set("dropped", Json(0L));
      measure.set("dropped_no_idle", Json(0L));
      measure.set("dropped_stale", Json(0L));
      measure.set("dropped_send_error", Json(0L));
      measure.set("completed_after_deadline", Json(0L));
      measure.set("ops_total", Json(0L));
      measure.set("ops_sec", Json(0L));
      hist_fields(measure, "", LatencyHistogram());
      hist_fields(measure, "service_", LatencyHistogram());
      hist_fields(measure, "corrected_", LatencyHistogram());
      hist_fields(measure, "send_lag_", LatencyHistogram());
      measure.set("latency_sample_size", Json(0L));
      measure.set("latency_histogram_bucket_ratio",
                  Json(LatencyHistogram::kRatio));
      measure.set("errors", ErrorCounts().as_dict());
      measure.set("in_flight_at_end", Json(0L));
      measure.set("duration_s", Json(0L));
      measure.set("_elapsed", Json(0.0));
      measure.set("_ops_sec_raw", Json(0.0));
      measure.set("_held_after", Json(client.held()));
    }
    double client_cpu1 = self_cpu_s();
    have_server_cpu = have_server_cpu && server.cpu_s(server_cpu1);
    server.poll_rss();

    // Settle queued replies before the next level's connects
    // (see RampClient::settle). Not after the last level.
    RampClient::SettleResult settle_res;
    if (level_idx + 1 < levels.size() && client.held() > 0 &&
        server.alive())
      settle_res = client.settle(server);

    bool full = held_after_connect >= target && server.alive();
    if (full) highest_full_level = target;
    // Rebuild connect error counts for limiting factor.
    ErrorCounts connect_errors;
    if (const Json* ce = connect.get("connect_errors")) {
      if (const Json* sides = ce->get("by_side")) {
        connect_errors.client = sides->get("client")->i;
        connect_errors.server = sides->get("server")->i;
        connect_errors.ambiguous = sides->get("ambiguous")->i;
      }
    }
    std::string limiting =
        limiting_factor(connect_errors, measure_errors, server.alive());

    Json level = Json::object();
    level.set("target_connections", Json(target));
    level.set("measure_duration_s", Json(level_duration));
    level.set("settle_s", Json(settle_res.settle_s));
    level.set("settle_drained_replies",
              Json(settle_res.drained_replies));
    level.set("settle_errors", Json(settle_res.errors));
    for (const auto& kv : connect.obj) level.set(kv.first, kv.second);
    double elapsed = measure.get("_elapsed")->as_double();
    double ops_sec = measure.get("_ops_sec_raw")->as_double();
    for (const auto& kv : measure.obj)
      if (kv.first[0] != '_') level.set(kv.first, kv.second);
    level.set("connections_held", Json(held_after_connect));
    level.set("server_rss_before_mb", rss_before);
    Json rss_after = server.current_rss_mb();
    level.set("server_rss_after_mb", rss_after);
    level.set("server_max_rss_mb", server.max_rss_mb());
    add_cpu_fields(level, server_cpu1 - server_cpu0, have_server_cpu,
                   client_cpu1 - client_cpu0, elapsed, ops_sec, rss_after,
                   idle, held_after_connect);
    level.set("server_alive_after_level", Json(server.alive()));
    level.set("level_fully_held", Json(full));
    level.set("limiting_factor", Json(limiting));
    level_results.arr.push_back(level);

    if (!full) {
      ceiling = Json::object();
      ceiling.set("failed_target", Json(target));
      ceiling.set("highest_fully_held_level", Json(highest_full_level));
      ceiling.set("max_connections_held", Json(max_held));
      ceiling.set("limiting_factor", Json(limiting));
      ceiling.set(
          "interpretation",
          Json(limiting == "client"
                   ? "client limit reached; this does not prove the "
                     "server ceiling"
                   : limiting == "server"
                         ? "server-side failure at this target"
                         : "failure side is ambiguous from the observed "
                           "errors"));
      break;
    }
  }
  client.close_all();

  if (ceiling.is_null()) {
    ceiling = Json::object();
    ceiling.set("failed_target", Json());
    ceiling.set("highest_fully_held_level", Json(highest_full_level));
    ceiling.set("max_connections_held", Json(max_held));
    ceiling.set("limiting_factor", Json("none"));
    ceiling.set("interpretation",
                Json("every requested level was fully held; the ceiling "
                     "is above the largest requested level, not measured"));
  }

  Json result = Json::object();
  result.set("idle_baseline", idle);
  result.set("levels", level_results);
  result.set("ceiling", ceiling);
  result.set("client_fd_limit", fd_limit);
  result.set("client_ephemeral_port_range", ephemeral_port_range());
  result.set("client_note",
             Json("One load-generator process/source IP to one destination "
                  "IP:port is bounded by its fd limit and ephemeral ports. "
                  "A client-limited level must not be reported as a server "
                  "ceiling."));
  return result;
}

}  // namespace

#include <filesystem>

namespace {

// --------------------------------------------------------- fixed load mode

struct FixedShared {
  ClientOptions opts;
  double deadline = 0;
  std::atomic<long> ops{0};
  std::atomic<long> sent{0};
  std::atomic<long> errors{0};
  std::atomic<long> connected_now{0};
  std::atomic<long> connected_peak{0};
};

struct FixedSlot {
  Conn conn;
  enum State { Connecting, Connected, WaitReconnect, Done } state =
      WaitReconnect;
  double reconnect_at = 0;
  double connect_deadline = 0;
  bool counted_connected = false;
};

void fixed_worker(std::vector<long> worker_ids, FixedShared& shared,
                  LatencyHistogram& latencies) {
  int ep = ::epoll_create1(0);
  std::vector<FixedSlot> slots(worker_ids.size());
  for (size_t i = 0; i < slots.size(); ++i) {
    slots[i].conn.worker_id = worker_ids[i];
    slots[i].reconnect_at = 0;  // connect immediately
  }
  long attempt_index = worker_ids.empty() ? 0 : worker_ids[0];

  auto close_slot = [&](FixedSlot& slot) {
    if (slot.conn.fd >= 0) {
      ::epoll_ctl(ep, EPOLL_CTL_DEL, slot.conn.fd, nullptr);
      ::close(slot.conn.fd);
      slot.conn.fd = -1;
    }
    if (slot.counted_connected) {
      shared.connected_now -= 1;
      slot.counted_connected = false;
    }
    slot.conn.inbuf.clear();
    slot.conn.outbuf.clear();
    slot.conn.out_off = 0;
    slot.conn.stamps.clear();
    slot.conn.interest = 0;
  };

  auto start_connect = [&](FixedSlot& slot) {
    int err = 0;
    int fd = make_client_socket(shared.opts, attempt_index++, err);
    if (fd < 0) {
      shared.errors += 1;
      slot.state = FixedSlot::WaitReconnect;
      slot.reconnect_at = now_s() + 0.05;
      return;
    }
    slot.conn.fd = fd;
    sockaddr_in addr = server_addr(shared.opts.port);
    int r = ::connect(fd, (sockaddr*)&addr, sizeof(addr));
    if (r == 0) {
      set_nodelay(fd);
      slot.state = FixedSlot::Connected;
      slot.counted_connected = true;
      long now_connected = ++shared.connected_now;
      long peak = shared.connected_peak.load();
      while (now_connected > peak &&
             !shared.connected_peak.compare_exchange_weak(peak,
                                                          now_connected)) {
      }
      epoll_event ev{};
      ev.events = EPOLLIN;
      ev.data.ptr = &slot;
      ::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
      slot.conn.interest = EPOLLIN;
    } else if (errno == EINPROGRESS || errno == EALREADY ||
               errno == EWOULDBLOCK) {
      slot.state = FixedSlot::Connecting;
      slot.connect_deadline = now_s() + 5.0;
      epoll_event ev{};
      ev.events = EPOLLOUT;
      ev.data.ptr = &slot;
      ::epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev);
      slot.conn.interest = EPOLLOUT;
    } else {
      ::close(fd);
      slot.conn.fd = -1;
      shared.errors += 1;
      slot.state = FixedSlot::WaitReconnect;
      slot.reconnect_at = now_s() + 0.05;
    }
  };

  auto op_failed = [&](FixedSlot& slot) {
    shared.errors += 1;
    close_slot(slot);
    if (now_s() < shared.deadline) {
      slot.state = FixedSlot::WaitReconnect;
      slot.reconnect_at = now_s() + 0.02;
    } else {
      slot.state = FixedSlot::Done;
    }
  };

  std::vector<epoll_event> events(4096);
  char buf[65536];
  while (true) {
    double now = now_s();
    bool all_done = true;
    double next_timer = now + 0.05;
    for (auto& slot : slots) {
      if (slot.state == FixedSlot::Done) continue;
      all_done = false;
      if (slot.state == FixedSlot::WaitReconnect) {
        if (now >= shared.deadline) {
          slot.state = FixedSlot::Done;
        } else if (now >= slot.reconnect_at) {
          start_connect(slot);
        } else {
          next_timer = std::min(next_timer, slot.reconnect_at);
        }
      } else if (slot.state == FixedSlot::Connecting) {
        next_timer = std::min(next_timer, slot.connect_deadline);
        if (now >= slot.connect_deadline) {
          close_slot(slot);
          shared.errors += 1;
          if (now < shared.deadline) {
            slot.state = FixedSlot::WaitReconnect;
            slot.reconnect_at = now + 0.05;
          } else {
            slot.state = FixedSlot::Done;
          }
        }
      } else if (slot.state == FixedSlot::Connected) {
        // Top up outstanding commands before the deadline.
        while ((int)slot.conn.awaiting() < shared.opts.pipeline &&
               now < shared.deadline) {
          int err = 0;
          if (!queue_command(slot.conn, shared.opts, ep, err)) {
            op_failed(slot);
            break;
          }
          shared.sent += 1;
        }
        if (slot.state == FixedSlot::Connected &&
            slot.conn.awaiting() == 0 && now >= shared.deadline) {
          close_slot(slot);
          slot.state = FixedSlot::Done;
        } else if (!slot.conn.stamps.empty()) {
          next_timer =
              std::min(next_timer, slot.conn.stamps.front().sent + 5.0);
          if (now >= slot.conn.stamps.front().sent + 5.0)
            op_failed(slot);
        }
      }
    }
    if (all_done) break;

    int timeout_ms =
        (int)(std::max(0.0, std::min(0.05, next_timer - now_s())) * 1000);
    int n = ::epoll_wait(ep, events.data(), (int)events.size(), timeout_ms);
    if (n < 0) {
      if (errno == EINTR) continue;
      break;
    }
    for (int i = 0; i < n; ++i) {
      FixedSlot* slot = (FixedSlot*)events[i].data.ptr;
      if (slot->state == FixedSlot::Connecting) {
        int err = 0;
        socklen_t len = sizeof(err);
        ::getsockopt(slot->conn.fd, SOL_SOCKET, SO_ERROR, &err, &len);
        if (err == 0) {
          set_nodelay(slot->conn.fd);
          slot->state = FixedSlot::Connected;
          slot->counted_connected = true;
          long now_connected = ++shared.connected_now;
          long peak = shared.connected_peak.load();
          while (now_connected > peak &&
                 !shared.connected_peak.compare_exchange_weak(
                     peak, now_connected)) {
          }
          epoll_event ev{};
          ev.events = EPOLLIN;
          ev.data.ptr = slot;
          ::epoll_ctl(ep, EPOLL_CTL_MOD, slot->conn.fd, &ev);
          slot->conn.interest = EPOLLIN;
        } else {
          close_slot(*slot);
          shared.errors += 1;
          if (now_s() < shared.deadline) {
            slot->state = FixedSlot::WaitReconnect;
            slot->reconnect_at = now_s() + 0.05;
          } else {
            slot->state = FixedSlot::Done;
          }
        }
        continue;
      }
      if (slot->state != FixedSlot::Connected) continue;
      uint32_t mask = events[i].events;
      if ((mask & EPOLLOUT) && slot->conn.out_pending()) {
        bool failed = false;
        while (slot->conn.out_pending()) {
          ssize_t w = ::send(slot->conn.fd,
                             slot->conn.outbuf.data() + slot->conn.out_off,
                             slot->conn.outbuf.size() - slot->conn.out_off,
                             MSG_NOSIGNAL);
          if (w > 0) {
            slot->conn.out_off += (size_t)w;
          } else if (w < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
          } else {
            failed = true;
            break;
          }
        }
        if (failed) {
          op_failed(*slot);
          continue;
        }
        if (!slot->conn.out_pending()) {
          slot->conn.outbuf.clear();
          slot->conn.out_off = 0;
          if (slot->conn.interest != EPOLLIN) {
            epoll_event ev{};
            ev.events = EPOLLIN;
            ev.data.ptr = slot;
            ::epoll_ctl(ep, EPOLL_CTL_MOD, slot->conn.fd, &ev);
            slot->conn.interest = EPOLLIN;
          }
        }
      }
      if (mask & (EPOLLIN | EPOLLHUP | EPOLLERR)) {
        ssize_t r = ::recv(slot->conn.fd, buf, sizeof(buf), 0);
        if (r <= 0) {
          if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) continue;
          op_failed(*slot);
          continue;
        }
        slot->conn.inbuf.append(buf, (size_t)r);
        size_t pos;
        bool failed = false;
        while ((pos = slot->conn.inbuf.find('\n')) != std::string::npos) {
          std::string reply = trim(slot->conn.inbuf.substr(0, pos));
          slot->conn.inbuf.erase(0, pos + 1);
          if (reply.rfind("-ERR", 0) == 0) {
            failed = true;
            break;
          }
          if (!slot->conn.stamps.empty()) {
            latencies.add((now_s() - slot->conn.stamps.front().sent) *
                          1000);
            slot->conn.stamps.pop_front();
            shared.ops += 1;
          }
          if (shared.opts.pipeline == 1) break;
        }
        if (failed) op_failed(*slot);
      }
    }
  }
  ::close(ep);
}

Json run_fixed(Server& server, long connections, double duration,
               const ClientOptions& opts) {
  Json idle = idle_baseline(server);
  FixedShared shared;
  shared.opts = opts;
  int threads = std::max(1, std::min(opts.threads(), (int)connections));
  std::vector<std::vector<long>> partitions(threads);
  for (long i = 0; i < connections; ++i)
    partitions[i % threads].push_back(i);
  std::vector<LatencyHistogram> per_thread_lat(threads);

  double server_cpu0 = 0, server_cpu1 = 0;
  bool have_server_cpu = server.cpu_s(server_cpu0);
  double client_cpu0 = self_cpu_s();
  double started = now_s();
  shared.deadline = started + duration;
  std::vector<std::thread> workers;
  for (int t = 0; t < threads; ++t)
    workers.emplace_back(fixed_worker, partitions[t], std::ref(shared),
                         std::ref(per_thread_lat[t]));
  Json last_rss = server.current_rss_mb();
  double last_poll = 0;
  // Poll RSS while workers run; join with periodic checks is not
  // available, so watch deadline + drain bound (op timeout 5 s).
  while (now_s() < shared.deadline + 6.0) {
    double now = now_s();
    if (now - last_poll >= 0.25) {
      server.poll_rss();
      Json cur = server.current_rss_mb();
      if (!cur.is_null()) last_rss = cur;
      last_poll = now;
    }
    if (now >= shared.deadline && shared.connected_now.load() == 0) break;
    sleep_s(0.02);
  }
  for (auto& w : workers) w.join();
  double elapsed = now_s() - started;
  double client_cpu1 = self_cpu_s();
  have_server_cpu = have_server_cpu && server.cpu_s(server_cpu1);
  server.poll_rss();

  LatencyHistogram lat;
  for (auto& v : per_thread_lat) lat.merge(v);
  long ops = shared.ops.load();
  double ops_sec = elapsed > 0 ? round_to(ops / elapsed, 1) : 0;

  Json j = Json::object();
  j.set("idle_baseline", idle);
  j.set("connections_requested", Json(connections));
  j.set("connections_held", Json(shared.connected_peak.load()));
  // Fixed mode is closed-loop (open-loop --rate routes through
  // the ramp path as a single held level; see run_impl).
  j.set("load_mode", Json("closed_loop"));
  j.set("offered_rate", Json(0.0));
  j.set("offered", Json(shared.sent.load()));
  j.set("sent", Json(shared.sent.load()));
  j.set("completed", Json(ops));
  j.set("late", Json(0L));
  j.set("late_sends", Json(0L));
  j.set("dropped", Json(0L));
  j.set("ops_total", Json(ops));
  j.set("ops_sec", Json(ops_sec));
  hist_fields(j, "", lat);
  hist_fields(j, "service_", lat);
  hist_fields(j, "corrected_", lat);
  LatencyHistogram zero_lag;
  for (long i = 0; i < shared.sent.load(); ++i) zero_lag.add(0);
  hist_fields(j, "send_lag_", zero_lag);
  j.set("latency_sample_size", Json((long long)lat.count));
  j.set("latency_histogram_bucket_ratio",
        Json(LatencyHistogram::kRatio));
  j.set("errors", Json(shared.errors.load()));
  j.set("server_max_rss_mb", server.max_rss_mb());
  j.set("server_rss_after_mb", last_rss);
  add_cpu_fields(j, server_cpu1 - server_cpu0, have_server_cpu,
                 client_cpu1 - client_cpu0, elapsed, ops_sec, last_rss, idle,
                 shared.connected_peak.load());
  j.set("duration_s", Json(round_to(elapsed, 3)));
  return j;
}

// ----------------------------------------------------- kill-test/failover

Json run_kill_test(const BenchConfig& cfg, const std::string& impl, int port,
                   const std::string& data_dir, double ready_timeout,
                   const std::string& extra_args = "") {
  Server server(cfg, impl, port, data_dir, "", "", false, extra_args);
  try {
    server.start(ready_timeout);
    std::string reply;
    double lat = 0;
    if (!one_cmd(port, "SET bench-kill-key survive-me", reply, lat) ||
        reply != "+OK") {
      Json j = Json::object();
      j.set("mode", Json("kill-test"));
      j.set("impl", Json(impl));
      j.set("ok", Json(false));
      j.set("error", Json("SET before kill failed, reply='" + reply + "'"));
      server.stop();
      return j;
    }
    server.kill_hard();
    double t0 = now_s();
    server.start(ready_timeout);
    Json first_ping_ms;
    for (int i = 0; i < 100; ++i) {
      if (one_cmd(port, "PING", reply, lat) && reply == "+PONG") {
        first_ping_ms = Json(round_to((now_s() - t0) * 1000, 1));
        break;
      }
      sleep_s(0.1);
    }
    std::string got;
    bool got_ok = one_cmd(port, "GET bench-kill-key", got, lat);
    Json j = Json::object();
    j.set("mode", Json("kill-test"));
    j.set("impl", Json(impl));
    j.set("recovery_ms", first_ping_ms);
    j.set("time_to_first_ping_ms", first_ping_ms);
    j.set("data_survived", Json(got_ok && got == "$survive-me"));
    j.set("get_after_restart", got_ok ? Json(got) : Json());
    server.stop();
    return j;
  } catch (...) {
    server.stop();  // never orphan the server
    throw;
  }
}

Json run_failover(const BenchConfig& cfg, const std::string& impl, int port,
                  const std::string& data_dir, double ready_timeout,
                  double failover_timeout,
                  const std::string& extra_args = "") {
  int port_a = port, port_b = port + 1;
  Server node_a(cfg, impl, port_a, data_dir + "/node-a",
                "127.0.0.1:" + std::to_string(port_b), "", false,
                extra_args);
  Server node_b(cfg, impl, port_b, data_dir + "/node-b",
                "127.0.0.1:" + std::to_string(port_a), "", false,
                extra_args);
  try {
    node_a.start(ready_timeout);
    node_b.start(ready_timeout);
    std::string reply;
    double lat = 0;
    if (!one_cmd(port_a, "SET bench-failover-key replicated", reply, lat) ||
        reply != "+OK") {
      Json j = Json::object();
      j.set("mode", Json("failover"));
      j.set("impl", Json(impl));
      j.set("ok", Json(false));
      j.set("error", Json("SET on node A failed, reply='" + reply + "'"));
      node_a.stop();
      node_b.stop();
      return j;
    }
    node_a.kill_hard();
    double t0 = now_s();
    bool visible = false;
    double deadline = t0 + failover_timeout;
    while (now_s() < deadline) {
      std::string got;
      if (one_cmd(port_b, "GET bench-failover-key", got, lat) &&
          got == "$replicated") {
        visible = true;
        break;
      }
      sleep_s(0.1);
    }
    Json j = Json::object();
    j.set("mode", Json("failover"));
    j.set("impl", Json(impl));
    j.set("failover_ms",
          visible ? Json(round_to((now_s() - t0) * 1000, 1)) : Json());
    j.set("key_visible_on_b", Json(visible));
    node_a.stop();
    node_b.stop();
    return j;
  } catch (...) {
    node_a.stop();
    node_b.stop();
    throw;
  }
}

// ------------------------------------------------------------- run driver

struct RunOptions {
  std::string impl;
  long connections = 1000;
  double duration = 10;
  std::vector<long> ramp;  // empty = fixed mode
  int port = -1;
  std::string data_dir;
  std::string workload = "mixed";
  bool kill_test = false;
  bool failover = false;
  std::string workers;
  bool has_workers = false;
  bool vm = false;  // zig only: same binary with --vm (zwasm actors)
  bool uring = false;  // zig only: --uring multi-reactor io_uring
  ClientOptions client;
};

// Returns {result_json, exit_code}. Throws runtime_error on harness
// error (server failed to start), like the previous harness exit 1.
std::pair<Json, int> run_impl(const BenchConfig& cfg, const RunOptions& o,
                              const Json& fd_limit) {
  const Json* defaults = cfg.defaults();
  double ready_timeout =
      defaults && defaults->get("ready_timeout_s")
          ? defaults->get("ready_timeout_s")->as_double(30)
          : 30;
  double failover_timeout =
      defaults && defaults->get("failover_timeout_s")
          ? defaults->get("failover_timeout_s")->as_double(30)
          : 30;
  int port = o.port;
  if (port < 0) {
    const char* key = o.impl == "zig" ? "zig_port" : "erlang_port";
    port = defaults && defaults->get(key)
               ? (int)defaults->get(key)->as_double(5555)
               : 5555;
  }

  const Json* entry = cfg.impl_entry(o.impl);
  std::string binary =
      entry && entry->get("binary") ? entry->get("binary")->as_string() : "";
  std::string binary_path = expand_path(binary, cfg.root);
  if (!path_exists(binary_path)) {
    std::string reason = entry && entry->get("missing_message")
                             ? entry->get("missing_message")->as_string()
                             : "not available";
    std::fprintf(stderr, "%s: %s does not exist; skipping, no results "
                         "fabricated.\n",
                 reason.c_str(), binary_path.c_str());
    Json j = Json::object();
    j.set("impl", Json(o.impl));
    j.set("skipped", Json(true));
    j.set("reason", Json(reason));
    return {j, 2};
  }

  ClientOptions client = o.client;
  client.port = port;
  client.workload = o.workload;
  long max_connections = o.connections;
  for (long level : o.ramp) max_connections = std::max(max_connections, level);
  client.ensure_source_ips(max_connections);

  const std::string extra_args =
      o.vm ? "--vm" : (o.uring ? "--uring" : "");
  Json result;
  std::string serving_evidence;
  if (o.kill_test) {
    result = run_kill_test(cfg, o.impl, port, o.data_dir, ready_timeout,
                           extra_args);
  } else if (o.failover) {
    result = run_failover(cfg, o.impl, port, o.data_dir, ready_timeout,
                          failover_timeout, extra_args);
  } else {
    Server server(cfg, o.impl, port, o.data_dir, "", o.workers,
                  o.has_workers, extra_args);
    server.start(ready_timeout);
    try {
      // Open-loop needs held connections to schedule against, so
      // --rate with --connections and no --ramp is a single-level
      // ramp (same JSON shape as a ramp level), not fixed mode's
      // reconnect churn.
      std::vector<long> ramp = o.ramp;
      if (ramp.empty() && client.open_loop()) ramp = {o.connections};
      if (!ramp.empty()) {
        Json ramp_result =
            run_ramp(server, ramp, o.duration, client, fd_limit);
        result = Json::object();
        result.set("mode", Json("ramp"));
        result.set("impl", Json(o.impl));
        result.set("workload", Json(o.workload));
        Json levels = Json::array();
        for (long l : ramp) levels.arr.push_back(Json(l));
        result.set("requested_levels", levels);
        result.set("duration_per_level_s", Json(o.duration));
        for (const auto& kv : ramp_result.obj)
          result.set(kv.first, kv.second);
      } else {
        Json load = run_fixed(server, o.connections, o.duration, client);
        result = Json::object();
        result.set("mode", Json("load"));
        result.set("impl", Json(o.impl));
        result.set("workload", Json(o.workload));
        result.set("client_fd_limit", fd_limit);
        result.set("client_ephemeral_port_range", ephemeral_port_range());
        for (const auto& kv : load.obj) result.set(kv.first, kv.second);
      }
    } catch (...) {
      server.stop();
      throw;
    }
    serving_evidence = server.log_evidence();
    server.stop();
  }
  result.set("port", Json(port));
  if (!serving_evidence.empty())
    result.set("serving_path_evidence", Json(serving_evidence));
  if (o.impl == "zig") {
    result.set("vm", Json(o.vm));
    result.set("uring", Json(o.uring));
    if (!o.vm)
      result.set("workers",
                 Json(o.has_workers ? o.workers : "auto (server default)"));
  }
  result.set("harness", Json("cpp"));
  result.set("load_mode",
             Json(client.open_loop() ? "open_loop" : "closed_loop"));
  result.set("rate", Json(client.rate));
  result.set("rate_per_conn", Json(client.rate_per_conn));
  result.set("late_ms", Json(client.late_ms));
  result.set("max_lag_ms", Json(client.max_lag_ms));
  result.set("pipeline", Json(client.pipeline));
  result.set("client_threads", Json(client.threads()));
  Json source_ips = Json::array();
  for (const std::string& ip : client.source_ips)
    source_ips.arr.push_back(Json(ip));
  result.set("source_ips", source_ips);
  return {result, 0};
}

// ---------------------------------------------------------- compare driver

std::string fmt_json(const Json* v, const std::string& suffix = "") {
  if (!v || v->is_null()) return "n/a";
  switch (v->type) {
    case Json::Int: return std::to_string(v->i) + suffix;
    case Json::Double: return fmt_py(v->d) + suffix;
    case Json::Bool: return v->b ? "true" : "false";
    case Json::String: return v->s + suffix;
    default: return "n/a";
  }
}

long error_total(const Json* errors) {
  if (!errors) return 0;
  if (errors->type == Json::Object) {
    const Json* total = errors->get("total");
    return total ? total->i : 0;
  }
  return errors->i;
}

std::vector<std::string> ramp_md_lines(
    const std::vector<std::pair<std::string, Json>>& results,
    const std::vector<long>& levels, double duration,
    const std::string& workload) {
  std::string level_list;
  for (size_t i = 0; i < levels.size(); ++i) {
    if (i) level_list += ",";
    level_list += std::to_string(levels[i]);
  }
  std::vector<std::string> lines = {
      "Ramp levels: " + level_list + "; measured " +
          fmt_py(std::min(duration, 2.0)) +
          "s per level below 50k, " + fmt_py(duration) +
          "s per level at 50k and above, open-loop keeps the full "
          "window at every level (same schedule for every impl; "
          "per-level measure_duration_s is the record); workload: " +
          workload +
          ". Connections are cumulative: connections opened for one "
          "level stay open for the next. Both impls use identical "
          "parameters and run sequentially. Latency columns are "
          "service latency (reply - actual send) unless marked "
          "Corr (reply - intended send, open-loop); p99.9 comes "
          "from a 0.5%-bucket histogram over every completed op.",
      "",
  };
  for (const auto& [label, result] : results) {
    lines.push_back("## " + label);
    lines.push_back("");
    const Json* skipped = result.get("skipped");
    const Json* error = result.get("error");
    if ((skipped && skipped->b) || error) {
      lines.push_back("SKIPPED/ERROR — " +
                      (result.get("reason")
                           ? result.get("reason")->as_string()
                           : error->as_string()));
      lines.push_back("");
      continue;
    }
    if (const Json* ev = result.get("serving_path_evidence")) {
      lines.push_back("Serving path evidence: " + ev->as_string());
      lines.push_back("");
    }
    lines.push_back(
        "| Target | Held | Ops/sec | p50 | p99 | p99.9 | Corr p99 | "
        "Corr p99.9 | Send-lag p99 | Offered | Completed | Late | "
        "Dropped | Connect errors | Measure errors | Server max RSS | "
        "Server CPU | Client CPU | Ops/core | Bytes/conn | "
        "Limiting factor |");
    lines.push_back(
        "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
        "---:|---:|---:|---:|---:|---:|---:|---:|---|");
    if (const Json* lv = result.get("levels")) {
      for (const Json& level : lv->arr) {
        lines.push_back(
            "| " + fmt_json(level.get("target_connections")) + " | " +
            fmt_json(level.get("connections_held")) + " | " +
            fmt_json(level.get("ops_sec")) + " | " +
            fmt_json(level.get("p50_ms"), " ms") + " | " +
            fmt_json(level.get("p99_ms"), " ms") + " | " +
            fmt_json(level.get("p99_9_ms"), " ms") + " | " +
            fmt_json(level.get("corrected_p99_ms"), " ms") + " | " +
            fmt_json(level.get("corrected_p99_9_ms"), " ms") + " | " +
            fmt_json(level.get("send_lag_p99_ms"), " ms") + " | " +
            fmt_json(level.get("offered")) + " | " +
            fmt_json(level.get("completed")) + " | " +
            fmt_json(level.get("late")) + " | " +
            fmt_json(level.get("dropped")) + " | " +
            std::to_string(error_total(level.get("connect_errors"))) +
            " | " + std::to_string(error_total(level.get("errors"))) +
            " | " + fmt_json(level.get("server_max_rss_mb"), " MB") +
            " | " + fmt_json(level.get("server_cpu_pct"), "%") + " | " +
            fmt_json(level.get("client_cpu_pct"), "%") + " | " +
            fmt_json(level.get("ops_per_core")) + " | " +
            fmt_json(level.get("bytes_per_conn")) + " | " +
            fmt_json(level.get("limiting_factor")) + " |");
      }
    }
    const Json* ceiling = result.get("ceiling");
    const Json* idle = result.get("idle_baseline");
    lines.push_back("");
    lines.push_back(
        "Ceiling: highest fully held level " +
        fmt_json(ceiling ? ceiling->get("highest_fully_held_level")
                         : nullptr) +
        "; max held " +
        fmt_json(ceiling ? ceiling->get("max_connections_held") : nullptr) +
        "; failed target " +
        fmt_json(ceiling ? ceiling->get("failed_target") : nullptr) +
        "; limiting factor " +
        fmt_json(ceiling ? ceiling->get("limiting_factor") : nullptr) +
        ". " +
        (ceiling && ceiling->get("interpretation")
             ? ceiling->get("interpretation")->as_string()
             : ""));
    lines.push_back(
        "Idle baseline (0 connections): RSS " +
        fmt_json(idle ? idle->get("idle_rss_mb") : nullptr, " MB") +
        ", CPU " + fmt_json(idle ? idle->get("idle_cpu_pct") : nullptr, "%") +
        ". Bytes/conn = (RSS after measure - idle RSS) / held. "
        "CPU% normalized: 100% = one core.");
    const Json* fd = result.get("client_fd_limit");
    const Json* eph = result.get("client_ephemeral_port_range");
    lines.push_back("Client fd limit: " + (fd ? fd->dump() : "n/a") +
                    "; ephemeral ports: " + (eph ? eph->dump() : "n/a") +
                    ".");
    lines.push_back("");
  }
  lines.push_back(
      "Honest limits: above 20k connections the client binds across "
      "127/8 loopback aliases (one source IP caps ~28k ephemeral "
      "ports); client and server share this machine, so CPU columns "
      "show who saturates first. A true 500k-1M test needs a large "
      "server host, multiple load-generator machines, and sysctl/fd "
      "tuning on both sides.");
  return lines;
}

std::vector<std::string> load_md_lines(
    const std::vector<std::pair<std::string, Json>>& results,
    long connections, double duration, const std::string& workload) {
  std::vector<std::string> lines = {
      "Connections: " + std::to_string(connections) +
          ", duration: " + fmt_py(duration) + "s, workload: " + workload +
          ". Same parameters for both impls, run sequentially.",
      "",
  };
  std::string header = "| Metric |";
  std::string sep = "|---|";
  for (const auto& [label, _] : results) {
    header += " " + label + " |";
    sep += "---|";
  }
  lines.push_back(header);
  lines.push_back(sep);
  auto row = [&](const std::string& label, const std::string& key,
                 const std::string& suffix = "") {
    std::string line = "| " + label + " |";
    for (const auto& [_, result] : results)
      line += " " + fmt_json(result.get(key), suffix) + " |";
    lines.push_back(line);
  };
  row("Connections requested", "connections_requested");
  row("Connections held", "connections_held");
  row("Ops total", "ops_total");
  row("Ops/sec", "ops_sec");
  row("p50 latency", "p50_ms", " ms");
  row("p99 latency", "p99_ms", " ms");
  row("p99.9 latency", "p99_9_ms", " ms");
  row("Corrected p99 latency", "corrected_p99_ms", " ms");
  row("Corrected p99.9 latency", "corrected_p99_9_ms", " ms");
  row("Send-lag p99", "send_lag_p99_ms", " ms");
  row("Offered", "offered");
  row("Completed", "completed");
  row("Late sends", "late");
  row("Dropped", "dropped");
  row("Max latency", "max_ms", " ms");
  row("Mean latency", "mean_ms", " ms");
  row("Errors", "errors");
  row("Server max RSS", "server_max_rss_mb", " MB");
  row("Server CPU", "server_cpu_pct", "%");
  row("Client CPU", "client_cpu_pct", "%");
  row("Ops/core", "ops_per_core");
  row("Bytes/conn", "bytes_per_conn");
  row("Duration", "duration_s", " s");
  lines.push_back("");
  for (const auto& [label, result] : results) {
    const Json* skipped = result.get("skipped");
    if (skipped && skipped->b)
      lines.push_back("- " + label + ": SKIPPED — " +
                      result.get("reason")->as_string());
    else if (result.get("error"))
      lines.push_back("- " + label + ": ERROR — " +
                      result.get("error")->as_string());
  }
  lines.push_back("");
  lines.push_back(
      "Honest limits: above 20k connections the client binds across "
      "127/8 loopback aliases (one source IP caps ~28k ephemeral "
      "ports); client and server share this machine, so CPU columns "
      "show who saturates first. A true 500k-1M test needs a large "
      "server host, multiple load-generator machines, and sysctl/fd "
      "tuning on both sides.");
  return lines;
}

int compare_main(const BenchConfig& cfg, const RunOptions& base) {
  Json fd_limit = raise_fd_limit();
  const Json* defaults = cfg.defaults();
  int zig_port = defaults && defaults->get("zig_port")
                     ? (int)defaults->get("zig_port")->as_double(5555)
                     : 5555;
  int erlang_port = defaults && defaults->get("erlang_port")
                        ? (int)defaults->get("erlang_port")->as_double(5556)
                        : 5556;
  char stamp_buf[32];
  std::time_t t = std::time(nullptr);
  std::strftime(stamp_buf, sizeof(stamp_buf), "%Y%m%d-%H%M%S",
                std::localtime(&t));
  std::string stamp = stamp_buf;
  std::string results_dir = cfg.bench_dir + "/results";
  mkdir_p(results_dir);

  // /tmp hygiene: it is a 512 MB tmpfs on this VM. Remove stale bench
  // run dirs so they cannot accumulate and fill it.
  std::error_code ec;
  for (const auto& entry : std::filesystem::directory_iterator("/tmp", ec)) {
    std::string name = entry.path().filename().string();
    if (name.rfind("beat-bench-", 0) == 0)
      std::filesystem::remove_all(entry.path(), ec);
  }

  struct Entry {
    std::string label, impl;
    int port;
    std::string workers;
    bool has_workers;
    bool vm;
    bool uring;
    int source_ip_base;
  };
  // Zig runs three ways: --workers 1 (exact single-core path),
  // --workers auto (multi-core reactors, the fair fight against
  // Erlang's all-scheduler BEAM), and --vm (same binary, request
  // execution inside zwasm WASM actors, single host thread).
  // Erlang has no worker knob.
  // Each impl gets its own 127.<base>.x.y source range so TIME_WAIT
  // sockets from the previous impl cannot exhaust the next impl's
  // ephemeral-port space at 50k+ connections.
  std::vector<Entry> entries = {
      {"zig-single", "zig", zig_port, "1", true, false, false, 0},
      {"zig-multi", "zig", zig_port, "auto", true, false, false, 1},
      {"zig-uring", "zig", zig_port, "auto", true, false, true, 4},
      {"zig-vm", "zig", zig_port, "", false, true, false, 3},
      {"erlang", "erlang", erlang_port, "", false, false, false, 2},
  };
  std::vector<std::pair<std::string, Json>> results;

  // Results are rewritten after EVERY impl, not only at the end:
  // at 350k an impl can OOM or hang on the shared CI box, and if
  // the harness is killed mid-impl the impls that already finished
  // must still be on disk for the artifact upload. "complete" is
  // false until the last impl lands; a partial file says so.
  auto write_results = [&](bool complete) {
    Json payload = Json::object();
    payload.set("timestamp", Json(stamp));
    payload.set("harness", Json("cpp"));
    payload.set("pipeline", Json(base.client.pipeline));
    payload.set("client_threads", Json(base.client.threads()));
    payload.set("mode", Json(base.ramp.empty() ? "load" : "ramp"));
    payload.set("connections",
                base.ramp.empty() ? Json(base.connections) : Json());
    if (base.ramp.empty()) {
      payload.set("ramp_levels", Json());
    } else {
      Json levels = Json::array();
      for (long l : base.ramp) levels.arr.push_back(Json(l));
      payload.set("ramp_levels", levels);
    }
    payload.set("duration_s", Json(base.duration));
    payload.set("duration_per_level_s",
                base.ramp.empty() ? Json() : Json(base.duration));
    payload.set("duration_per_level_below_50k_s",
                base.ramp.empty()
                    ? Json()
                    : Json(std::min(base.duration, 2.0)));
    payload.set("workload", Json(base.workload));
    payload.set("load_mode", Json(base.client.open_loop()
                                      ? "open_loop"
                                      : "closed_loop"));
    payload.set("rate", Json(base.client.rate));
    payload.set("rate_per_conn", Json(base.client.rate_per_conn));
    payload.set("late_ms", Json(base.client.late_ms));
    payload.set("max_lag_ms", Json(base.client.max_lag_ms));
    payload.set("complete", Json(complete));
    Json results_json = Json::object();
    for (const auto& [label, result] : results)
      results_json.set(label, result);
    payload.set("results", results_json);

    std::string json_path = results_dir + "/" + stamp + ".json";
    {
      std::ofstream f(json_path);
      f << payload.dump(2) << "\n";
    }
    std::vector<std::string> lines = {
        "# beat-erlang comparison — " + stamp, "",
        "Harness: C++ (bench/bench.cpp), pipeline " +
            std::to_string(base.client.pipeline) + ", client threads " +
            std::to_string(base.client.threads()) + ".",
        "",
    };
    if (!complete) {
      lines.push_back(
          "PARTIAL — run still in progress or was killed before "
          "finishing; impls below are final, missing impls have no "
          "result. Do not quote as a complete comparison.");
      lines.push_back("");
    }
    std::vector<std::string> body =
        base.ramp.empty()
            ? load_md_lines(results, base.connections, base.duration,
                            base.workload)
            : ramp_md_lines(results, base.ramp, base.duration,
                            base.workload);
    lines.insert(lines.end(), body.begin(), body.end());
    std::string md_path = results_dir + "/" + stamp + ".md";
    {
      std::ofstream f(md_path);
      for (const std::string& line : lines) f << line << "\n";
    }
    return std::make_pair(json_path, md_path);
  };

  for (const Entry& e : entries) {
    // Bench data lives on /tmp (tmpfs): fsync is ~0.0 ms there vs
    // ~12.7 ms median on this VM's workspace disk.
    std::string data_dir = "/tmp/beat-bench-" + e.label + "-" + stamp;
    std::printf("== %s (port %d) ==\n", e.label.c_str(), e.port);
    std::fflush(stdout);
    RunOptions o = base;
    o.impl = e.impl;
    o.port = e.port;
    o.data_dir = data_dir;
    o.workers = e.workers;
    o.has_workers = e.has_workers;
    o.vm = e.vm;
    o.uring = e.uring;
    if (o.client.source_ips.empty())
      o.client.source_ip_base = e.source_ip_base;
    Json result;
    int exit_code = 0;
    try {
      auto [r, code] = run_impl(cfg, o, fd_limit);
      result = r;
      exit_code = code;
    } catch (const std::exception& ex) {
      result = Json::object();
      result.set("impl", Json(e.impl));
      result.set("error", Json(std::string(ex.what())));
      exit_code = 1;
    }
    result.set("harness_exit_code", Json(exit_code));
    results.emplace_back(e.label, result);

    const Json* skipped = result.get("skipped");
    if ((skipped && skipped->b) || result.get("error")) {
      std::printf("   skipped/error: %s\n",
                  result.get("reason")
                      ? result.get("reason")->as_string().c_str()
                      : result.get("error")->as_string().c_str());
    } else if (!base.ramp.empty()) {
      const Json* ceiling = result.get("ceiling");
      std::printf(
          "   highest fully held %s, max held %s, limiting factor %s\n",
          fmt_json(ceiling->get("highest_fully_held_level")).c_str(),
          fmt_json(ceiling->get("max_connections_held")).c_str(),
          fmt_json(ceiling->get("limiting_factor")).c_str());
      if (const Json* lv = result.get("levels")) {
        for (const Json& level : lv->arr) {
          std::printf(
              "   target %s: held %s, %s ops/s, p99 %s ms, p99.9 %s "
              "ms, corr p99.9 %s ms, offered %s completed %s late %s "
              "dropped %s, connect errors %ld, measure errors %ld, "
              "RSS %s MB, server CPU %s%%, client CPU %s%%, %s "
              "B/conn\n",
              fmt_json(level.get("target_connections")).c_str(),
              fmt_json(level.get("connections_held")).c_str(),
              fmt_json(level.get("ops_sec")).c_str(),
              fmt_json(level.get("p99_ms")).c_str(),
              fmt_json(level.get("p99_9_ms")).c_str(),
              fmt_json(level.get("corrected_p99_9_ms")).c_str(),
              fmt_json(level.get("offered")).c_str(),
              fmt_json(level.get("completed")).c_str(),
              fmt_json(level.get("late")).c_str(),
              fmt_json(level.get("dropped")).c_str(),
              error_total(level.get("connect_errors")),
              error_total(level.get("errors")),
              fmt_json(level.get("server_max_rss_mb")).c_str(),
              fmt_json(level.get("server_cpu_pct")).c_str(),
              fmt_json(level.get("client_cpu_pct")).c_str(),
              fmt_json(level.get("bytes_per_conn")).c_str());
        }
      }
    } else {
      std::printf("   %s ops/s, p99 %s ms, p99.9 %s ms, errors %s\n",
                  fmt_json(result.get("ops_sec")).c_str(),
                  fmt_json(result.get("p99_ms")).c_str(),
                  fmt_json(result.get("p99_9_ms")).c_str(),
                  fmt_json(result.get("errors")).c_str());
    }
    std::fflush(stdout);
    // Persist finished impls before starting the next one (see
    // write_results above): a kill during a later impl must not
    // erase the results already measured.
    write_results(false);
  }

  auto [json_path, md_path] = write_results(true);
  {
    std::ifstream f(md_path);
    std::string line;
    std::printf("\n");
    while (std::getline(f, line)) std::printf("%s\n", line.c_str());
  }
  std::printf("\nWrote %s\nWrote %s\n", json_path.c_str(),
              md_path.c_str());

  // A skipped/errored implementation is not a successful comparison.
  for (const auto& [_, result] : results) {
    const Json* skipped = result.get("skipped");
    if ((skipped && skipped->b) || result.get("error")) return 2;
  }
  return 0;
}

// -------------------------------------------------------------------- main

struct Args {
  std::map<std::string, std::string> values;
  std::set<std::string> flags;
  bool has(const std::string& k) const {
    return values.count(k) || flags.count(k);
  }
  std::string get(const std::string& k,
                  const std::string& fallback = "") const {
    auto it = values.find(k);
    return it == values.end() ? fallback : it->second;
  }
};

bool parse_args(int argc, char** argv, int start, Args& args,
                std::string& err) {
  static const std::set<std::string> bool_flags = {"kill-test", "failover", "vm", "uring",
                                                   "help"};
  for (int i = start; i < argc; ++i) {
    std::string a = argv[i];
    if (a.rfind("--", 0) != 0) {
      err = "unexpected argument: " + a;
      return false;
    }
    std::string key = a.substr(2);
    std::string value;
    size_t eq = key.find('=');
    if (eq != std::string::npos) {
      value = key.substr(eq + 1);
      key = key.substr(0, eq);
      args.values[key] = value;
    } else if (bool_flags.count(key)) {
      args.flags.insert(key);
    } else if (i + 1 < argc) {
      args.values[key] = argv[++i];
    } else {
      err = "missing value for --" + key;
      return false;
    }
  }
  return true;
}

bool parse_long(const std::string& s, long& out) {
  if (s.empty()) return false;
  char* endp = nullptr;
  out = std::strtol(s.c_str(), &endp, 10);
  return endp && *endp == '\0';
}

bool parse_double(const std::string& s, double& out) {
  if (s.empty()) return false;
  char* endp = nullptr;
  out = std::strtod(s.c_str(), &endp);
  return endp && *endp == '\0';
}

bool parse_ramp_arg(const std::string& s, std::vector<long>& levels,
                    std::string& err) {
  size_t start = 0;
  while (start <= s.size()) {
    size_t comma = s.find(',', start);
    std::string part = trim(s.substr(
        start, comma == std::string::npos ? std::string::npos
                                          : comma - start));
    if (!part.empty()) {
      long v;
      if (!parse_long(part, v)) {
        err = "--ramp must be comma-separated integers";
        return false;
      }
      levels.push_back(v);
    }
    if (comma == std::string::npos) break;
    start = comma + 1;
  }
  if (levels.empty()) {
    err = "--ramp must contain at least one level";
    return false;
  }
  for (long v : levels) {
    if (v < 1 || v > kMaxConnections) {
      err = "ramp levels must be between 1 and " +
            std::to_string(kMaxConnections);
      return false;
    }
  }
  for (size_t i = 1; i < levels.size(); ++i) {
    if (levels[i] <= levels[i - 1]) {
      err = "ramp levels must be strictly increasing with no duplicates";
      return false;
    }
  }
  return true;
}

const char* kUsage =
    "usage:\n"
    "  bench compare [--ramp A,B,C] [--connections N] [--duration S]\n"
    "                [--workload mixed|ping] [--pipeline N]\n"
    "                [--client-threads N] [--source-ips ip1,ip2]\n"
    "                [--rate R | --rate-per-conn X] [--late-ms M]\n"
    "                [--max-lag-ms M]  (open-loop offered load)\n"
    "                (default ramp: 50000,100000,200000, 5 s/level)\n"
    "  bench run --impl zig|erlang|dryrun [--ramp A,B,C]\n"
    "            [--connections N] [--duration S] [--port P]\n"
    "            --data-dir D [--workload W] [--workers W] [--vm] [--uring]\n"
    "            [--kill-test] [--failover] [--out FILE]\n"
    "            [--pipeline N] [--client-threads N] [--source-ips ...]\n"
    "            [--source-ip-base N]  (127.<base>.x.y auto aliases)\n"
    "            [--rate R | --rate-per-conn X] [--late-ms M]\n"
    "            [--max-lag-ms M]\n"
    "  bench dryrun-server --port P --data-dir D\n";

bool fill_common_options(const Args& args, RunOptions& o, std::string& err) {
  if (args.has("connections")) {
    if (!parse_long(args.get("connections"), o.connections) ||
        o.connections < 1 || o.connections > kMaxConnections) {
      err = "connections must be between 1 and " +
            std::to_string(kMaxConnections);
      return false;
    }
  }
  if (args.has("duration")) {
    if (!parse_double(args.get("duration"), o.duration) || o.duration <= 0) {
      err = "--duration must be positive";
      return false;
    }
  }
  if (args.has("ramp") && !parse_ramp_arg(args.get("ramp"), o.ramp, err))
    return false;
  o.workload = args.get("workload", o.workload);
  if (o.workload != "mixed" && o.workload != "ping") {
    err = "--workload must be mixed or ping";
    return false;
  }
  if (args.has("pipeline")) {
    long v;
    if (!parse_long(args.get("pipeline"), v) || v < 1 || v > 1024) {
      err = "--pipeline must be between 1 and 1024";
      return false;
    }
    o.client.pipeline = (int)v;
  }
  if (args.has("client-threads")) {
    long v;
    if (!parse_long(args.get("client-threads"), v) || v < 0 || v > 64) {
      err = "--client-threads must be between 0 (auto) and 64";
      return false;
    }
    o.client.client_threads = (int)v;
  }
  if (args.has("rate") && args.has("rate-per-conn")) {
    err = "--rate and --rate-per-conn are mutually exclusive";
    return false;
  }
  if (args.has("rate")) {
    if (!parse_double(args.get("rate"), o.client.rate) ||
        o.client.rate <= 0 || o.client.rate > 10000000) {
      err = "--rate must be in (0, 10000000] offered ops/s";
      return false;
    }
  }
  if (args.has("rate-per-conn")) {
    if (!parse_double(args.get("rate-per-conn"),
                      o.client.rate_per_conn) ||
        o.client.rate_per_conn <= 0 || o.client.rate_per_conn > 1000) {
      err = "--rate-per-conn must be in (0, 1000]";
      return false;
    }
  }
  if (args.has("late-ms")) {
    if (!parse_double(args.get("late-ms"), o.client.late_ms) ||
        o.client.late_ms < 0) {
      err = "--late-ms must be >= 0";
      return false;
    }
  }
  if (args.has("max-lag-ms")) {
    if (!parse_double(args.get("max-lag-ms"), o.client.max_lag_ms) ||
        o.client.max_lag_ms <= 0) {
      err = "--max-lag-ms must be > 0";
      return false;
    }
  }
  if (args.has("source-ip-base")) {
    long v;
    if (!parse_long(args.get("source-ip-base"), v) || v < 0 || v > 250) {
      err = "--source-ip-base must be between 0 and 250";
      return false;
    }
    o.client.source_ip_base = (int)v;
  }
  if (args.has("source-ips")) {
    std::string s = args.get("source-ips");
    size_t start = 0;
    while (start <= s.size()) {
      size_t comma = s.find(',', start);
      std::string ip = trim(s.substr(
          start, comma == std::string::npos ? std::string::npos
                                            : comma - start));
      if (!ip.empty()) {
        in_addr a;
        if (::inet_pton(AF_INET, ip.c_str(), &a) != 1) {
          err = "bad --source-ips address: " + ip;
          return false;
        }
        o.client.source_ips.push_back(ip);
      }
      if (comma == std::string::npos) break;
      start = comma + 1;
    }
  }
  return true;
}

}  // namespace

// A 100k/200k ramp needs fd headroom above the target for BOTH the
// client and the server child (which inherits our limits). CI
// runners cap the hard limit at 65536, which client-limits the ramp
// at 65529 held (seen 2026-12-11) without proving any server
// ceiling. If the target exceeds the hard limit, raise it: direct
// setrlimit first (root/CAP_SYS_RESOURCE), else re-exec under
// `sudo prlimit` when passwordless sudo exists (GitHub runners).
// Fail-soft: if neither works, run capped — results record the fd
// limit and the limiting factor says client, honestly.
void maybe_reexec_for_fd_limit(int argc, char** argv, long max_target) {
  if (max_target <= 0 || std::getenv("BENCH_FD_RAISED")) return;
  struct rlimit rl;
  if (::getrlimit(RLIMIT_NOFILE, &rl) != 0) return;
  long need = std::min<long>(max_target + 65536, 1048576);
  if (rl.rlim_max == RLIM_INFINITY ||
      (long)rl.rlim_max >= max_target + 1024)
    return;
  struct rlimit want = rl;
  want.rlim_cur = want.rlim_max = (rlim_t)need;
  if (::setrlimit(RLIMIT_NOFILE, &want) == 0) {
    std::fprintf(stderr, "fd hard limit raised to %ld (target %ld)\n",
                 need, max_target);
    return;
  }
  if (::geteuid() == 0 ||
      std::system("sudo -n true 2>/dev/null") != 0 ||
      std::system("command -v prlimit >/dev/null 2>&1") != 0) {
    std::fprintf(stderr,
                 "note: fd hard limit %lld < needed %ld for %ld "
                 "connections and it cannot be raised here; ramp "
                 "will client-limit at the fd cap\n",
                 (long long)rl.rlim_max, need, max_target);
    return;
  }
  char exe[4096];
  ssize_t n = ::readlink("/proc/self/exe", exe, sizeof(exe) - 1);
  if (n <= 0) return;
  exe[n] = '\0';
  std::fprintf(stderr,
               "re-exec under sudo prlimit --nofile=%ld:%ld "
               "(fd hard limit %lld, target %ld)\n",
               need, need, (long long)rl.rlim_max, max_target);
  std::fflush(stderr);
  ::setenv("BENCH_FD_RAISED", "1", 1);
  std::string nofile =
      "--nofile=" + std::to_string(need) + ":" + std::to_string(need);
  std::vector<char*> new_argv;
  new_argv.push_back((char*)"sudo");
  new_argv.push_back((char*)"prlimit");
  new_argv.push_back((char*)nofile.c_str());
  new_argv.push_back(exe);
  for (int i = 1; i < argc; i++) new_argv.push_back(argv[i]);
  new_argv.push_back(nullptr);
  ::execvp("sudo", new_argv.data());
  std::fprintf(stderr, "note: sudo prlimit re-exec failed: %s; "
                       "running capped\n",
               std::strerror(errno));
}

int main(int argc, char** argv) {
  std::signal(SIGPIPE, SIG_IGN);
  std::string subcommand = "run";
  int arg_start = 1;
  if (argc > 1 && argv[1][0] != '-') {
    subcommand = argv[1];
    arg_start = 2;
  }
  Args args;
  std::string err;
  if (!parse_args(argc, argv, arg_start, args, err)) {
    std::fprintf(stderr, "error: %s\n%s", err.c_str(), kUsage);
    return 2;
  }
  if (args.has("help")) {
    std::printf("%s", kUsage);
    return 0;
  }

  if (subcommand == "dryrun-server") {
    long port;
    if (!parse_long(args.get("port"), port) || args.get("data-dir").empty()) {
      std::fprintf(stderr, "error: dryrun-server needs --port and "
                           "--data-dir\n%s",
                   kUsage);
      return 2;
    }
    return dryrun_server_main((int)port, args.get("data-dir"));
  }

  BenchConfig cfg;
  if (!BenchConfig::load(cfg, err)) {
    std::fprintf(stderr, "harness error: %s\n", err.c_str());
    return 1;
  }

  RunOptions o;
  if (!fill_common_options(args, o, err)) {
    std::fprintf(stderr, "error: %s\n%s", err.c_str(), kUsage);
    return 2;
  }

  if (subcommand == "compare") {
    // Headline ramp: 1k..350k (Dominic, 2026-12-12; supersedes
    // the earlier 50k-minimum rule for this test). Explicit
    // --ramp/--connections still work for local harness checks.
    if (!args.has("ramp") && !args.has("connections"))
      o.ramp = {1000,  5000,  10000, 30000, 50000,
                  80000, 100000, 150000, 200000, 350000};
    if (!args.has("duration")) o.duration = 5;
    long max_target = o.connections;
    for (long level : o.ramp) max_target = std::max(max_target, level);
    maybe_reexec_for_fd_limit(argc, argv, max_target);
    return compare_main(cfg, o);
  }
  if (subcommand != "run") {
    std::fprintf(stderr, "error: unknown subcommand %s\n%s",
                 subcommand.c_str(), kUsage);
    return 2;
  }

  o.impl = args.get("impl");
  if (o.impl != "zig" && o.impl != "erlang" && o.impl != "dryrun") {
    std::fprintf(stderr, "error: --impl must be zig, erlang, or dryrun\n%s",
                 kUsage);
    return 2;
  }
  o.data_dir = args.get("data-dir");
  if (o.data_dir.empty()) {
    std::fprintf(stderr, "error: --data-dir is required\n%s", kUsage);
    return 2;
  }
  if (args.has("port")) {
    long p;
    if (!parse_long(args.get("port"), p)) {
      std::fprintf(stderr, "error: bad --port\n%s", kUsage);
      return 2;
    }
    o.port = (int)p;
  }
  o.kill_test = args.has("kill-test");
  o.failover = args.has("failover");
  if ((o.kill_test || o.failover) && o.client.open_loop()) {
    std::fprintf(stderr,
                 "error: --rate/--rate-per-conn do not apply to "
                 "--kill-test/--failover\n%s",
                 kUsage);
    return 2;
  }
  if (!args.has("connections") && o.ramp.empty() && !o.kill_test &&
      !o.failover)
    o.connections = 50000;  // minimum headline level
  if (args.has("workers")) {
    o.workers = args.get("workers");
    o.has_workers = true;
  }
  o.vm = args.has("vm");
  if (o.vm && o.impl != "zig") {
    std::fprintf(stderr, "error: --vm only applies to --impl zig\n%s",
                 kUsage);
    return 2;
  }
  o.uring = args.has("uring");
  if (o.uring && (o.impl != "zig" || o.vm)) {
    std::fprintf(stderr,
                 "error: --uring only applies to --impl zig without --vm\n%s",
                 kUsage);
    return 2;
  }
  if (!o.kill_test && !o.failover) {
    long max_target = o.connections;
    for (long level : o.ramp) max_target = std::max(max_target, level);
    maybe_reexec_for_fd_limit(argc, argv, max_target);
  }

  Json fd_limit = raise_fd_limit();
  try {
    auto [result, code] = run_impl(cfg, o, fd_limit);
    std::printf("%s\n", result.dump(2).c_str());
    std::string out = args.get("out");
    if (!out.empty()) {
      size_t slash = out.rfind('/');
      if (slash != std::string::npos) mkdir_p(out.substr(0, slash));
      std::ofstream f(out);
      f << result.dump(2) << "\n";
    }
    return code;
  } catch (const std::exception& ex) {
    std::fprintf(stderr, "harness error: %s\n", ex.what());
    return 1;
  }
}
