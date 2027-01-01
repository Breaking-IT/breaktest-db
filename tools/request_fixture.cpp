// Fast deterministic input for bench_dataset_writes.py. One millisecond slot
// per request, replayed at full speed. Keep only the compact client fixture.
#ifdef BT_COLUMNS_ZSTD
#include <zstd.h>
#endif
#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <random>
#include <string>
#include <vector>
using namespace std;
namespace {
constexpr int64_t epoch = 1735689600;
struct Event {
  uint16_t jitter, sent, received;
  uint8_t location, api, failed, connect;
  uint32_t ms;
};
struct Bucket {
  int64_t n, errors, total, bytes;
};
vector<Event> events;
vector<Bucket> stats;
array<uint64_t, 65536> hist;
string api[20], flow[20];
const string loc[] = {"eu", "us", "ap"};
struct Output {
  string b;
  void num(int64_t v) {
    char tmp[32];
    b.append(tmp, to_chars(tmp, tmp + 32, v).ptr);
  }
  void be(uint64_t v, int n) {
    for (int i = n - 1; i >= 0; --i)
      b.push_back(v >> (i * 8));
  }
  void le(uint64_t v, int n) {
    for (int i = 0; i < n; ++i)
      b.push_back(v >> (i * 8));
  }
  void row(int fmt, bool sum, int64_t t, int k, int l, const int64_t *values,
           int m) {
    const string *dims[] = {&loc[l], &flow[k], &api[k]};
    int first = sum ? 2 : 0;
    if (fmt == 0) {
      b += '[';
      num(t);
      if (!sum)
        b += ",\"demo\"";
      for (int a = first; a < 3; ++a) {
        b += ",\"";
        b += *dims[a];
        b += '"';
      }
      for (int a = 0; a < m; ++a) {
        b += ',';
        num(values[a]);
      }
      b += "],";
    } else if ((fmt == 1 || fmt == 4)) {
      be(sum ? 6 : 12, 2);
      be(8, 4);
      be(t - (fmt == 4 ? epoch * 1000000 : 946684800000000LL), 8);
      if (!sum) {
        be(4, 4);
        b += "demo";
      }
      for (int a = first; a < 3; ++a) {
        be(dims[a]->size(), 4);
        b += *dims[a];
      }
      for (int a = 0; a < m; ++a) {
        if (fmt == 4) {
          if (a == 0) {
            be(1, 4);
            be(1 - values[a], 1);
          } else if (a == 3) {
            be(3, 4);
            num(values[a]);
          } else {
            be(4, 4);
            be(values[a], 4);
          }
        } else {
          be(8, 4);
          be(values[a], 8);
        }
      }
    } else if (fmt == 2) {
      le(t, 8);
      if (!sum) {
        b.push_back(4);
        b += "demo";
      }
      for (int a = first; a < 3; ++a) {
        b.push_back(dims[a]->size());
        b += *dims[a];
      }
      for (int a = 0; a < m; ++a)
        le(values[a], 8);
    } else {
      if (sum)
        b += "stats,sampler_name=";
      else {
        b += "samples,location=";
        b += loc[l];
        b += ",run_id=demo,sampler_name=";
      }
      b += api[k];
      if (!sum) {
        b += ",transaction_name=";
        b += flow[k];
      }
      static const char *names[] = {
          " failed=",        ",request_size=",          ",response_size=",
          ",response_code=", ",response_connect_time=", ",response_latency=",
          ",response_time="};
      static const char *sums[] = {
          " n=", ",errors=", ",total_ms=", ",bytes_in="};
      for (int a = 0; a < m; ++a) {
        b += sum ? sums[a] : names[a];
        num(values[a]);
        b += 'i';
      }
      b += ' ';
      num(t);
      b += '\n';
    }
  }
};
} // namespace
extern "C" uint64_t *init_fixture(int n) {
  events.resize(n);
  stats.assign(n / 1000 * 20, {});
  hist.fill(0);
  mt19937_64 rng(42);
  for (int i = 0; i < 20; i++) {
    api[i] = string("api") + (i < 10 ? "0" : "") + to_string(i);
    flow[i] = "flow" + to_string(i / 5);
  }
  auto u = [&]() { return (rng() >> 11) * 0x1.0p-53; };
  normal_distribution<double> normal(0, 0.7);
  for (int i = 0; i < n; i++) {
    Event &r = events[i];
    r.api = int(20 * pow(u(), 1.6));
    r.failed = u() < (i >= 400000 && i < 450000 ? .08 : .012);
    r.ms = min(65535, int(exp(4 + .05 * r.api + normal(rng))) + 500 * r.failed);
    r.jitter = rng() % 1000;
    r.location = rng() % 3;
    r.sent = 100 + rng() % 800;
    r.received = 500 + rng() % 49500;
    r.connect = rng() % 5;
    ++hist[r.ms];
    auto &s = stats[i / 1000 * 20 + r.api];
    ++s.n;
    s.errors += r.failed;
    s.total += r.ms;
    s.bytes += r.received;
  }
  return hist.data();
}
extern "C" Bucket *fixture_stats() { return stats.data(); }
extern "C" const char *encode_batch(int fmt, int summary, int start, int stop,
                                    int *length) {
  thread_local Output out;
  auto &b = out.b;
  b.clear();
  if (fmt == 5 || fmt == 6) {
    b.append("BTC\x01", 4);
    string name = summary ? "stats" : "samples";
    b.push_back(name.size());
    b += name;
    int count = 0;
    auto each = [&](auto emit) {
      for (int i = start; i < stop; ++i)
        if (!summary || stats[i].n)
          emit(i);
    };
    each([&](int) { ++count; });
    out.le(count, 4);
    // Materialize the same BTC columns, writing directly into their final
    // positions. Keep generation and encoding at their original
    // timing boundaries.
    auto region = [&](size_t bytes) {
      size_t first = b.size();
      b.resize(first + bytes);
      return b.data() + first;
    };
    auto write_be = [](char *p, uint64_t value) {
      for (int j = 0; j < 8; ++j)
        p[j] = static_cast<char>(value >> (56 - 8 * j));
    };
    int64_t previous = 0;
    char *times = region(size_t(count) * 8);
    each([&](int i) {
      int64_t tick = summary ? (epoch + i / 20) * 1000000
                             : epoch * 1000000 + int64_t(i) * 1000 + events[i].jitter;
      uint64_t delta = tick - previous;
      for (int j = 0; j < 8; ++j)
        *times++ = static_cast<char>(delta >> (8 * j));
      previous = tick;
    });
    const string demo = "demo";
    for (int col = summary ? 3 : 0; col < 4; ++col) {
      auto text = [&](int i) -> const string & {
        if (summary) return api[i % 20];
        const Event &r = events[i];
        return col == 0 ? demo : col == 1 ? loc[r.location]
                         : col == 2 ? flow[r.api] : api[r.api];
      };
      char *lengths = region(size_t(count) * 4);
      each([&](int i) {
        uint32_t len = text(i).size();
        for (int j = 0; j < 4; ++j)
          *lengths++ = static_cast<char>(len >> (8 * j));
      });
      each([&](int i) { b += text(i); });
    }
    const size_t stride = size_t(count) * 8;
    char *values = region(stride * (summary ? 4 : 7));
    each([&](int i) {
      if (summary) {
        const auto &s = stats[i];
        write_be(values, s.n);
        write_be(values + stride, s.errors);
        write_be(values + 2 * stride, s.total);
        write_be(values + 3 * stride, s.bytes);
      } else {
        const auto &r = events[i];
        write_be(values, r.failed);
        write_be(values + stride, r.sent);
        write_be(values + 2 * stride, r.received);
        write_be(values + 3 * stride, r.failed ? 503 : 200);
        write_be(values + 4 * stride, r.connect);
        write_be(values + 5 * stride, r.ms / 2);
        write_be(values + 6 * stride, r.ms);
      }
      values += 8;
    });
#ifdef BT_COLUMNS_ZSTD
    if (fmt == 6) {
      thread_local string compressed;
      compressed.resize(4 + ZSTD_compressBound(b.size() - 4));
      compressed.replace(0, 4, "BTC\x02", 4);
      size_t size = ZSTD_compress(compressed.data() + 4, compressed.size() - 4,
                                  b.data() + 4, b.size() - 4, 1);
      if (ZSTD_isError(size)) return nullptr;
      *length = size + 4;
      return compressed.data();
    }
#else
    if (fmt == 6) return nullptr;
#endif
    *length = b.size();
    return b.data();
  }
  if (fmt == 0)
    b = summary ? "{\"table\":\"stats\",\"rows\":["
                : "{\"table\":\"samples\",\"rows\":[";
  if ((fmt == 1 || fmt == 4)) {
    b.append("PGCOPY\n\xff\r\n", 10);
    b.append(9, 0);
  }
  for (int i = start; i < stop; i++) {
    if (summary) {
      auto &s = stats.at(i);
      if (!s.n)
        continue;
      int64_t v[] = {s.n, s.errors, s.total, s.bytes};
      out.row(fmt, true, (epoch + i / 20) * 1000000, i % 20, 0, v, 4);
    } else {
      auto &r = events.at(i);
      int64_t v[] = {r.failed,  r.sent,   r.received, r.failed ? 503 : 200,
                     r.connect, r.ms / 2, r.ms};
      out.row(fmt, false, epoch * 1000000 + int64_t(i) * 1000 + r.jitter, r.api,
              r.location, v, 7);
    }
  }
  if (fmt == 0) {
    b.back() = ']';
    b += '}';
  }
  if ((fmt == 1 || fmt == 4))
    out.be(65535, 2);
  *length = b.size();
  return b.data();
}
