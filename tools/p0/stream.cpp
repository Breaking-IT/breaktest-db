// Fixed memory variant of request_fixture.cpp. Seed each batch separately so
// random windows can be regenerated independently of producer scheduling.
#include "request_fixture.cpp"
extern "C" const char *batch(int id, int *length, uint64_t *totals) {
  thread_local Output out;
  out.b = "{\"table\":\"samples\",\"rows\":[";
  mt19937_64 rng(42 + id);
  auto u = [&]() { return (rng() >> 11) * 0x1.0p-53; };
  normal_distribution<double> normal(0, 0.7);
  for (int j = 0; j < 10000; j++) {
    int64_t i = 10000LL * id + j;
    int k = int(20 * pow(u(), 1.6));
    int failed = u() < (i >= 400000 && i < 450000 ? .08 : .012);
    int ms = min(65535, int(exp(4 + .05 * k + normal(rng))) + 500 * failed);
    int jitter = rng() % 1000, place = rng() % 3, sent = 100 + rng() % 800;
    int received = 500 + rng() % 49500, connect = rng() % 5;
    int64_t values[] = {failed,  sent,   received, failed ? 503 : 200,
                        connect, ms / 2, ms};
    out.row(0, false, epoch * 1000000 + i * 1000 + jitter, k, place, values, 7);
    totals[0] += failed;
    totals[1] += ms;
    totals[2] += received;
    if ((k == 1 || k == 7 || k == 19) && place == 0 && ms > 199) {
      ++totals[3];
      totals[4] += ms;
    }
  }
  out.b.back() = ']';
  out.b += '}';
  *length = out.b.size();
  return out.b.data();
}
