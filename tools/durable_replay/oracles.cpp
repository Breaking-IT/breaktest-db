#include "request_fixture.cpp"
extern "C" const uint64_t *window_totals(int a, int b) {
  static uint64_t totals[7][2];
  for (auto &row : totals) row[0] = row[1] = 0;
  for (int i = a; i < b; ++i) {
    auto &r = events[i];
    const bool member = r.api == 1 || r.api == 7 || r.api == 19;
    const bool subset = member && r.location == 0;
    const bool matches[] = {r.api == 19, r.api != 0, member,
        r.ms > 499 && r.ms < 1000, subset && r.ms > 199,
        r.api >= 10, subset && r.ms > 399};
    for (int k = 0; k < 7; ++k) {
      if (!matches[k]) continue;
      ++totals[k][0];
      totals[k][1] += r.ms;
    }
  }
  return totals[0];
}


extern "C" const uint64_t *tagged_histogram() {
  static uint64_t counts[65536];
  for (auto &row : counts) row = 0;
  for (const Event &r : events) {
    if ((r.api == 1 || r.api == 7 || r.api == 19) && r.location == 0 && r.ms > 199)
      ++counts[r.ms];
  }
  return counts;
}
