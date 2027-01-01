// Rebuild each payload in isolation and compute a second reference from
// the serialized fields. No database code, statistics or query responses.
#include "stream.cpp"
#include <cassert>
#include <cstring>
#include <iostream>

struct Acc {
  uint64_t count = 0, failed = 0, sent = 0, received = 0, code = 0;
  uint64_t connect = 0, latency = 0, duration = 0;
  void add(const std::array<int, 7> &v) {
    ++count;
    failed += v[0];
    sent += v[1];
    received += v[2];
    code += v[3];
    connect += v[4];
    latency += v[5];
    duration += v[6];
  }
  void print() const {
    std::cout << '[' << count << ',' << failed << ',' << sent << ',' << received
              << ',' << code << ',' << connect << ',' << latency << ','
              << duration << ']';
  }
};

static int parse(const char *&p, const char *stop) {
  int value;
  auto result = std::from_chars(p, stop, value);
  assert(result.ec == std::errc());
  p = result.ptr;
  return value;
}

int main(int argc, char **argv) {
  assert(argc == 2);
  const int batches = std::stoi(argv[1]);
  assert(batches > 0 && batches <= 100000);
  init_fixture(0);
  std::array<Acc, 20> groups{};
  std::array<uint64_t, 65536> frequency{};
  for (int n = 0; n < batches; n++) {
    int length = 0;
    uint64_t unused[5] = {};
    const char *data = batch(n, &length, unused);
    const char *end = data + length;
    const char *p = std::strchr(data, '[') + 1;
    for (int row = 0; row < 10000; row++) {
      assert(*p == '[');
      const char *name = std::strstr(p, ",\"api");
      assert(name);
      p = name + 5;
      int key = parse(p, end);
      assert(key >= 0 && key < 20 && *p == '"');
      ++p;
      std::array<int, 7> vals;
      for (auto &val : vals) {
        assert(*p == ',');
        ++p;
        val = parse(p, end);
      }
      assert(*p == ']' && vals[6] >= 0 && vals[6] < 65536);
      p += 2;
      groups[key].add(vals);
      ++frequency[vals[6]];
    }
    assert(p == end - 1 && *p == '}');
    if (n % 5000 == 0)
      std::cerr << n << " batches" << std::endl;
  }
  std::cout << "{\"groups\":[";
  for (int k = 0; k < 20; k++) {
    if (k)
      std::cout << ',';
    groups[k].print();
  }
  std::cout << "],\"hist\":{";
  bool first = true;
  for (size_t i = 0; i < frequency.size(); ++i)
    if (frequency[i]) {
      if (!first)
        std::cout << ',';
      first = false;
      std::cout << '"' << i << "\":" << frequency[i];
    }
  std::cout << "}}" << std::endl;
}
