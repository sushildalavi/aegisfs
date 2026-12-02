// Benchmark driver that uses the real client library (not the CLI), one Client per worker thread.
//
// Modes (--mode):
//   createGet  warm-up creates and gets, then N measured creates, then N measured gets (per thread)
//   logUniform --ops creates per thread, seeded log-uniform sizes 1 KiB..10 MiB (distribution test)
//   mixed      small-file workload: seeded sizes, half creates (unique names), half gets of files the
//              thread wrote earlier; runs for --ops operations or --duration seconds
//
// Every sample is written to <out>/<tag>.csv: op,size,clientThread,startOffsetNs,latencyNs,status,
// committed,verified. Latency covers only the client call (which includes reading the source file or
// writing the destination file on the local disk). SHA-256 verification of every `get` runs after the
// latency has been taken and is not part of it. Source data is generated before timing starts.
#include <openssl/evp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "aegisfs/client.hpp"
#include "aegisfs/net.hpp"

namespace fs = std::filesystem;
using namespace aegisfs;
using Clock = std::chrono::steady_clock;

namespace {

struct Options {
  std::vector<std::string> entries;
  std::string out;
  std::string tag{"run"};
  std::string mode{"createGet"};
  std::string runId{"r0"};
  std::string scratch;
  uint64_t size{1024};
  int threads{1};
  int ops{100};
  int warmup{5};
  int durationSec{0};
  uint64_t seed{1};
  bool insecure{false};
  std::string tlsCa, tokenFile;
};

struct Sample {
  const char* op;
  uint64_t size;
  int thread;
  int64_t startNs;
  int64_t latencyNs;
  std::string status;
  std::string committed;
  int verified;  // 1 matched, 0 mismatch, -1 not applicable
};

std::string sha256File(const std::string& path) {
  EVP_MD_CTX* ctx = EVP_MD_CTX_new();
  EVP_DigestInit_ex(ctx, EVP_sha256(), nullptr);
  std::ifstream in(path, std::ios::binary);
  std::vector<char> buf(1 << 20);
  while (in) {
    in.read(buf.data(), buf.size());
    if (in.gcount() > 0) EVP_DigestUpdate(ctx, buf.data(), static_cast<size_t>(in.gcount()));
  }
  unsigned char md[EVP_MAX_MD_SIZE];
  unsigned int len = 0;
  EVP_DigestFinal_ex(ctx, md, &len);
  EVP_MD_CTX_free(ctx);
  static const char* hex = "0123456789abcdef";
  std::string s;
  for (unsigned i = 0; i < len; ++i) { s += hex[md[i] >> 4]; s += hex[md[i] & 15]; }
  return s;
}

// Seeded incompressible bytes written to a local source file.
void writeRandomFile(const std::string& path, uint64_t size, uint64_t seed) {
  std::mt19937_64 rng(seed);
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  std::vector<uint64_t> buf(1 << 17);  // 1 MiB
  uint64_t left = size;
  while (left > 0) {
    for (auto& w : buf) w = rng();
    uint64_t n = std::min<uint64_t>(left, buf.size() * 8);
    out.write(reinterpret_cast<const char*>(buf.data()), static_cast<std::streamsize>(n));
    left -= n;
  }
}

struct Source { std::string path; std::string sha; uint64_t size; };

struct Written { std::string name; std::string sha; uint64_t size; };

int64_t nsSince(Clock::time_point t0, Clock::time_point t) {
  return std::chrono::duration_cast<std::chrono::nanoseconds>(t - t0).count();
}

struct Barrier {
  std::mutex m; std::condition_variable cv; int waiting{0}; int gen{0}; int total;
  explicit Barrier(int n) : total(n) {}
  void wait() {
    std::unique_lock<std::mutex> lk(m);
    int g = gen;
    if (++waiting == total) { waiting = 0; ++gen; cv.notify_all(); return; }
    cv.wait(lk, [&] { return g != gen; });
  }
};

// One timed client call. Returns the sample (verification is filled in by the caller afterwards).
template <class F>
Sample timed(const char* op, uint64_t size, int thread, Clock::time_point t0, F&& call, OpResult& res) {
  auto a = Clock::now();
  res = call();
  auto b = Clock::now();
  Sample s{op, size, thread, nsSince(t0, a), nsSince(a, b), std::string(statusName(res.status)),
           res.info.getOr("committed", ""), -1};
  return s;
}

}  // namespace

int main(int argc, char** argv) {
  Options o;
  std::string entries;
  for (int i = 1; i < argc; ++i) {
    std::string a = argv[i];
    auto next = [&]() -> std::string { return i + 1 < argc ? argv[++i] : ""; };
    if (a == "--entries") entries = next();
    else if (a == "--out") o.out = next();
    else if (a == "--tag") o.tag = next();
    else if (a == "--mode") o.mode = next();
    else if (a == "--run-id") o.runId = next();
    else if (a == "--scratch") o.scratch = next();
    else if (a == "--size") o.size = std::strtoull(next().c_str(), nullptr, 10);
    else if (a == "--threads") o.threads = std::atoi(next().c_str());
    else if (a == "--ops") o.ops = std::atoi(next().c_str());
    else if (a == "--warmup") o.warmup = std::atoi(next().c_str());
    else if (a == "--duration") o.durationSec = std::atoi(next().c_str());
    else if (a == "--seed") o.seed = std::strtoull(next().c_str(), nullptr, 10);
    else if (a == "--insecure") o.insecure = true;
    else if (a == "--tls-ca") o.tlsCa = next();
    else if (a == "--token-file") o.tokenFile = next();
    else { std::fprintf(stderr, "unknown option %s\n", a.c_str()); return 2; }
  }
  { std::stringstream ss(entries); std::string e; while (std::getline(ss, e, ',')) if (!e.empty()) o.entries.push_back(e); }
  if (o.entries.empty() || o.out.empty() || o.scratch.empty()) {
    std::fprintf(stderr, "usage: aegisBench --entries h:p,h:p --out DIR --scratch DIR [--mode createGet|mixed|logUniform] "
                         "[--size B] [--threads N] [--ops N] [--warmup N] [--duration S] [--seed S] "
                         "[--tag T] [--run-id ID] [--insecure | --tls-ca F --token-file F]\n");
    return 2;
  }
  if (!o.insecure) {
    TlsConfig tls;
    tls.caFile = o.tlsCa.empty() ? (std::getenv("AEGISFS_TLS_CA") ? std::getenv("AEGISFS_TLS_CA") : "") : o.tlsCa;
    std::string tf = o.tokenFile.empty() ? (std::getenv("AEGISFS_TOKEN_FILE") ? std::getenv("AEGISFS_TOKEN_FILE") : "") : o.tokenFile;
    std::string token;
    { std::ifstream in(tf); std::getline(in, token); }
    while (!token.empty() && std::isspace(static_cast<unsigned char>(token.back()))) token.pop_back();
    if (tls.caFile.empty() || token.empty()) { std::fprintf(stderr, "need TLS CA and token (or --insecure)\n"); return 2; }
    tls.enabled = true;
    configureTls(std::move(tls));
    configureAuthToken(std::move(token));
  }
  fs::create_directories(o.out);
  fs::create_directories(o.scratch);

  // ---- Pre-generate source data (untimed) ----
  const std::vector<std::pair<uint64_t, int>> mixedDist = {
      {1024, 40}, {4096, 25}, {16384, 15}, {65536, 10}, {262144, 7}, {1048576, 3}};
  std::vector<std::vector<std::vector<Source>>> sources(o.threads);  // [thread][sizeClass][k]
  std::vector<uint64_t> classSizes;
  if (o.mode == "mixed") for (auto& d : mixedDist) classSizes.push_back(d.first);
  else if (o.mode != "logUniform") classSizes.push_back(o.size);
  for (int t = 0; t < o.threads; ++t) {
    sources[t].resize(classSizes.size());
    for (size_t c = 0; c < classSizes.size(); ++c) {
      // Distinct contents per thread, but a bounded pool so large sizes do not fill the disk.
      uint64_t sz = classSizes[c];
      int pool = static_cast<int>(std::max<uint64_t>(1, std::min<uint64_t>(16, (128ull << 20) / sz)));
      for (int k = 0; k < pool; ++k) {
        std::string p = o.scratch + "/src_t" + std::to_string(t) + "_c" + std::to_string(c) + "_" + std::to_string(k);
        writeRandomFile(p, sz, o.seed * 1000003ull + t * 7919ull + c * 131ull + k);
        sources[t][c].push_back({p, sha256File(p), sz});
      }
    }
  }

  std::vector<std::vector<Sample>> samples(o.threads);
  std::vector<std::vector<Written>> written(o.threads);
  Barrier barrier(o.threads);
  std::atomic<long> verifyFailures{0}, nonOk{0};
  Clock::time_point t0 = Clock::now();
  std::mutex t0m;

  auto worker = [&](int t) {
    Client cli(o.entries[t % o.entries.size()], "bench-" + o.runId + "-" + std::to_string(t));
    cli.setStripeSize(kDefaultStripeBytes);
    std::string dst = o.scratch + "/dst_t" + std::to_string(t);
    std::mt19937_64 rng(o.seed * 77ull + t);
    auto& smp = samples[t];
    int nameCounter = 0;
    auto doCreate = [&](const char* op, size_t cls, const std::string& prefix) {
      auto& pool = sources[t][cls];
      const Source& src = pool[nameCounter % pool.size()];
      std::string name = "bench/" + o.runId + "/" + prefix + "/t" + std::to_string(t) + "/" + std::to_string(nameCounter++);
      OpResult r;
      Sample s = timed(op, src.size, t, t0, [&] { return cli.create(src.path, name); }, r);
      if (r.status == Status::Ok) written[t].push_back({name, src.sha, src.size});
      else ++nonOk;
      smp.push_back(std::move(s));
    };
    auto doGet = [&](const char* op, const Written& w) {
      OpResult r;
      Sample s = timed(op, w.size, t, t0, [&] { return cli.get(w.name, dst); }, r);
      // Verification happens after the latency has been recorded.
      if (r.status == Status::Ok) {
        s.verified = (sha256File(dst) == w.sha && fs::file_size(dst) == w.size) ? 1 : 0;
        if (!s.verified) ++verifyFailures;
      } else ++nonOk;
      smp.push_back(std::move(s));
    };

    if (o.mode == "logUniform") {
      // Distribution load: --ops files per thread with seeded log-uniform sizes in [1 KiB, 10 MiB].
      // Each source file is generated just before its (timed) create and removed afterwards.
      std::uniform_real_distribution<double> u(std::log(1024.0), std::log(10.0 * 1048576.0));
      barrier.wait();
      if (t == 0) { std::lock_guard<std::mutex> g(t0m); t0 = Clock::now(); }
      barrier.wait();
      for (int i = 0; i < o.ops; ++i) {
        uint64_t sz = static_cast<uint64_t>(std::exp(u(rng)));
        std::string p = o.scratch + "/lu_t" + std::to_string(t);
        writeRandomFile(p, sz, o.seed * 31ull + t * 1000003ull + i);
        std::string name = "bench/" + o.runId + "/lu/t" + std::to_string(t) + "/" + std::to_string(i);
        OpResult r;
        Sample sm = timed("create", sz, t, t0, [&] { return cli.create(p, name); }, r);
        if (r.status != Status::Ok) ++nonOk;
        smp.push_back(std::move(sm));
      }
    } else if (o.mode == "createGet") {
      for (int i = 0; i < o.warmup; ++i) doCreate("warmCreate", 0, "warm");
      std::vector<Written> warmWritten = written[t];
      for (auto& w : warmWritten) doGet("warmGet", w);
      written[t].clear();
      barrier.wait();
      if (t == 0) { std::lock_guard<std::mutex> g(t0m); t0 = Clock::now(); }
      barrier.wait();
      for (int i = 0; i < o.ops; ++i) doCreate("create", 0, "m");
      barrier.wait();  // all clients finish creating before anyone reads
      std::vector<Written> mine = written[t];
      for (auto& w : mine) doGet("get", w);
    } else {  // mixed
      std::vector<int> cum; int tot = 0;
      for (auto& d : mixedDist) { tot += d.second; cum.push_back(tot); }
      // seed a few files so gets are possible from the start (warm-up, discarded)
      for (int i = 0; i < o.warmup; ++i) doCreate("warmCreate", 0, "warm");
      barrier.wait();
      if (t == 0) { std::lock_guard<std::mutex> g(t0m); t0 = Clock::now(); }
      barrier.wait();
      auto endAt = Clock::now() + std::chrono::seconds(o.durationSec);
      for (int i = 0; o.durationSec > 0 ? Clock::now() < endAt : i < o.ops; ++i) {
        if (rng() % 2 == 0 || written[t].empty()) {
          int pick = static_cast<int>(rng() % tot);
          size_t cls = 0; while (pick >= cum[cls]) ++cls;
          doCreate("create", cls, "m");
        } else {
          Written w = written[t][rng() % written[t].size()];
          doGet("get", w);
        }
      }
    }
  };

  auto wallStart = Clock::now();
  std::vector<std::thread> ths;
  for (int t = 0; t < o.threads; ++t) ths.emplace_back(worker, t);
  for (auto& th : ths) th.join();
  double wallSec = std::chrono::duration<double>(Clock::now() - wallStart).count();

  std::ofstream csv(o.out + "/" + o.tag + ".csv");
  csv << "op,size,clientThread,startOffsetNs,latencyNs,status,committed,verified\n";
  for (auto& v : samples)
    for (auto& s : v)
      csv << s.op << ',' << s.size << ',' << s.thread << ',' << s.startNs << ',' << s.latencyNs << ','
          << s.status << ',' << s.committed << ',' << s.verified << '\n';
  std::printf("tag=%s mode=%s threads=%d size=%llu totalWallSec=%.2f verifyFailures=%ld nonOk=%ld\n",
              o.tag.c_str(), o.mode.c_str(), o.threads, (unsigned long long)o.size, wallSec,
              verifyFailures.load(), nonOk.load());
  // source files are removed so scratch does not accumulate
  std::error_code ec;
  for (int t = 0; t < o.threads; ++t) { for (auto& cl : sources[t]) for (auto& s : cl) fs::remove(s.path, ec); fs::remove(o.scratch + "/dst_t" + std::to_string(t), ec); }
  return verifyFailures.load() == 0 ? 0 : 3;
}
