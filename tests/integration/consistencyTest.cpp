// What a write status promises, and what a later read may return, when replicas fail part way
// through. Background repair and failure detection are switched off so that each test decides which
// replica holds which operation, instead of racing the maintenance loop.
#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <fstream>
#include <string>
#include <vector>

#include "aegisfs/net.hpp"
#include "aegisfs/partition.hpp"
#include "aegisfs/replication.hpp"
#include "support/clusterFixture.hpp"

using namespace aegisfs;
using namespace aegisfs::test;

namespace {

void holdStill(NodeConfig& cfg) {
  cfg.failureDetectionEnabled = false;
  cfg.repairEnabled = false;
}

std::string textFile(const std::string& text) {
  static std::atomic<uint64_t> sequence{0};
  std::string path = (fs::temp_directory_path() /
                      ("aegisfs_consistency_" + std::to_string(::getpid()) + "_" +
                       std::to_string(sequence.fetch_add(1))))
                         .string();
  std::ofstream out(path, std::ios::binary);
  out << text;
  return path;
}

std::string slurp(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

// Cluster indices of the file's designated replicas, in ring order.
std::vector<size_t> replicasOf(Cluster& cl, size_t entry, const std::string& name) {
  Client c = cl.client(entry, "locator");
  auto ls = c.ls(name);
  std::vector<size_t> out;
  for (int i = 0; i < ls.info.getI64("replicas"); ++i) {
    int idx = cl.indexOfAddr(ls.info.getOr("r" + std::to_string(i) + "_addr"));
    if (idx >= 0) out.push_back(static_cast<size_t>(idx));
  }
  return out;
}

SegmentRef appendRef(const std::string& opId, const std::string& payload, uint64_t seq,
                     uint64_t lamport) {
  SegmentRef seg;
  seg.kind = SegKind::Append;
  seg.opId = opId;
  seg.clientId = "crafted";
  seg.clientSeq = seq;
  seg.lamportTs = lamport;
  seg.size = payload.size();
  seg.sha = sha256(payload);
  seg.diskName = "append-" + opId + ".seg";
  return seg;
}

// Put one operation on exactly one replica, as a partially failed fan-out would leave it.
Status put(Cluster& cl, size_t node, const std::string& name, const SegmentRef& seg,
           const std::string& payload) {
  size_t off = 0;
  return repl::replicateSegment(
      cl.addr(node), makeFileId(name), name, "", seg, payload.size(),
      [&](char* b, size_t cap) -> size_t {
        size_t n = std::min(cap, payload.size() - off);
        std::memcpy(b, payload.data() + off, n);
        off += n;
        return n;
      },
      false);
}

std::string replicaBytes(Cluster& cl, size_t node, const std::string& name) {
  Client c = cl.client(node, "inspector");
  std::string out = cl.root() + "/replica" + std::to_string(node) + ".bin";
  auto r = c.getFromReplica(cl.addr(node), name, out);
  return r.ok() ? slurp(out) : "<" + std::string(statusName(r.status)) + ">";
}

}  // namespace

// The client retries a DEGRADED write. A retry that finds the operation already stored on one
// replica must not turn that into OK.
TEST(Consistency, RetryOfADegradedAppendStaysDegraded) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  Client c = cl.client(0, "writer");
  ASSERT_TRUE(c.create(textFile("base;"), "deg/f").ok());
  cl.stopNode(1);
  cl.stopNode(2);

  auto r = c.append(textFile("A;"), "deg/f");
  EXPECT_EQ(r.status, Status::Degraded) << statusName(r.status);
  EXPECT_EQ(r.info.getI64("committed"), 1);
}

// A retry carries the bytes again, so it can finish the replication the first attempt could not.
TEST(Consistency, RetryCompletesReplicationOfAPartialAppend) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  ASSERT_TRUE(cl.client(0, "creator").create(textFile("base;"), "fill/f").ok());
  const std::string payload = "A;";
  SegmentRef seg = appendRef("partial", payload, 1, 20);
  ASSERT_EQ(put(cl, 1, "fill/f", seg, payload), Status::Ok);

  std::string host;
  int port = 0;
  ASSERT_TRUE(parseEndpoint(cl.addr(0), host, port));
  Conn conn = Conn::dial(host, port, 2000);
  ASSERT_TRUE(conn.valid());
  Fields h;
  h.set("file", "fill/f");
  h.set("clientId", "crafted");
  h.set("opId", "partial");
  size_t off = 0;
  ASSERT_EQ(writeFrameStreaming(conn, MsgType::Append, h, payload.size(),
                                [&](char* b, size_t cap) -> size_t {
                                  size_t n = std::min(cap, payload.size() - off);
                                  std::memcpy(b, payload.data() + off, n);
                                  off += n;
                                  return n;
                                }),
            Status::Ok);
  Frame reply;
  ASSERT_EQ(readFrame(conn, reply), Status::Ok);
  EXPECT_EQ(static_cast<Status>(reply.header.getI64("status")), Status::Ok);
  EXPECT_EQ(reply.header.getI64("committed"), 3);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(replicaBytes(cl, i, "fill/f"), "base;A;") << i;
}

// An acknowledged append that only one replica holds must never silently disappear from the same
// client's reads: the read is STALE while that replica is away, and complete once it is back.
TEST(Consistency, ReadNeverOmitsAnAcknowledgedAppend) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  Client c = cl.client(0, "writer");
  c.setRetryPolicy({2, 20});
  ASSERT_TRUE(c.create(textFile("base;"), "ryw/g").ok());
  cl.node(0)->observeLamport(1000);  // the first coordinator's clock is well ahead of the others
  cl.stopNode(1);
  cl.stopNode(2);
  auto first = c.append(textFile("A;"), "ryw/g");
  ASSERT_EQ(first.status, Status::Degraded) << statusName(first.status);

  cl.restartNode(1);
  cl.restartNode(2);
  ASSERT_TRUE(cl.awaitConvergence(3));
  cl.stopNode(0);  // the only holder of A is now away
  c.setEntry(cl.addr(1));
  auto second = c.append(textFile("B;"), "ryw/g");
  ASSERT_EQ(second.status, Status::Degraded) << statusName(second.status);

  const std::string out = cl.root() + "/ryw.out";
  auto missing = c.get("ryw/g", out);
  EXPECT_EQ(missing.status, Status::Stale) << statusName(missing.status) << " " << slurp(out);

  cl.restartNode(0);
  ASSERT_TRUE(cl.awaitConvergence(3));
  for (size_t i = 0; i < 3; ++i) cl.node(i)->antiEntropy();
  auto complete = c.get("ryw/g", out);
  ASSERT_TRUE(complete.ok()) << statusName(complete.status);
  EXPECT_EQ(slurp(out), "base;A;B;");  // and in the order this client issued them
}

// One operation can reach different replicas with different ordering metadata when a retry cannot
// see the first copy. Replicas have to settle on one order.
TEST(Consistency, MergeSettlesTwoOrderingsOfOneOperation) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  Client c = cl.client(0, "writer");
  ASSERT_TRUE(c.create(textFile("base;"), "ord/f").ok());
  ASSERT_EQ(put(cl, 0, "ord/f", appendRef("retried", "A;", 1, 10), "A;"), Status::Ok);
  for (size_t i = 0; i < 3; ++i)
    ASSERT_EQ(put(cl, i, "ord/f", appendRef("between", "B;", 2, 11), "B;"), Status::Ok);
  EXPECT_EQ(put(cl, 1, "ord/f", appendRef("retried", "A;", 1, 12), "A;"), Status::Ok);
  EXPECT_EQ(put(cl, 2, "ord/f", appendRef("retried", "A;", 1, 12), "A;"), Status::Ok);

  auto m = c.merge("ord/f");
  EXPECT_EQ(m.status, Status::Ok) << statusName(m.status);
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(replicaBytes(cl, i, "ord/f"), "base;A;B;") << i;
}

TEST(Consistency, AntiEntropySettlesTwoOrderingsOfOneOperation) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  ASSERT_TRUE(cl.client(0, "writer").create(textFile("base;"), "ord/g").ok());
  ASSERT_EQ(put(cl, 0, "ord/g", appendRef("retried", "A;", 1, 10), "A;"), Status::Ok);
  for (size_t i = 0; i < 3; ++i)
    ASSERT_EQ(put(cl, i, "ord/g", appendRef("between", "B;", 2, 11), "B;"), Status::Ok);
  ASSERT_EQ(put(cl, 1, "ord/g", appendRef("retried", "A;", 1, 12), "A;"), Status::Ok);
  ASSERT_EQ(put(cl, 2, "ord/g", appendRef("retried", "A;", 1, 12), "A;"), Status::Ok);

  for (size_t i = 0; i < 3; ++i) cl.node(i)->antiEntropy();
  for (size_t i = 0; i < 3; ++i) EXPECT_EQ(replicaBytes(cl, i, "ord/g"), "base;A;B;") << i;
}

// A replica that missed the create can still receive a later append. What it holds is not a version
// of the file, so no read may be served from it.
TEST(Consistency, ReplicaWithoutTheBaseNeverServesARead) {
  Cluster cl(3, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(3));
  auto reps = replicasOf(cl, 0, "partial/f");
  ASSERT_EQ(reps.size(), 3u);
  const size_t entry = reps[0], late = reps[2];
  cl.stopNode(late);
  Client c = cl.client(entry, "writer");
  c.setRetryPolicy({2, 20});
  ASSERT_EQ(c.create(textFile("base;"), "partial/f").status, Status::Degraded);
  cl.restartNode(late);
  ASSERT_TRUE(cl.awaitConvergence(3));
  auto a = c.append(textFile("A;"), "partial/f");
  ASSERT_TRUE(a.ok()) << statusName(a.status);

  const std::string out = cl.root() + "/partial.out";
  Client reader = cl.client(entry, "someone-else");
  auto g = reader.get("partial/f", out);
  ASSERT_TRUE(g.ok()) << statusName(g.status);
  EXPECT_EQ(slurp(out), "base;A;");
  EXPECT_EQ(replicaBytes(cl, late, "partial/f"), "<STALE>");

  // With only the incomplete copy reachable the read fails instead of returning a fragment.
  cl.stopNode(reps[0]);
  cl.stopNode(reps[1]);
  reader.setEntry(cl.addr(late));
  reader.setRetryPolicy({1, 0});
  auto alone = reader.get("partial/f", out);
  EXPECT_EQ(alone.status, Status::Stale) << statusName(alone.status);
}

// A node that is handing a file off must not delete an operation that arrived after it looked.
TEST(Consistency, HandOffKeepsAnOperationThatArrivesWhileItRuns) {
  Cluster cl(4, 3, 0, holdStill);
  ASSERT_TRUE(cl.awaitConvergence(4));
  ASSERT_TRUE(cl.client(0, "writer").create(textFile("base;"), "hand/f").ok());
  auto reps = replicasOf(cl, 0, "hand/f");
  size_t outsider = 0;
  while (std::find(reps.begin(), reps.end(), outsider) != reps.end()) ++outsider;

  // Give the outsider the copy a previous membership view would have left on it.
  Manifest m;
  ASSERT_TRUE(cl.node(reps[0])->storage()->loadManifest(makeFileId("hand/f"), m));
  SegmentRef base = m.segments.front();
  size_t off = 0;
  const std::string basePayload = "base;";
  ASSERT_EQ(repl::replicateSegment(
                cl.addr(outsider), m.fileId, m.filename, m.createOpId, base, basePayload.size(),
                [&](char* b, size_t cap) -> size_t {
                  size_t n = std::min(cap, basePayload.size() - off);
                  std::memcpy(b, basePayload.data() + off, n);
                  off += n;
                  return n;
                },
                true),
            Status::Ok);

  std::atomic<bool> injected{false};
  fault::setCrashHook([&](const char* point) {
    if (std::string(point) == "handoff.beforeDelete" && !injected.exchange(true))
      EXPECT_EQ(put(cl, outsider, "hand/f", appendRef("late", "L;", 1, 50), "L;"), Status::Ok);
    return false;
  });
  cl.node(outsider)->reconcilePlacement();
  fault::setCrashHook(nullptr);
  ASSERT_TRUE(injected.load());

  Manifest after;
  ASSERT_TRUE(cl.node(outsider)->storage()->loadManifest(m.fileId, after))
      << "the only copy of the late operation was deleted";
  EXPECT_TRUE(after.hasOp("late"));

  // The next pass hands the new operation over and only then drops the local copy.
  cl.node(outsider)->reconcilePlacement();
  EXPECT_FALSE(cl.node(outsider)->storage()->exists(m.fileId));
  for (size_t r : reps) EXPECT_EQ(replicaBytes(cl, r, "hand/f"), "base;L;") << r;
}
