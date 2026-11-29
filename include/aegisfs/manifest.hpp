#pragma once
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "aegisfs/common.hpp"
#include "aegisfs/hash.hpp"

namespace aegisfs {

enum class SegKind : uint8_t { Base = 0, Append = 1 };

// A reference to one immutable on-disk segment.
struct SegmentRef {
  SegKind kind{SegKind::Append};
  std::string opId;        // globally unique operation id (idempotency key)
  std::string clientId;    // issuing client
  uint64_t clientSeq{0};   // per-client monotonically increasing sequence
  uint64_t lamportTs{0};   // coordinator logical clock (cross-client ordering)
  uint64_t size{0};         // bytes
  Sha256Digest sha{};       // checksum of segment bytes
  std::string diskName;    // file name within files/<fileId>/

  // Deterministic total order across clients.
  bool orderBefore(const SegmentRef& o) const;
  // Everything about the operation except where it sorts: same kind, issuer and bytes.
  bool sameContent(const SegmentRef& o) const;
};

// Per logical file metadata. Atomically committed to disk.
struct Manifest {
  std::string filename;      // logical AegisFS name (normalized)
  std::string fileId;       // hex of ringId(filename), fixed width
  std::string createOpId;  // op id of the create
  uint64_t version{0};       // bumped on every committed op
  std::vector<SegmentRef> segments;  // base + appends

  bool hasOp(const std::string& opId) const;
  // Insert a segment if its opId is new (idempotent). Returns true if inserted.
  bool addSegment(const SegmentRef& seg);
  // True once the create is stored. Without it the segments are not any version of the file.
  bool hasBase() const;
  // A retry that could not see the first copy can store one operation with two orderings. Replicas
  // settle on the smallest (Lamport time, client sequence), which they reach in any exchange order.
  // wouldReorder says whether `seg` carries a smaller one than the stored copy; reorder adopts it.
  bool wouldReorder(const SegmentRef& seg) const;
  bool reorder(const SegmentRef& seg);
  // True if, for every number n listed in `ranges` ("1-3,7"), the operation `prefix` + n is here.
  // False for text that is not a range list.
  bool containsOps(const std::string& prefix, const std::string& ranges) const;
  // Segments in canonical order (base first, then appends by orderBefore).
  std::vector<const SegmentRef*> ordered() const;
  uint64_t totalSize() const;

  void serialize(std::string& out) const;
  static std::optional<Manifest> parse(const uint8_t* data, size_t len);
};

// Compact text form of a set of operation numbers, for containsOps.
std::string encodeRanges(const std::set<uint64_t>& numbers);

// fileId = fixed 16-hex-char ring id of the filename.
std::string makeFileId(const std::string& filename);

}  // namespace aegisfs
