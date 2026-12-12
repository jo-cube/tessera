// Benchmark-only C adapter over the RocksDB C++ API.
#include <rocksdb/advanced_cache.h>
#include <rocksdb/cache.h>
#include <rocksdb/db.h>
#include <rocksdb/env.h>
#include <rocksdb/file_system.h>
#include <rocksdb/filter_policy.h>
#include <rocksdb/slice_transform.h>
#include <rocksdb/sst_file_writer.h>
#include <rocksdb/statistics.h>
#include <rocksdb/table.h>
#include <rocksdb/version.h>
#include <rocksdb/write_batch.h>
#include <mach/mach.h>
#include <malloc/malloc.h>
#include <libproc.h>
#include <sys/resource.h>
#include <unistd.h>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <vector>
#if defined(__linux__) && defined(__GLIBC__)
#include <malloc.h>
#endif
using namespace ROCKSDB_NAMESPACE;

static void check(const Status& s) {
  if (!s.ok()) { fprintf(stderr, "RocksDB error: %s\n", s.ToString().c_str()); abort(); }
}

// The DB lives on a RAM disk and the WAL is off; syncs are suppressed so no
// F_FULLFSYNC reaches APFS.
class NoSyncFile final : public FSWritableFileWrapper {
  std::unique_ptr<FSWritableFile> owner_;
 public:
  explicit NoSyncFile(std::unique_ptr<FSWritableFile> f) : FSWritableFileWrapper(f.get()), owner_(std::move(f)) {}
  IOStatus Sync(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
  IOStatus Fsync(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
  IOStatus RangeSync(uint64_t, uint64_t, const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
};
class NoSyncDir final : public FSDirectoryWrapper {
 public:
  explicit NoSyncDir(std::unique_ptr<FSDirectory> f) : FSDirectoryWrapper(std::move(f)) {}
  IOStatus Fsync(const IOOptions&, IODebugContext*) override { return IOStatus::OK(); }
  IOStatus FsyncWithDirOptions(const IOOptions&, IODebugContext*, const DirFsyncOptions&) override { return IOStatus::OK(); }
};
class NoSyncFS final : public FileSystemWrapper {
  static void wrap(const IOStatus& s, std::unique_ptr<FSWritableFile>* f) { if (s.ok()) f->reset(new NoSyncFile(std::move(*f))); }
 public:
  NoSyncFS() : FileSystemWrapper(FileSystem::Default()) {}
  const char* Name() const override { return "TesseraBenchNoSyncFS"; }
  IOStatus NewWritableFile(const std::string& n, const FileOptions& o, std::unique_ptr<FSWritableFile>* f, IODebugContext* d) override { auto s = target()->NewWritableFile(n, o, f, d); wrap(s, f); return s; }
  IOStatus ReopenWritableFile(const std::string& n, const FileOptions& o, std::unique_ptr<FSWritableFile>* f, IODebugContext* d) override { auto s = target()->ReopenWritableFile(n, o, f, d); wrap(s, f); return s; }
  IOStatus ReuseWritableFile(const std::string& n, const std::string& old, const FileOptions& o, std::unique_ptr<FSWritableFile>* f, IODebugContext* d) override { auto s = target()->ReuseWritableFile(n, old, o, f, d); wrap(s, f); return s; }
  IOStatus NewDirectory(const std::string& n, const IOOptions& o, std::unique_ptr<FSDirectory>* f, IODebugContext* d) override { auto s = target()->NewDirectory(n, o, f, d); if (s.ok()) f->reset(new NoSyncDir(std::move(*f))); return s; }
  IOStatus SyncFile(const std::string&, const FileOptions&, const IOOptions&, bool, IODebugContext*) override { return IOStatus::OK(); }
};

struct Store { std::unique_ptr<Env> env; std::shared_ptr<Cache> cache; Options opts; std::unique_ptr<DB> db; WriteOptions w; };
struct Reader { PinnableSlice value; std::vector<Slice> keys; std::vector<PinnableSlice> values; std::vector<Status> statuses; };
struct Rec { const char* key; size_t key_len; const char* value; size_t value_len; unsigned char del; };

extern "C" {
uint64_t tb_rss() {
  mach_task_basic_info_data_t m{};
  mach_msg_type_number_t n = MACH_TASK_BASIC_INFO_COUNT;
  task_info(mach_task_self(), MACH_TASK_BASIC_INFO, (task_info_t)&m, &n);
  return m.resident_size;
}
uint64_t tb_live_heap() {
  malloc_statistics_t stats{};
  // A null zone aggregates every allocator zone in the process.
  malloc_zone_statistics(nullptr, &stats);
  return stats.size_in_use;
}
uint64_t tb_footprint() {
  rusage_info_v2 info{};
  if (proc_pid_rusage(getpid(), RUSAGE_INFO_V2, reinterpret_cast<rusage_info_t*>(&info)) != 0) {
    perror("proc_pid_rusage"); abort();
  }
  return info.ri_phys_footprint;
}
bool tb_relieve_allocator() {
#if defined(__APPLE__)
  malloc_zone_pressure_relief(nullptr, 0);
  return true;
#elif defined(__linux__) && defined(__GLIBC__)
  malloc_trim(0);
  return true;
#else
  return false;
#endif
}
const char* tb_version() { static std::string v = GetRocksVersionAsString(true); return v.c_str(); }

void* tb_open(const char* path, uint64_t cache_bytes) {
  auto* s = new Store;
  s->env = NewCompositeEnv(std::make_shared<NoSyncFS>());
  Options& o = s->opts;
  o.create_if_missing = true;
  o.env = s->env.get();
  o.statistics = CreateDBStatistics();
  o.max_background_jobs = 4;
  o.compaction_style = kCompactionStyleLevel;
  o.level_compaction_dynamic_level_bytes = true;
  o.write_buffer_size = 64ULL << 20;
  o.max_write_buffer_number = 2;
  o.compression = kLZ4Compression;
  o.bottommost_compression = kZSTD;
  o.bottommost_compression_opts.enabled = true;
  o.bottommost_compression_opts.max_dict_bytes = 16 << 10;
  o.bottommost_compression_opts.zstd_max_train_bytes = 100 * (16 << 10);
  o.prefix_extractor.reset(NewFixedPrefixTransform(8));  // the 8-byte group id
  BlockBasedTableOptions t;
  t.block_size = 16 << 10;
  t.filter_policy.reset(NewBloomFilterPolicy(10));
  t.index_type = BlockBasedTableOptions::kTwoLevelIndexSearch;
  t.partition_filters = true;
  t.cache_index_and_filter_blocks = true;
  t.pin_top_level_index_and_filter = true;
  HyperClockCacheOptions c(cache_bytes, 0);  // 0: automatic entry sizing
  s->cache = c.MakeSharedCache();
  t.block_cache = s->cache;
  o.table_factory.reset(NewBlockBasedTableFactory(t));
  s->w.disableWAL = true;
  s->w.sync = false;
  check(DB::Open(o, path, &s->db));
  return s;
}
void tb_close(void* p) { auto* s = static_cast<Store*>(p); check(s->db->Close()); delete s; }

void tb_write(void* p, const Rec* r, size_t n) {
  auto* s = static_cast<Store*>(p);
  WriteBatch b;
  for (size_t i = 0; i < n; ++i) {
    Slice k(r[i].key, r[i].key_len);
    check(r[i].del ? b.Delete(k) : b.Put(k, Slice(r[i].value, r[i].value_len)));
  }
  check(s->db->Write(s->w, &b));
}

// Writes one sorted SST file at `file` and ingests it, moving the file.
void tb_ingest(void* p, const char* file, const Rec* r, size_t n) {
  auto* s = static_cast<Store*>(p);
  SstFileWriter w(EnvOptions(), s->opts);
  check(w.Open(file));
  for (size_t i = 0; i < n; ++i) check(w.Put(Slice(r[i].key, r[i].key_len), Slice(r[i].value, r[i].value_len)));
  check(w.Finish());
  IngestExternalFileOptions io;
  io.move_files = true;
  check(s->db->IngestExternalFile({file}, io));
}

void* tb_reader() { return new Reader; }
void tb_reader_free(void* r) { delete static_cast<Reader*>(r); }

int tb_get(void* p, void* rp, const char* k, size_t kl, const char** v, size_t* vl) {
  auto* s = static_cast<Store*>(p); auto* r = static_cast<Reader*>(rp);
  r->value.Reset();
  auto st = s->db->Get(ReadOptions(), s->db->DefaultColumnFamily(), Slice(k, kl), &r->value);
  if (st.IsNotFound()) return 0;
  check(st);
  *v = r->value.data(); *vl = r->value.size();
  return 1;
}

typedef void (*Visit)(void*, size_t, const char*, size_t);
// Keys are `n` keys of `kl` bytes each, packed.
void tb_multi_get(void* p, void* rp, const char* keys, size_t kl, size_t n, int sorted, void* ctx, Visit visit) {
  auto* s = static_cast<Store*>(p); auto* r = static_cast<Reader*>(rp);
  r->keys.clear();
  for (size_t i = 0; i < n; ++i) r->keys.emplace_back(keys + i * kl, kl);
  if (r->values.size() < n) { r->values.resize(n); r->statuses.resize(n); }
  for (size_t i = 0; i < n; ++i) r->values[i].Reset();
  s->db->MultiGet(ReadOptions(), s->db->DefaultColumnFamily(), n, r->keys.data(), r->values.data(), r->statuses.data(), sorted != 0);
  for (size_t i = 0; i < n; ++i) {
    if (r->statuses[i].IsNotFound()) { visit(ctx, i, nullptr, 0); continue; }
    check(r->statuses[i]);
    visit(ctx, i, r->values[i].data(), r->values[i].size());
  }
}

typedef void (*ScanVisit)(void*, const char*, size_t, const char*, size_t);
void tb_scan(void* p, const char* pre, size_t n, void* ctx, ScanVisit visit) {
  auto* s = static_cast<Store*>(p);
  std::string upper(pre, n);
  while (!upper.empty() && (unsigned char)upper.back() == 255) upper.pop_back();
  if (upper.empty()) abort();
  upper.back()++;
  Slice end(upper);
  ReadOptions o;
  o.iterate_upper_bound = &end;
  o.prefix_same_as_start = true;
  std::unique_ptr<Iterator> it(s->db->NewIterator(o));
  for (it->Seek(Slice(pre, n)); it->Valid(); it->Next())
    visit(ctx, it->key().data(), it->key().size(), it->value().data(), it->value().size());
  check(it->status());
}

// Flushes memtables and waits until no flush or compaction is pending.
void tb_drain(void* p) {
  auto* s = static_cast<Store*>(p);
  WaitForCompactOptions o;
  o.flush = true;
  check(s->db->WaitForCompact(o));
  uint64_t errors = 0;
  if (!s->db->GetIntProperty("rocksdb.background-errors", &errors) || errors) abort();
}

// flush bytes, compaction bytes, SST bytes, memtable bytes, cache usage
void tb_stats(void* p, uint64_t* a) {
  auto* s = static_cast<Store*>(p);
  a[0] = s->opts.statistics->getTickerCount(FLUSH_WRITE_BYTES);
  a[1] = s->opts.statistics->getTickerCount(COMPACT_WRITE_BYTES);
  s->db->GetIntProperty("rocksdb.total-sst-files-size", &a[2]);
  s->db->GetIntProperty("rocksdb.cur-size-all-mem-tables", &a[3]);
  a[4] = s->cache->GetUsage();
}
}

// ---- oplog replay: one column family per keyspace, Tessera-comparable ----
// Zstandard level 3 with a trained dictionary at every level, Bloom filters
// (10 bits/key) except on the bottom level, index and filters held in table
// readers rather than a block cache, and an optional HyperClock block cache.
// `block_bytes` is RocksDB's raw (uncompressed) block target.
struct Replay {
  std::unique_ptr<Env> env;
  std::shared_ptr<Cache> cache;
  Options opts;
  std::unique_ptr<DB> db;
  std::vector<ColumnFamilyHandle*> cfs;
  WriteOptions w;
  PinnableSlice value;
};

extern "C" {
void* tb_replay_open(const char* path, const char* const* names, size_t n, uint64_t block_bytes, uint64_t dict_bytes, uint64_t block_cache_bytes) {
  auto* s = new Replay;
  s->env = NewCompositeEnv(std::make_shared<NoSyncFS>());
  DBOptions d;
  d.create_if_missing = true;
  d.create_missing_column_families = true;
  d.env = s->env.get();
  d.statistics = CreateDBStatistics();
  d.max_background_jobs = 4;
  ColumnFamilyOptions c;
  c.compaction_style = kCompactionStyleLevel;
  c.level_compaction_dynamic_level_bytes = true;
  c.write_buffer_size = 64ULL << 20;
  c.max_write_buffer_number = 2;
  c.compression = kZSTD;
  c.compression_opts.level = 3;
  c.compression_opts.max_dict_bytes = static_cast<uint32_t>(dict_bytes);
  c.compression_opts.zstd_max_train_bytes = static_cast<uint32_t>(dict_bytes * 100);
  c.compression_opts.enabled = true;
  c.bottommost_compression = kZSTD;
  c.bottommost_compression_opts = c.compression_opts;
  c.optimize_filters_for_hits = true;
  BlockBasedTableOptions t;
  t.block_size = block_bytes;
  t.filter_policy.reset(NewBloomFilterPolicy(10));
  t.cache_index_and_filter_blocks = false;
  if (block_cache_bytes > 0) {
    HyperClockCacheOptions hc(block_cache_bytes, 0);
    s->cache = hc.MakeSharedCache();
    t.block_cache = s->cache;
    t.no_block_cache = false;
  } else {
    t.no_block_cache = true;
  }
  c.table_factory.reset(NewBlockBasedTableFactory(t));
  std::vector<ColumnFamilyDescriptor> descs{{kDefaultColumnFamilyName, c}};
  for (size_t i = 0; i < n; ++i) descs.emplace_back(names[i], c);
  check(DB::Open(d, path, descs, &s->cfs, &s->db));
  s->opts = Options(d, c);
  s->w.disableWAL = true;
  s->w.sync = false;
  return s;
}
void tb_replay_close(void* p) {
  auto* s = static_cast<Replay*>(p);
  for (auto* cf : s->cfs) check(s->db->DestroyColumnFamilyHandle(cf));
  check(s->db->Close());
  delete s;
}
void tb_replay_write(void* p, size_t cf, const char* k, size_t kl, const char* v, size_t vl, int del) {
  auto* s = static_cast<Replay*>(p);
  auto* h = s->cfs[cf + 1];
  check(del ? s->db->Delete(s->w, h, Slice(k, kl)) : s->db->Put(s->w, h, Slice(k, kl), Slice(v, vl)));
}
int tb_replay_get(void* p, size_t cf, const char* k, size_t kl) {
  auto* s = static_cast<Replay*>(p);
  s->value.Reset();
  auto st = s->db->Get(ReadOptions(), s->cfs[cf + 1], Slice(k, kl), &s->value);
  if (st.IsNotFound()) return 0;
  check(st);
  return 1;
}
int tb_replay_get_mt(void* p, void* rp, size_t cf, const char* k, size_t kl, size_t* vlen_out) {
  auto* s = static_cast<Replay*>(p);
  auto* r = static_cast<Reader*>(rp);
  r->value.Reset();
  auto st = s->db->Get(ReadOptions(), s->cfs[cf + 1], Slice(k, kl), &r->value);
  if (st.IsNotFound()) {
    *vlen_out = 0;
    return 0;
  }
  check(st);
  *vlen_out = r->value.size();
  return 1;
}
void tb_replay_scan_mt(void* p, size_t cf, const char* pre, size_t n, uint64_t* count_out, uint64_t* bytes_out) {
  auto* s = static_cast<Replay*>(p);
  std::string upper(pre, n);
  while (!upper.empty() && (unsigned char)upper.back() == 255) upper.pop_back();
  ReadOptions o;
  Slice end;
  if (!upper.empty()) {
    upper.back()++;
    end = Slice(upper);
    o.iterate_upper_bound = &end;
  }
  Slice prefix(pre, n);
  std::unique_ptr<Iterator> it(s->db->NewIterator(o, s->cfs[cf + 1]));
  uint64_t count = 0;
  uint64_t bytes = 0;
  for (it->Seek(prefix); it->Valid() && it->key().starts_with(prefix); it->Next()) {
    count++;
    bytes += it->key().size() + it->value().size();
  }
  check(it->status());
  *count_out = count;
  *bytes_out = bytes;
}
void tb_replay_scan_all(void* p, size_t cf, void* ctx, ScanVisit visit) {
  auto* s = static_cast<Replay*>(p);
  ReadOptions o;
  o.fill_cache = false;
  std::unique_ptr<Iterator> it(s->db->NewIterator(o, s->cfs[cf + 1]));
  for (it->SeekToFirst(); it->Valid(); it->Next()) {
    visit(ctx, it->key().data(), it->key().size(), it->value().data(), it->value().size());
  }
  check(it->status());
}
uint64_t tb_replay_cache_usage(void* p) {
  auto* s = static_cast<Replay*>(p);
  return s->cache ? s->cache->GetUsage() : 0;
}
// Flushes memtables and waits until no flush or compaction is pending; with
// `full`, first compacts every column family into its bottom level.
void tb_replay_drain(void* p, int full) {
  auto* s = static_cast<Replay*>(p);
  if (full) {
    CompactRangeOptions o;
    o.bottommost_level_compaction = BottommostLevelCompaction::kForce;
    for (size_t i = 1; i < s->cfs.size(); ++i) check(s->db->CompactRange(o, s->cfs[i], nullptr, nullptr));
  }
  WaitForCompactOptions o;
  o.flush = true;
  check(s->db->WaitForCompact(o));
  uint64_t errors = 0;
  if (!s->db->GetIntProperty("rocksdb.background-errors", &errors) || errors) abort();
}
// live SST bytes, memtable bytes, table-reader memory (index and filters),
// SST files, data, index, filter, raw key, raw value bytes, entries,
// deletions, uncompressed data bytes, flush bytes, compaction bytes, level-0 files
void tb_replay_stats(void* p, uint64_t* a) {
  auto* s = static_cast<Replay*>(p);
  for (int i = 0; i < 16; ++i) a[i] = 0;
  for (size_t i = 1; i < s->cfs.size(); ++i) {
    auto* h = s->cfs[i];
    uint64_t v = 0;
    s->db->GetIntProperty(h, "rocksdb.live-sst-files-size", &v); a[0] += v;
    s->db->GetIntProperty(h, "rocksdb.cur-size-all-mem-tables", &v); a[1] += v;
    s->db->GetIntProperty(h, "rocksdb.estimate-table-readers-mem", &v); a[2] += v;
    std::string files;
    if (s->db->GetProperty(h, "rocksdb.num-files-at-level0", &files)) a[14] += std::stoull(files);
    TablePropertiesCollection tables;
    check(s->db->GetPropertiesOfAllTables(h, &tables));
    a[3] += tables.size();
    for (auto& [name, t] : tables) {
      a[4] += t->data_size; a[5] += t->index_size; a[6] += t->filter_size;
      a[7] += t->raw_key_size; a[8] += t->raw_value_size; a[9] += t->num_entries;
      a[10] += t->num_deletions; a[11] += t->uncompressed_data_size;
    }
  }
  a[12] = s->opts.statistics->getTickerCount(FLUSH_WRITE_BYTES);
  a[13] = s->opts.statistics->getTickerCount(COMPACT_WRITE_BYTES);
}
}
