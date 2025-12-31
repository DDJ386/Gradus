// Unit tests for btree_olc::BPlusTree remove APIs (no external framework)
#include "common/btree_olc/BTreeOLC.h"

#include <atomic>
#include <barrier>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <thread>
#include <string>
#include <vector>

#define ASSERT_TRUE(cond)                                                                          \
	do {                                                                                           \
		if (!(cond)) {                                                                             \
			std::cerr << "ASSERT_TRUE failed at " << __FILE__ << ":" << __LINE__ << ": " #cond \
					  << std::endl;                                                                \
			return false;                                                                          \
		}                                                                                          \
	} while (0)

#define ASSERT_FALSE(cond) ASSERT_TRUE(!(cond))

#define ASSERT_EQ(a, b)                                                                            \
	do {                                                                                           \
		auto _va = (a);                                                                            \
		auto _vb = (b);                                                                            \
		if (!((_va) == (_vb))) {                                                                   \
			std::cerr << "ASSERT_EQ failed at " << __FILE__ << ":" << __LINE__ << ": (" << #a    \
					  << " = " << _va << ") vs (" << #b << " = " << _vb << ")" << std::endl; \
			return false;                                                                          \
		}                                                                                          \
	} while (0)

namespace star::test {

struct U64KeyCmp {
	int operator()(const std::uint64_t& a, const std::uint64_t& b) const noexcept {
		if (a < b)
			return -1;
		if (a > b)
			return 1;
		return 0;
	}
};

struct U64ValueCmp {
	int operator()(const std::uint64_t& a, const std::uint64_t& b) const noexcept { return a == b ? 0 : 1; }
};

// NOTE: BTreeLeaf uses a strict static_assert(LeafPageSize > sizeof(BTreeLeaf)).
// With the current maxEntries formula and uint64_t key/value, LeafPageSize=4096
// can end up exactly equal to sizeof(BTreeLeaf) and fail the assertion.
// Pick a slightly larger, non-multiple size to keep tests simple.
using Tree = btreeolc::BPlusTree<std::uint64_t, std::uint64_t, U64KeyCmp, U64ValueCmp, 1024, 4100, 4096>;

static constexpr std::uint64_t value_for(std::uint64_t key) { return key * 10 + 1; }

struct XorShift64 {
	std::uint64_t s;
	explicit XorShift64(std::uint64_t seed) : s(seed ? seed : 0x9e3779b97f4a7c15ULL) {}
	std::uint64_t next() {
		std::uint64_t x = s;
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		s = x;
		return x;
	}
	std::uint64_t uniform(std::uint64_t n) { return n == 0 ? 0 : (next() % n); }
};

static std::uint64_t env_u64(const char* name, std::uint64_t def) {
	const char* s = std::getenv(name);
	if (s == nullptr || *s == '\0') {
		return def;
	}
	char* end = nullptr;
	unsigned long long v = std::strtoull(s, &end, 10);
	if (end == s) {
		return def;
	}
	return static_cast<std::uint64_t>(v);
}

static int env_i32(const char* name, int def) {
	return static_cast<int>(env_u64(name, static_cast<std::uint64_t>(def)));
}

static bool test_remove_basic() {
	Tree tree(/*isUnique=*/true);

	constexpr std::uint64_t N = 1000;
	for (std::uint64_t k = 1; k <= N; ++k) {
		ASSERT_TRUE(tree.insert(k, k * 10));
	}
	ASSERT_EQ(tree.size(), static_cast<std::size_t>(N));

	std::uint64_t out = 0;
	ASSERT_TRUE(tree.lookup(123, out));
	ASSERT_EQ(out, 1230ULL);

	ASSERT_TRUE(tree.remove(123));
	ASSERT_FALSE(tree.lookup(123, out));
	ASSERT_EQ(tree.size(), static_cast<std::size_t>(N - 1));

	// remove again should fail
	ASSERT_FALSE(tree.remove(123));
	ASSERT_EQ(tree.size(), static_cast<std::size_t>(N - 1));

	// removing a missing key should fail
	ASSERT_FALSE(tree.remove(999999));

	// untouched keys still present
	ASSERT_TRUE(tree.lookup(1, out));
	ASSERT_EQ(out, 10ULL);
	ASSERT_TRUE(tree.lookup(N, out));
	ASSERT_EQ(out, N * 10);
	return true;
}

static bool test_remove_with_value_predicate() {
	Tree tree(/*isUnique=*/true);

	ASSERT_TRUE(tree.insert(42, 100));
	ASSERT_EQ(tree.size(), 1ULL);

	auto r1 = tree.remove(42, [](const std::uint64_t&) {
		return btreeolc::RemovePredicateResult::VALUE_NOT_SATISFYING_PREDICATE;
	});
	ASSERT_EQ(static_cast<int>(r1), static_cast<int>(btreeolc::RemoveResult::VALUE_NOT_SATISFYING_PREDICATE));
	std::uint64_t out = 0;
	ASSERT_TRUE(tree.lookup(42, out));
	ASSERT_EQ(out, 100ULL);
	ASSERT_EQ(tree.size(), 1ULL);

	auto r2 = tree.remove(42, [](const std::uint64_t&) {
		return btreeolc::RemovePredicateResult::VALUE_HAS_OTHER_REFERENCE;
	});
	ASSERT_EQ(static_cast<int>(r2), static_cast<int>(btreeolc::RemoveResult::VALUE_HAS_OTHER_REFERENCE));
	ASSERT_TRUE(tree.lookup(42, out));
	ASSERT_EQ(out, 100ULL);
	ASSERT_EQ(tree.size(), 1ULL);

	auto r3 = tree.remove(42, [](const std::uint64_t& v) {
		return v == 100 ? btreeolc::RemovePredicateResult::GOOD
						: btreeolc::RemovePredicateResult::VALUE_NOT_SATISFYING_PREDICATE;
	});
	ASSERT_EQ(static_cast<int>(r3), static_cast<int>(btreeolc::RemoveResult::GOOD));
	ASSERT_FALSE(tree.lookup(42, out));
	ASSERT_EQ(tree.size(), 0ULL);

	auto r4 = tree.remove(42, [](const std::uint64_t&) { return btreeolc::RemovePredicateResult::GOOD; });
	ASSERT_EQ(static_cast<int>(r4), static_cast<int>(btreeolc::RemoveResult::KEY_NOT_FOUND));
	return true;
}

static bool test_remove_and_process_adjacent_tuples_semantics() {
	Tree tree(/*isUnique=*/true);
	ASSERT_TRUE(tree.insert(10, 1));
	ASSERT_TRUE(tree.insert(20, 2));
	ASSERT_TRUE(tree.insert(30, 3));
	ASSERT_EQ(tree.size(), 3ULL);

	bool called = false;
	bool ok = tree.remove_and_process_adjacent_keys(
		20,
		[&](const std::uint64_t* prev_key,
			std::uint64_t* prev_value,
			const std::uint64_t* cur_key,
			std::uint64_t* cur_value,
			const std::uint64_t* next_key,
			std::uint64_t* next_value) {
			called = true;
			ASSERT_TRUE(prev_key != nullptr);
			ASSERT_TRUE(next_key != nullptr);
			ASSERT_EQ(*prev_key, 10ULL);
			ASSERT_EQ(*cur_key, 20ULL);
			ASSERT_EQ(*next_key, 30ULL);

			ASSERT_TRUE(prev_value != nullptr);
			ASSERT_TRUE(cur_value != nullptr);
			ASSERT_TRUE(next_value != nullptr);
			ASSERT_EQ(*prev_value, 1ULL);
			ASSERT_EQ(*cur_value, 2ULL);
			ASSERT_EQ(*next_value, 3ULL);
			return true; // delete
		});
	ASSERT_TRUE(called);
	ASSERT_TRUE(ok);
	ASSERT_EQ(tree.size(), 2ULL);
	std::uint64_t out = 0;
	ASSERT_FALSE(tree.lookup(20, out));
	ASSERT_TRUE(tree.lookup(10, out));
	ASSERT_TRUE(tree.lookup(30, out));

	// If processor returns false, key should not be deleted.
	called = false;
	ok = tree.remove_and_process_adjacent_keys(
		10,
		[&](const std::uint64_t* prev_key,
			std::uint64_t* prev_value,
			const std::uint64_t* cur_key,
			std::uint64_t* cur_value,
			const std::uint64_t* next_key,
			std::uint64_t* next_value) {
			called = true;
			ASSERT_TRUE(prev_key == nullptr);
			ASSERT_TRUE(prev_value == nullptr);
			ASSERT_TRUE(cur_key != nullptr);
			ASSERT_TRUE(cur_value != nullptr);
			ASSERT_TRUE(next_key != nullptr);
			ASSERT_TRUE(next_value != nullptr);
			ASSERT_EQ(*cur_key, 10ULL);
			ASSERT_EQ(*cur_value, 1ULL);
			ASSERT_EQ(*next_key, 30ULL);
			ASSERT_EQ(*next_value, 3ULL);
			return false; // keep
		});
	ASSERT_TRUE(called);
	ASSERT_FALSE(ok);
	ASSERT_EQ(tree.size(), 2ULL);
	ASSERT_TRUE(tree.lookup(10, out));

	// Missing key: processor should not run.
	called = false;
	ok = tree.remove_and_process_adjacent_keys(
		999,
		[&](const std::uint64_t*,
			std::uint64_t*,
			const std::uint64_t*,
			std::uint64_t*,
			const std::uint64_t*,
			std::uint64_t*) {
			called = true;
			return true;
		});
	ASSERT_FALSE(called);
	ASSERT_FALSE(ok);
	return true;
}

static bool test_concurrent_insert_remove_lookup_disjoint_writers() {
	Tree tree(/*isUnique=*/true);

	constexpr int kWriters = 4;
	constexpr int kReaders = 4;
	constexpr std::uint64_t kRangePerWriter = 2000;
	constexpr std::uint64_t kOpsPerWriter = 30000;
	constexpr std::uint64_t kWarmupInserts = 1000;
	constexpr std::uint64_t kKeySpace = kWriters * kRangePerWriter;

	// Warmup some keys (single-threaded) to ensure we have multiple leaves.
	for (std::uint64_t k = 0; k < kWarmupInserts; ++k) {
		(void)tree.insert(k, value_for(k));
	}

	std::barrier start_barrier(kWriters + kReaders);
	std::atomic<bool> stop_readers{false};
	std::atomic<bool> ok{true};

	// Each writer has sole ownership of its key range, so insert/remove results
	// should match its local truth precisely even under concurrent readers.
	std::vector<std::vector<std::uint8_t>> present(kWriters);
	for (int w = 0; w < kWriters; ++w) {
		present[w].assign(static_cast<std::size_t>(kRangePerWriter), 0);
	}

	auto writer_fn = [&](int wid) {
		XorShift64 rng(0xC0FFEEULL + static_cast<std::uint64_t>(wid) * 0x9e3779b97f4a7c15ULL);
		const std::uint64_t base = static_cast<std::uint64_t>(wid) * kRangePerWriter;

		// Initialize local state based on warmup inserts that fall into range.
		for (std::uint64_t i = 0; i < kRangePerWriter; ++i) {
			std::uint64_t key = base + i;
			if (key < kWarmupInserts) {
				present[wid][static_cast<std::size_t>(i)] = 1;
			}
		}

		start_barrier.arrive_and_wait();

		for (std::uint64_t op = 0; op < kOpsPerWriter; ++op) {
			if (!ok.load(std::memory_order_relaxed)) {
				return;
			}

			const std::uint64_t idx = rng.uniform(kRangePerWriter);
			const std::uint64_t key = base + idx;
			const bool do_insert = (rng.next() & 1ULL) == 0;
			std::uint8_t& local_present = present[wid][static_cast<std::size_t>(idx)];

			if (do_insert) {
				bool expected = (local_present == 0);
				bool inserted = tree.insert(key, value_for(key));
				if (inserted != expected) {
					ok.store(false, std::memory_order_relaxed);
					return;
				}
				if (inserted) {
					local_present = 1;
				}
			} else {
				bool expected = (local_present != 0);
				bool removed = tree.remove(key);
				if (removed != expected) {
					ok.store(false, std::memory_order_relaxed);
					return;
				}
				if (removed) {
					local_present = 0;
				}
			}

			// Occasionally validate lookup correctness for a key we just touched.
			if ((op % 1024) == 0) {
				std::uint64_t out = 0;
				bool found = tree.lookup(key, out);
				if (found) {
					if (out != value_for(key)) {
						ok.store(false, std::memory_order_relaxed);
						return;
					}
				}
			}
		}
	};

	auto reader_fn = [&](int rid) {
		XorShift64 rng(0xBADC0DEULL + static_cast<std::uint64_t>(rid) * 0xD1B54A32D192ED03ULL);
		start_barrier.arrive_and_wait();

		std::uint64_t out = 0;
		while (!stop_readers.load(std::memory_order_relaxed) && ok.load(std::memory_order_relaxed)) {
			const std::uint64_t key = rng.uniform(kKeySpace);
			bool found = tree.lookup(key, out);
			if (found) {
				if (out != value_for(key)) {
					ok.store(false, std::memory_order_relaxed);
					return;
				}
			}

			// Also exercise value-match lookup path.
			bool found2 = tree.lookup(key, value_for(key), out);
			if (found2) {
				if (out != value_for(key)) {
					ok.store(false, std::memory_order_relaxed);
					return;
				}
			}
		}
	};

	std::vector<std::thread> writers;
	std::vector<std::thread> readers;
	writers.reserve(kWriters);
	readers.reserve(kReaders);
	for (int i = 0; i < kWriters; ++i) {
		writers.emplace_back(writer_fn, i);
	}
	for (int i = 0; i < kReaders; ++i) {
		readers.emplace_back(reader_fn, i);
	}

	for (auto& t : writers) {
		t.join();
	}
	stop_readers.store(true, std::memory_order_relaxed);
	for (auto& t : readers) {
		t.join();
	}

	ASSERT_TRUE(ok.load(std::memory_order_relaxed));

	// Build expected set after concurrent ops and validate final contents.
	std::vector<std::uint8_t> expected_present(static_cast<std::size_t>(kKeySpace), 0);
	std::size_t expected_count = 0;
	for (int w = 0; w < kWriters; ++w) {
		const std::uint64_t base = static_cast<std::uint64_t>(w) * kRangePerWriter;
		for (std::uint64_t i = 0; i < kRangePerWriter; ++i) {
			const std::uint8_t p = present[w][static_cast<std::size_t>(i)];
			expected_present[static_cast<std::size_t>(base + i)] = p;
			expected_count += (p != 0);
		}
	}
	ASSERT_EQ(tree.size(), expected_count);

	std::vector<std::pair<std::uint64_t, std::uint64_t>> res;
	tree.scan(0, kKeySpace ? (kKeySpace - 1) : 0, true, true, 0, res);

	// Scan should return exactly the present keys with correct values.
	ASSERT_EQ(res.size(), expected_count);
	for (const auto& kv : res) {
		const std::uint64_t key = kv.first;
		const std::uint64_t val = kv.second;
		ASSERT_TRUE(key < kKeySpace);
		ASSERT_TRUE(expected_present[static_cast<std::size_t>(key)] != 0);
		ASSERT_EQ(val, value_for(key));
		expected_present[static_cast<std::size_t>(key)] = 0;
	}
	// Ensure no expected keys were missing from scan.
	for (std::uint64_t key = 0; key < kKeySpace; ++key) {
		ASSERT_TRUE(expected_present[static_cast<std::size_t>(key)] == 0);
	}
	return true;
}

static bool test_concurrent_adjacent_remove_under_readers() {
	Tree tree(/*isUnique=*/true);

	constexpr std::uint64_t kN = 5000;
	for (std::uint64_t k = 0; k < kN; ++k) {
		ASSERT_TRUE(tree.insert(k, value_for(k)));
	}

	constexpr int kDeleters = 4;
	constexpr int kReaders = 4;
	std::barrier start_barrier(kDeleters + kReaders);
	std::atomic<bool> stop_readers{false};
	std::atomic<bool> ok{true};

	auto deleter_fn = [&](int did) {
		start_barrier.arrive_and_wait();

		// Delete disjoint stripes to avoid conflicting deletes.
		for (std::uint64_t key = static_cast<std::uint64_t>(did); key < kN; key += static_cast<std::uint64_t>(kDeleters)) {
			if (!ok.load(std::memory_order_relaxed)) {
				return;
			}
			bool removed = tree.remove_and_process_adjacent_keys(
				key,
				[&](const std::uint64_t* prev_key,
					std::uint64_t* prev_value,
					const std::uint64_t* cur_key,
					std::uint64_t* cur_value,
					const std::uint64_t* next_key,
					std::uint64_t* next_value) {
					if (!ok.load(std::memory_order_relaxed)) {
						return false;
					}
					if (cur_key == nullptr || cur_value == nullptr) {
						ok.store(false, std::memory_order_relaxed);
						return false;
					}
					if (*cur_key != key || *cur_value != value_for(key)) {
						ok.store(false, std::memory_order_relaxed);
						return false;
					}

					if (prev_key) {
						if (prev_value == nullptr) {
							ok.store(false, std::memory_order_relaxed);
							return false;
						}
						if (!(*prev_key < *cur_key) || *prev_value != value_for(*prev_key)) {
							ok.store(false, std::memory_order_relaxed);
							return false;
						}
					}
					if (next_key) {
						if (next_value == nullptr) {
							ok.store(false, std::memory_order_relaxed);
							return false;
						}
						if (!(*cur_key < *next_key) || *next_value != value_for(*next_key)) {
							ok.store(false, std::memory_order_relaxed);
							return false;
						}
					}
					return true;
				});
			if (!removed) {
				// With disjoint key ownership and callback always returning true,
				// a failure to remove indicates a correctness issue.
				ok.store(false, std::memory_order_relaxed);
				return;
			}
		}
	};

	auto reader_fn = [&](int rid) {
		XorShift64 rng(0xCAFEBABEULL + static_cast<std::uint64_t>(rid) * 0xD1B54A32D192ED03ULL);
		start_barrier.arrive_and_wait();

		std::uint64_t out = 0;
		while (!stop_readers.load(std::memory_order_relaxed) && ok.load(std::memory_order_relaxed)) {
			const std::uint64_t key = rng.uniform(kN);
			bool found = tree.lookup(key, out);
			if (found) {
				if (out != value_for(key)) {
					ok.store(false, std::memory_order_relaxed);
					return;
				}
			}
		}
	};

	std::vector<std::thread> deleters;
	std::vector<std::thread> readers;
	deleters.reserve(kDeleters);
	readers.reserve(kReaders);
	for (int i = 0; i < kDeleters; ++i) {
		deleters.emplace_back(deleter_fn, i);
	}
	for (int i = 0; i < kReaders; ++i) {
		readers.emplace_back(reader_fn, i);
	}

	for (auto& t : deleters) {
		t.join();
	}
	stop_readers.store(true, std::memory_order_relaxed);
	for (auto& t : readers) {
		t.join();
	}

	ASSERT_TRUE(ok.load(std::memory_order_relaxed));
	// After deletions, tree should be empty or close to empty. Because we allow
	// a permissive non-removal only if already absent, the final tree must be empty.
	ASSERT_EQ(tree.size(), 0ULL);
	std::vector<std::pair<std::uint64_t, std::uint64_t>> res;
	tree.scan(0, kN - 1, true, true, 0, res);
	ASSERT_EQ(res.size(), 0ULL);
	return true;
}

static bool test_concurrent_high_conflict_stress() {
	Tree tree(/*isUnique=*/true);

	constexpr int kThreads = 8;
	constexpr std::uint64_t kKeySpace = 256;      // small keyspace => high conflict
	constexpr std::uint64_t kOpsPerThread = 80000; // keep Debug runtime reasonable

	std::barrier start_barrier(kThreads);
	std::atomic<bool> ok{true};
	std::atomic<std::uint64_t> first_fail_tag{0};

	auto fail = [&](std::uint64_t tag) {
		ok.store(false, std::memory_order_relaxed);
		std::uint64_t expected = 0;
		(void)first_fail_tag.compare_exchange_strong(expected, tag, std::memory_order_relaxed);
	};

	auto worker = [&](int tid) {
		XorShift64 rng(0xDEADBEEFCAFEBABEULL ^ (static_cast<std::uint64_t>(tid) * 0x9e3779b97f4a7c15ULL));
		start_barrier.arrive_and_wait();

		std::uint64_t out = 0;
		for (std::uint64_t i = 0; i < kOpsPerThread; ++i) {
			if (!ok.load(std::memory_order_relaxed)) {
				return;
			}
			const std::uint64_t key = rng.uniform(kKeySpace);
			const std::uint64_t dice = rng.next();
			if ((dice % 10) < 4) {
				// insert
				(void)tree.insert(key, value_for(key));
			} else if ((dice % 10) < 8) {
				// remove
				(void)tree.remove(key);
			} else {
				// lookup + value-match lookup
				bool found = tree.lookup(key, out);
				if (found && out != value_for(key)) {
					fail((static_cast<std::uint64_t>(tid) << 32) | 1);
					return;
				}
				bool found2 = tree.lookup(key, value_for(key), out);
				if (found2 && out != value_for(key)) {
					fail((static_cast<std::uint64_t>(tid) << 32) | 2);
					return;
				}
			}
		}
	};

	std::vector<std::thread> threads;
	threads.reserve(kThreads);
	for (int i = 0; i < kThreads; ++i) {
		threads.emplace_back(worker, i);
	}
	for (auto& t : threads) {
		t.join();
	}

	if (!ok.load(std::memory_order_relaxed)) {
		std::cerr << "high_conflict churn failed, tag=" << first_fail_tag.load(std::memory_order_relaxed) << std::endl;
		return false;
	}

	// Snapshot verification (no concurrent writers now):
	// - scan sorted, unique keys, correct values
	// - size matches scan
	// - lookup result matches membership in scan
	std::vector<std::pair<std::uint64_t, std::uint64_t>> res;
	tree.scan(0, kKeySpace - 1, true, true, 0, res);
	ASSERT_EQ(res.size(), tree.size());

	std::vector<std::uint8_t> present(static_cast<std::size_t>(kKeySpace), 0);
	std::uint64_t last_key = 0;
	bool first = true;
	for (const auto& kv : res) {
		const std::uint64_t key = kv.first;
		const std::uint64_t val = kv.second;
		ASSERT_TRUE(key < kKeySpace);
		ASSERT_EQ(val, value_for(key));
		if (!first) {
			ASSERT_TRUE(last_key < key);
		}
		first = false;
		last_key = key;
		ASSERT_TRUE(present[static_cast<std::size_t>(key)] == 0);
		present[static_cast<std::size_t>(key)] = 1;
	}

	for (std::uint64_t key = 0; key < kKeySpace; ++key) {
		std::uint64_t out = 0;
		bool found = tree.lookup(key, out);
		if (found) {
			ASSERT_TRUE(present[static_cast<std::size_t>(key)] != 0);
			ASSERT_EQ(out, value_for(key));
		} else {
			ASSERT_TRUE(present[static_cast<std::size_t>(key)] == 0);
		}
	}

	// Phase 2: deterministically verify that high-conflict concurrent deletes converge.
	// Fill all keys, then many threads repeatedly sweep removes; final must be empty.
	for (std::uint64_t key = 0; key < kKeySpace; ++key) {
		(void)tree.insert(key, value_for(key));
	}
	ASSERT_EQ(tree.size(), static_cast<std::size_t>(kKeySpace));

	constexpr int kDeleters = 8;
	constexpr int kPasses = 40; // multiple passes to tolerate retries/conflicts
	std::barrier del_barrier(kDeleters);
	ok.store(true, std::memory_order_relaxed);
	first_fail_tag.store(0, std::memory_order_relaxed);

	auto deleter = [&](int tid) {
		del_barrier.arrive_and_wait();
		for (int pass = 0; pass < kPasses; ++pass) {
			for (std::uint64_t key = 0; key < kKeySpace; ++key) {
				(void)tree.remove(key);
			}
		}
	};

	threads.clear();
	threads.reserve(kDeleters);
	for (int i = 0; i < kDeleters; ++i) {
		threads.emplace_back(deleter, i);
	}
	for (auto& t : threads) {
		t.join();
	}

	ASSERT_EQ(tree.size(), 0ULL);
	res.clear();
	tree.scan(0, kKeySpace - 1, true, true, 0, res);
	ASSERT_EQ(res.size(), 0ULL);
	return true;
}

static bool test_concurrent_extreme_conflict_profile() {
	Tree tree(/*isUnique=*/true);

	// Defaults are intentionally aggressive; override via env vars if needed.
	// Examples:
	//   TIGON_BTREE_EXT_THREADS=32 TIGON_BTREE_EXT_KEYS=32 TIGON_BTREE_EXT_OPS=200000 ctest -R btree_olc_test
	//   TIGON_BTREE_EXT_THREADS=16 TIGON_BTREE_EXT_KEYS=64 TIGON_BTREE_EXT_OPS=40000  ctest -R btree_olc_test
	const int kThreads = std::max(1, env_i32("TIGON_BTREE_EXT_THREADS", 32));
	const std::uint64_t kKeySpace = std::max<std::uint64_t>(1, env_u64("TIGON_BTREE_EXT_KEYS", 32));
	const std::uint64_t kOpsPerThread = std::max<std::uint64_t>(1, env_u64("TIGON_BTREE_EXT_OPS", 60000));
	const int kDeletePasses = std::max(1, env_i32("TIGON_BTREE_EXT_DELETE_PASSES", 80));
	const bool do_updates = env_u64("TIGON_BTREE_EXT_ENABLE_UPDATES", 1) != 0;

	std::barrier start_barrier(kThreads);
	std::atomic<bool> ok{true};
	std::atomic<std::uint64_t> first_fail_tag{0};

	auto fail = [&](std::uint64_t tag) {
		ok.store(false, std::memory_order_relaxed);
		std::uint64_t expected = 0;
		(void)first_fail_tag.compare_exchange_strong(expected, tag, std::memory_order_relaxed);
	};

	auto worker = [&](int tid) {
		XorShift64 rng(0xA5A5A5A5ULL ^ (static_cast<std::uint64_t>(tid) * 0xD1B54A32D192ED03ULL));
		start_barrier.arrive_and_wait();

		std::uint64_t out = 0;
		for (std::uint64_t i = 0; i < kOpsPerThread; ++i) {
			if (!ok.load(std::memory_order_relaxed)) {
				return;
			}
			const std::uint64_t key = rng.uniform(kKeySpace);
			const std::uint64_t dice = rng.next();

			// Heavily write-biased mix to maximize contention.
			const std::uint64_t bucket = dice % 100;
			if (bucket < 45) {
				(void)tree.insert(key, value_for(key));
			} else if (bucket < 90) {
				(void)tree.remove(key);
			} else if (bucket < 98) {
				bool found = tree.lookup(key, out);
				if (found && out != value_for(key)) {
					fail((static_cast<std::uint64_t>(tid) << 32) | 1);
					return;
				}
				bool found2 = tree.lookup(key, value_for(key), out);
				if (found2 && out != value_for(key)) {
					fail((static_cast<std::uint64_t>(tid) << 32) | 2);
					return;
				}
			} else {
				// Exercise write-lock lookup path occasionally.
				if (do_updates) {
					bool updated = tree.lookupForUpdate(key, [&](const std::uint64_t& k, std::uint64_t& v) {
						(void)k;
						// If key exists, its value must be the canonical one.
						if (v != value_for(key)) {
							fail((static_cast<std::uint64_t>(tid) << 32) | 3);
							return;
						}
						// Keep value unchanged to make reads checkable.
						v = value_for(key);
					});
					(void)updated;
				}
			}
		}
	};

	std::vector<std::thread> threads;
	threads.reserve(static_cast<std::size_t>(kThreads));
	for (int i = 0; i < kThreads; ++i) {
		threads.emplace_back(worker, i);
	}
	for (auto& t : threads) {
		t.join();
	}

	if (!ok.load(std::memory_order_relaxed)) {
		std::cerr << "extreme_conflict failed, tag=" << first_fail_tag.load(std::memory_order_relaxed) << std::endl;
		return false;
	}

	// Snapshot invariants.
	std::vector<std::pair<std::uint64_t, std::uint64_t>> res;
	tree.scan(0, kKeySpace - 1, true, true, 0, res);
	ASSERT_EQ(res.size(), tree.size());
	std::vector<std::uint8_t> present(static_cast<std::size_t>(kKeySpace), 0);
	std::uint64_t last_key = 0;
	bool first = true;
	for (const auto& kv : res) {
		const std::uint64_t key = kv.first;
		const std::uint64_t val = kv.second;
		ASSERT_TRUE(key < kKeySpace);
		ASSERT_EQ(val, value_for(key));
		if (!first) {
			ASSERT_TRUE(last_key < key);
		}
		first = false;
		last_key = key;
		ASSERT_TRUE(present[static_cast<std::size_t>(key)] == 0);
		present[static_cast<std::size_t>(key)] = 1;
	}
	for (std::uint64_t key = 0; key < kKeySpace; ++key) {
		std::uint64_t out = 0;
		bool found = tree.lookup(key, out);
		if (found) {
			ASSERT_TRUE(present[static_cast<std::size_t>(key)] != 0);
			ASSERT_EQ(out, value_for(key));
		} else {
			ASSERT_TRUE(present[static_cast<std::size_t>(key)] == 0);
		}
	}

	// Convergence phase: fill all keys then high-conflict delete sweeps.
	for (std::uint64_t key = 0; key < kKeySpace; ++key) {
		(void)tree.insert(key, value_for(key));
	}
	ASSERT_EQ(tree.size(), static_cast<std::size_t>(kKeySpace));

	const int kDeleters = std::max(1, env_i32("TIGON_BTREE_EXT_DELETE_THREADS", kThreads));
	std::barrier del_barrier(kDeleters);
	threads.clear();
	threads.reserve(static_cast<std::size_t>(kDeleters));

	auto deleter = [&](int /*tid*/) {
		del_barrier.arrive_and_wait();
		for (int pass = 0; pass < kDeletePasses; ++pass) {
			for (std::uint64_t key = 0; key < kKeySpace; ++key) {
				(void)tree.remove(key);
			}
		}
	};
	for (int i = 0; i < kDeleters; ++i) {
		threads.emplace_back(deleter, i);
	}
	for (auto& t : threads) {
		t.join();
	}

	ASSERT_EQ(tree.size(), 0ULL);
	res.clear();
	tree.scan(0, kKeySpace - 1, true, true, 0, res);
	ASSERT_EQ(res.size(), 0ULL);
	return true;
}

static bool run_one(const char* name, bool (*fn)()) {
	if (!fn()) {
		std::cerr << "[FAIL] " << name << std::endl;
		return false;
	}
	std::cout << "[ OK ] " << name << std::endl;
	return true;
}

} // namespace star::test

int main() {
	using namespace star::test;
	bool ok = true;
	ok = run_one("remove_basic", test_remove_basic) && ok;
	ok = run_one("remove_with_value_predicate", test_remove_with_value_predicate) && ok;
	ok = run_one("remove_and_process_adjacent_tuples_semantics", test_remove_and_process_adjacent_tuples_semantics) && ok;
	ok = run_one("concurrent_insert_remove_lookup_disjoint_writers", test_concurrent_insert_remove_lookup_disjoint_writers) && ok;
	ok = run_one("concurrent_adjacent_remove_under_readers", test_concurrent_adjacent_remove_under_readers) && ok;
	ok = run_one("concurrent_high_conflict_stress", test_concurrent_high_conflict_stress) && ok;
	ok = run_one("concurrent_extreme_conflict_profile", test_concurrent_extreme_conflict_profile) && ok;
	return ok ? 0 : 1;
}

