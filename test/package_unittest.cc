/*
  Copyright (c) 2022 Sogou, Inc.

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

#include <string.h>
#include <sys/uio.h>
#include <gtest/gtest.h>
#include "workflow/ProtocolMessage.h"
#include "workflow/PackageWrapper.h"

/*
 * TestMessage: a minimal ProtocolMessage whose append() succeeds after
 * accumulating exactly `total` bytes.  encode() writes the stored data
 * into a single iovec.
 *
 * renew() is overridden to increment a counter instead of touching
 * kernel internals (CommConnEntry is not available in unit tests).
 */
class TestMessage : public protocol::ProtocolMessage
{
public:
	explicit TestMessage(size_t total) : total_(total), received_(0),
										 renew_count_(0) {}

	size_t received() const { return received_; }
	int renew_count() const { return renew_count_; }

	/* Public wrappers so tests can call protected methods. */
	int do_append(const void *buf, size_t *size) { return this->append(buf, size); }
	int do_encode(struct iovec vectors[], int max) { return this->encode(vectors, max); }
	void do_renew() { this->renew(); }

protected:
	virtual int append(const void *buf, size_t *size)
	{
		if (total_ == 0)
			return -1;

		size_t need = total_ - received_;
		size_t used = *size < need ? *size : need;
		memcpy(data_ + received_, buf, used);
		received_ += used;
		*size = used;
		return received_ >= total_ ? 1 : 0;
	}

	virtual int encode(struct iovec vectors[], int max)
	{
		if (max < 1 || received_ == 0)
			return 0;

		vectors[0].iov_base = data_;
		vectors[0].iov_len = received_;
		return 1;
	}

	virtual void renew()
	{
		renew_count_++;
	}

private:
	size_t total_;
	size_t received_;
	int renew_count_;
	char data_[4096];
};

/*
 * TestPackageWrapper: extends PackageWrapper with a configurable sequence
 * of messages returned by next(), and public accessors for protected methods.
 */
class TestPackageWrapper : public protocol::PackageWrapper
{
public:
	TestPackageWrapper(TestMessage *first, TestMessage **chain, int count)
		: protocol::PackageWrapper(first),
		  chain_(chain), chain_count_(count), chain_idx_(0),
		  renew_count_(0)
	{
	}

	int renew_count() const { return renew_count_; }

	/* Public wrappers for protected methods. */
	int do_append(const void *buf, size_t *size) { return this->append(buf, size); }
	int do_encode(struct iovec vectors[], int max) { return this->encode(vectors, max); }

protected:
	virtual void renew()
	{
		renew_count_++;
	}

private:
	virtual protocol::ProtocolMessage *next(protocol::ProtocolMessage *msg)
	{
		if (chain_idx_ < chain_count_)
			return chain_[chain_idx_++];
		return NULL;
	}

	TestMessage **chain_;
	int chain_count_;
	int chain_idx_;
	int renew_count_;
};

/* ------------------------------------------------------------------ */
/* PackageWrapper::append tests                                        */
/* ------------------------------------------------------------------ */

/*
 * Single message: inner append returns 1 (complete), next() returns NULL
 * => PackageWrapper::append should return positive (done).
 */
TEST(package_unittest, append_single_message_complete)
{
	TestMessage msg(4);
	TestPackageWrapper pw(&msg, NULL, 0);

	const char data[] = "ABCD";
	size_t sz = 4;
	int ret = pw.do_append(data, &sz);
	EXPECT_GT(ret, 0);
	EXPECT_EQ(sz, 4u);
	EXPECT_EQ(pw.renew_count(), 0);
}

/*
 * Single message, partial data: inner append returns 0 (need more data)
 * => PackageWrapper::append should return 0.
 */
TEST(package_unittest, append_single_message_partial)
{
	TestMessage msg(8);
	TestPackageWrapper pw(&msg, NULL, 0);

	const char data[] = "AB";
	size_t sz = 2;
	int ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 0);
}

/*
 * Inner append returns error (-1): PackageWrapper should propagate it.
 */
TEST(package_unittest, append_inner_error)
{
	TestMessage msg(0);
	TestPackageWrapper pw(&msg, NULL, 0);

	const char data[] = "X";
	size_t sz = 1;
	int ret = pw.do_append(data, &sz);
	EXPECT_LT(ret, 0);
	EXPECT_EQ(pw.renew_count(), 0);
}

/*
 * Two messages: after the first completes, next() returns a second.
 * PackageWrapper::append should return 0 (not yet done) and call renew().
 */
TEST(package_unittest, append_chain_renew_called)
{
	TestMessage first(2);
	TestMessage second(3);
	TestMessage *chain[] = { &second };
	TestPackageWrapper pw(&first, chain, 1);

	const char data1[] = "AB";
	size_t sz = 2;
	int ret = pw.do_append(data1, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);

	const char data2[] = "CDE";
	sz = 3;
	ret = pw.do_append(data2, &sz);
	EXPECT_GT(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);
}

/*
 * Three messages in a chain: renew should be called twice (once per
 * transition to the next message).
 */
TEST(package_unittest, append_three_messages_renew_count)
{
	TestMessage first(1);
	TestMessage second(1);
	TestMessage third(1);
	TestMessage *chain[] = { &second, &third };
	TestPackageWrapper pw(&first, chain, 2);

	const char data[] = "A";
	size_t sz;

	sz = 1;
	int ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);

	sz = 1;
	ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 2);

	sz = 1;
	ret = pw.do_append(data, &sz);
	EXPECT_GT(ret, 0);
	EXPECT_EQ(pw.renew_count(), 2);
}

/*
 * Verify that partial data within a chained message still returns 0
 * and does NOT call renew until that sub-message completes.
 */
TEST(package_unittest, append_chain_partial_no_premature_renew)
{
	TestMessage first(4);
	TestMessage second(4);
	TestMessage *chain[] = { &second };
	TestPackageWrapper pw(&first, chain, 1);

	const char data[] = "AB";
	size_t sz = 2;
	int ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 0);

	sz = 2;
	ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);

	sz = 2;
	ret = pw.do_append(data, &sz);
	EXPECT_EQ(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);

	sz = 2;
	ret = pw.do_append(data, &sz);
	EXPECT_GT(ret, 0);
	EXPECT_EQ(pw.renew_count(), 1);
}

/* ------------------------------------------------------------------ */
/* PackageWrapper::encode tests                                        */
/* ------------------------------------------------------------------ */

/*
 * Single message encode: should return the iovec count from the inner
 * message's encode.
 */
TEST(package_unittest, encode_single_message)
{
	TestMessage msg(4);
	const char data[] = "ABCD";
	size_t sz = 4;
	msg.do_append(data, &sz);

	TestPackageWrapper pw(&msg, NULL, 0);

	struct iovec vecs[64];
	int cnt = pw.do_encode(vecs, 64);
	EXPECT_EQ(cnt, 1);
	EXPECT_EQ(vecs[0].iov_len, 4u);
	EXPECT_EQ(memcmp(vecs[0].iov_base, "ABCD", 4), 0);
}

/*
 * Multi-message encode: should concatenate iovecs from each sub-message.
 */
TEST(package_unittest, encode_multi_message)
{
	TestMessage first(2);
	TestMessage second(3);

	const char d1[] = "AB";
	size_t sz = 2;
	first.do_append(d1, &sz);
	const char d2[] = "CDE";
	sz = 3;
	second.do_append(d2, &sz);

	TestMessage *chain[] = { &second };
	TestPackageWrapper pw(&first, chain, 1);

	struct iovec vecs[64];
	int cnt = pw.do_encode(vecs, 64);
	EXPECT_EQ(cnt, 2);
	EXPECT_EQ(vecs[0].iov_len, 2u);
	EXPECT_EQ(memcmp(vecs[0].iov_base, "AB", 2), 0);
	EXPECT_EQ(vecs[1].iov_len, 3u);
	EXPECT_EQ(memcmp(vecs[1].iov_base, "CDE", 3), 0);
}

/*
 * DelegatingMessage: a ProtocolMessage that does NOT override renew().
 * This lets ProtocolMessage::renew() run, which checks the wrapper
 * pointer and delegates accordingly.
 */
class DelegatingMessage : public protocol::ProtocolMessage
{
public:
	explicit DelegatingMessage(size_t total) : total_(total), received_(0) {}

	int do_append(const void *buf, size_t *size) { return this->append(buf, size); }
	void do_renew() { this->renew(); }

protected:
	virtual int append(const void *buf, size_t *size)
	{
		if (total_ == 0)
			return -1;

		size_t need = total_ - received_;
		size_t used = *size < need ? *size : need;
		received_ += used;
		*size = used;
		return received_ >= total_ ? 1 : 0;
	}

	/* renew() is intentionally NOT overridden here. */

private:
	size_t total_;
	size_t received_;
};

/*
 * DelegatingPackageWrapper: wraps a DelegatingMessage. Overrides renew()
 * so we can count how many times the wrapper's renew is invoked.
 */
class DelegatingPackageWrapper : public protocol::PackageWrapper
{
public:
	DelegatingPackageWrapper(DelegatingMessage *first)
		: protocol::PackageWrapper(first), renew_count_(0)
	{
	}

	int renew_count() const { return renew_count_; }

protected:
	virtual void renew()
	{
		renew_count_++;
	}

private:
	virtual protocol::ProtocolMessage *next(protocol::ProtocolMessage *msg)
	{
		return NULL;
	}

	int renew_count_;
};

/* ------------------------------------------------------------------ */
/* ProtocolMessage::renew delegation tests                             */
/* ------------------------------------------------------------------ */

/*
 * When a ProtocolMessage overrides renew() (like TestMessage), calling
 * renew() invokes the override directly.
 */
TEST(package_unittest, renew_overridden_message)
{
	TestMessage msg(4);
	EXPECT_EQ(msg.renew_count(), 0);
	msg.do_renew();
	EXPECT_EQ(msg.renew_count(), 1);
	msg.do_renew();
	EXPECT_EQ(msg.renew_count(), 2);
}

/*
 * When a ProtocolMessage does NOT override renew() and is wrapped by a
 * ProtocolWrapper, calling renew() on the inner message should delegate
 * to the wrapper's renew() via ProtocolMessage::renew().
 */
TEST(package_unittest, renew_wrapped_delegates_to_wrapper)
{
	DelegatingMessage inner(4);
	DelegatingPackageWrapper pw(&inner);

	/* inner.renew() -> ProtocolMessage::renew() -> wrapper->renew() */
	inner.do_renew();
	EXPECT_EQ(pw.renew_count(), 1);
	inner.do_renew();
	EXPECT_EQ(pw.renew_count(), 2);
}

/* ------------------------------------------------------------------ */
/* Behavioral equivalence: old vs new PackageWrapper::append()         */
/* ------------------------------------------------------------------ */

/*
 * Verify the refactored append returns the same values the old code
 * would have returned.
 *
 * Old logic:
 *   ret = inner->append(buf, size);
 *   if (ret <= 0) return ret;
 *   this->msg = this->next(this->msg);
 *   return !this->msg;
 *
 * New logic:
 *   ret = inner->append(buf, size);
 *   if (ret > 0) {
 *       this->msg = this->next(this->msg);
 *       if (this->msg) { this->renew(); ret = 0; }
 *   }
 *   return ret;
 */
TEST(package_unittest, append_equivalence_error)
{
	TestMessage msg(0);
	TestPackageWrapper pw(&msg, NULL, 0);
	const char d[] = "X";
	size_t sz = 1;
	EXPECT_EQ(pw.do_append(d, &sz), -1);
}

TEST(package_unittest, append_equivalence_more_data)
{
	TestMessage msg(10);
	TestPackageWrapper pw(&msg, NULL, 0);
	const char d[] = "ABC";
	size_t sz = 3;
	EXPECT_EQ(pw.do_append(d, &sz), 0);
}

TEST(package_unittest, append_equivalence_done_no_next)
{
	TestMessage msg(2);
	TestPackageWrapper pw(&msg, NULL, 0);
	const char d[] = "AB";
	size_t sz = 2;
	int ret = pw.do_append(d, &sz);
	EXPECT_GT(ret, 0);
}

TEST(package_unittest, append_equivalence_done_has_next)
{
	TestMessage first(2);
	TestMessage second(2);
	TestMessage *chain[] = { &second };
	TestPackageWrapper pw(&first, chain, 1);
	const char d[] = "AB";
	size_t sz = 2;
	int ret = pw.do_append(d, &sz);
	EXPECT_EQ(ret, 0);
}
