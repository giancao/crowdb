// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#include "allocation_account_test_support.h"
#include "btree/allocation_reservation.h"
#include "stdexec_adapter.h"

#include <atomic>

namespace crowdb::tree::detail
{
namespace
{
using namespace test_allocation_account;

// What a budget waiter finds when a release on the account wakes it. A
// transfer of the account waits for every access to end, so the waiter's
// completion must run after the access that woke it, with the account open.
struct Woken
{
    const AllocationAccount *account;
    std::atomic<size_t>      values{0};
    std::atomic<uint64_t>    accesses{UINT64_MAX};
    std::atomic<bool>        closed{true};
};

struct WokenReceiver
{
    using receiver_concept = stdexec::receiver_tag;
    Woken *woken;

    void set_value() const noexcept
    {
        woken->accesses.store(AllocationAccountTestAccess::accesses(*woken->account));
        woken->closed.store(AllocationAccountTestAccess::closed(*woken->account));
        woken->values.fetch_add(1);
    }

    static void set_error(const Status &status) noexcept
    {
        ADD_FAILURE() << status.to_string();
    }

    static void set_stopped() noexcept
    {
        ADD_FAILURE() << "budget wait stopped";
    }
};

void expect_woken_outside(const Woken &woken)
{
    ASSERT_EQ(woken.values.load(), 1U);
    EXPECT_EQ(woken.accesses.load(), 0U);
    EXPECT_FALSE(woken.closed.load());
}

TEST(AllocationAccountWakeup, ReleaseWakesBudgetWaitersAfterItsAccessEnded)
{
    TestAccounts test;
    // The Tree's routing limit is full, so a request waits for a release.
    const auto fill = 8192 - test.base;
    ASSERT_TRUE(test.budget->claim(fill));
    ResourceBudget::Request request(test.old, BudgetClass::kRouting, 1);
    Woken                   woken{.account = test.budget.get()};
    auto                    operation = stdexec::connect(request.sender(), WokenReceiver{.woken = &woken});
    stdexec::start(operation);
    ASSERT_EQ(woken.values.load(), 0U);

    test.budget->release(fill);
    expect_woken_outside(woken);
    request.take_credit().reset();
    test.expect_only_control(test.old);
    test.finish();
}

TEST(AllocationAccountWakeup, TransferWakesTheOldAccountsWaitersAfterTheAccountReopened)
{
    TestAccounts test;
    const auto   fill = 8192 - test.base;
    ASSERT_TRUE(test.budget->claim(fill));
    ResourceBudget::Request request(test.old, BudgetClass::kRouting, 1);
    Woken                   woken{.account = test.budget.get()};
    auto                    operation = stdexec::connect(request.sender(), WokenReceiver{.woken = &woken});
    stdexec::start(operation);
    ASSERT_EQ(woken.values.load(), 0U);

    // Everything the account holds moves to the next Tree and frees the old one.
    ASSERT_TRUE(test.budget->rebind(test.next).ok());
    expect_woken_outside(woken);
    request.take_credit().reset();
    test.budget->release(fill);
    test.expect_only_control(test.next);
    test.finish();
}

TEST(AllocationAccountWakeup, MovingBytesBetweenAnAccountAndAReservationWakesWaitersAfterTheAccess)
{
    TestAccounts test;
    auto         reserved = ResourceBudget::try_reserve(test.next, BudgetClass::kRouting, 8000);
    ASSERT_TRUE(reserved);
    if (!reserved) {
        return;
    }
    auto reservation = AllocationReservation::create(std::move(*reserved));
    {
        // The next Tree has 8000 of 8192 reserved: a request for 500 waits
        // until the account adopts part of the reservation.
        ResourceBudget::Request request(test.next, BudgetClass::kRouting, 500);
        Woken                   woken{.account = test.budget.get()};
        auto                    operation = stdexec::connect(request.sender(), WokenReceiver{.woken = &woken});
        stdexec::start(operation);
        ASSERT_EQ(woken.values.load(), 0U);
        ASSERT_TRUE(test.budget->claim_from(*reservation, 4000));
        expect_woken_outside(woken);
        request.take_credit().reset();
    }
    {
        // The old Tree is full with the adopted bytes: a request waits until
        // the account gives them back to the reservation.
        const auto fill = 8192 - test.base - 4000;
        ASSERT_TRUE(test.budget->claim(fill));
        ResourceBudget::Request request(test.old, BudgetClass::kRouting, 1);
        Woken                   woken{.account = test.budget.get()};
        auto                    operation = stdexec::connect(request.sender(), WokenReceiver{.woken = &woken});
        stdexec::start(operation);
        ASSERT_EQ(woken.values.load(), 0U);
        test.budget->release_to(*reservation, 4000);
        expect_woken_outside(woken);
        request.take_credit().reset();
        test.budget->release(fill);
    }
    reservation->seal();
    reservation.reset();
    test.expect_only_control(test.old);
    test.finish();
}
} // namespace
} // namespace crowdb::tree::detail
