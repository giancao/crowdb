// Copyright 2026-present Gian <crow.db@outlook.com>
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "common/test_stage_catalog.h"
#include "page_store/chunk/chunk_pin_release.h"

#include <algorithm>
#include <functional>
#include <map>
#include <string>
#include <vector>

namespace crowdb::tree::test_chunk
{
class TestRootCatalog : public detail::TestStageCatalog, public detail::ChunkProtectionCatalog
{
  public:
    explicit TestRootCatalog(std::shared_ptr<AllocationBudget> storage_budget)
        : storage_budget_(std::move(storage_budget))
    {
    }

    std::shared_ptr<detail::ChunkPinReleaseQueue>                       queue;
    std::map<detail::ChunkStageId /*unused*/, detail::ChunkStageRecord> records;
    std::optional<detail::ChunkCandidateStatus>                         candidate;
    std::vector<uint8_t>                                                manifest;
    std::vector<uint8_t>                                                committed_manifest;
    std::map<uint64_t, std::vector<uint8_t>>                            retained_roots;
    size_t                                                              writer_releases       = 0;
    bool                                                                fail_writer_release   = false;
    uint64_t                                                            current_generation    = 6;
    uint32_t                                                            checksum              = 0;
    uint32_t                                                            expected_checksum     = 0;
    size_t                                                              begin_calls           = 0;
    size_t                                                              prepare_calls         = 0;
    size_t                                                              commit_calls          = 0;
    size_t                                                              abort_calls           = 0;
    size_t                                                              acquire_calls         = 0;
    size_t                                                              release_calls         = 0;
    bool                                                                lose_begin            = false;
    bool                                                                lose_prepare          = false;
    bool                                                                lose_commit           = false;
    bool                                                                lose_commit_outcome   = false;
    bool                                                                fail_commit           = false;
    bool                                                                fail_query            = false;
    bool                                                                delete_before_acquire = false;
    std::function<bool(AsyncCompletion)>                                after_root_load_async;
    // Retention as a host keeps it. Retirement is a prefix that stops below
    // the lowest pin and leaves the newest `retain_newest` roots.
    size_t                                            retain_newest = 3;
    std::map<std::pair<uint64_t, uint64_t>, uint64_t> pins;
    mutable std::vector<std::string>                  retention_calls;
    // Takes the completion of an unpin and answers it later when it returns true.
    std::function<bool(AsyncCompletion)> hold_unpin;

    detail::ChunkProtectionCatalog *protection() noexcept override
    {
        return this;
    }

    std::shared_ptr<detail::ChunkPinReleaseQueue> pin_release_queue() const noexcept override
    {
        return queue;
    }

    Status check_read_owner() const override
    {
        return Status::Ok();
    }

    Status writer_quiesced(uint64_t /*unused*/, uint64_t /*unused*/) override
    {
        ++writer_releases;
        return fail_writer_release ? Status::unavailable() : Status::Ok();
    }

    [[nodiscard]] std::shared_ptr<TestRootCatalog> next_owner() const
    {
        auto next                   = std::make_shared<TestRootCatalog>(storage_budget_);
        next->queue                 = queue;
        next->records               = records;
        next->candidate             = candidate;
        next->manifest              = manifest;
        next->committed_manifest    = committed_manifest;
        next->retained_roots        = retained_roots;
        next->current_generation    = current_generation;
        next->checksum              = checksum;
        next->expected_checksum     = expected_checksum;
        next->after_root_load_async = after_root_load_async;
        next->retain_newest         = retain_newest;
        next->pins                  = pins;
        next->keep_retired          = keep_retired;
        next->retired_manifests     = retired_manifests;
        return next;
    }

    Status load_root_bytes(uint64_t /*unused*/, uint64_t /*unused*/, std::vector<uint8_t> *out) const override
    {
        *out = manifest;
        return Status::Ok();
    }

    Status load_root_owned(uint64_t /*tree*/, uint64_t generation, detail::ChunkRootBytes *out) const override
    {
        if (current_generation == 0 || committed_manifest.empty()) {
            return Status::not_found();
        }
        if (generation != 0 && generation != current_generation) {
            const auto old = retained_roots.find(generation);
            if (old == retained_roots.end()) {
                return Status::not_found();
            }
            out->assign(old->second.begin(), old->second.end());
            return Status::Ok();
        }
        out->assign(committed_manifest.begin(), committed_manifest.end());
        return Status::Ok();
    }

    void submit_load_root_owned(uint64_t tree, uint64_t generation, detail::ChunkRootBytes *out,
                                AsyncCompletion complete) const override
    {
        auto status = load_root_owned(tree, generation, out);
        if (status.ok() && after_root_load_async && after_root_load_async(complete)) {
            return;
        }
        complete.complete(std::move(status));
    }

    Status load_stage(uint64_t /*unused*/, detail::ChunkStageId id,
                      std::optional<detail::ChunkStageRecord> *out) const override
    {
        const auto found = records.find(id);
        if (found == records.end()) {
            out->reset();
        }
        else {
            *out = found->second;
        }
        return Status::Ok();
    }

    Status compare_stage(uint64_t /*unused*/, uint64_t /*unused*/,
                         const std::optional<detail::ChunkStageRecord> &expected,
                         const std::optional<detail::ChunkStageRecord> &next) override
    {
        auto status = detail::validate_stage_transition(expected, next);
        if (!status.ok()) {
            return status;
        }
        if (!next && !expected) {
            return Status::invalid_argument();
        }
        const auto                              id = next ? next->id : expected->id;
        std::optional<detail::ChunkStageRecord> current;
        (void)load_stage(19, id, &current);
        if (current == next) {
            return Status::Ok();
        }
        if (current != expected) {
            return Status::unavailable();
        }
        if (next) {
            // The mock durable catalog owns its persisted bytes independently
            // of the submitting checkpoint's eventually sealed reservation.
            detail::ChunkStageRecord persisted{.tree_id             = next->tree_id,
                                               .id                  = next->id,
                                               .revision            = next->revision,
                                               .chunk_high          = next->chunk_high,
                                               .chunk_low           = next->chunk_low,
                                               .capacity            = next->capacity,
                                               .offset              = next->offset,
                                               .manifest_generation = next->manifest_generation,
                                               .purpose             = next->purpose,
                                               .state               = next->state,
                                               .packs               = decltype(detail::ChunkStageRecord::packs)(
                                                   MetadataAllocator<detail::ChunkStagePack>(storage_budget_))};
            persisted.packs.assign(next->packs.begin(), next->packs.end());
            records.insert_or_assign(id, std::move(persisted));
        }
        else {
            records.erase(id);
        }
        return Status::Ok();
    }

    Status begin_candidate(uint64_t /*unused*/, const detail::ChunkManifestCandidate &request) override
    {
        ++begin_calls;
        if ((candidate && candidate->state != detail::ChunkCandidateState::Committed &&
             candidate->state != detail::ChunkCandidateState::Aborted) ||
            request.expected_generation != current_generation) {
            return Status::unavailable();
        }
        checksum          = 0;
        candidate         = {.id                  = request.id,
                             .generation          = request.expected_generation + 1,
                             .reference_count     = request.reference_count,
                             .prepared_references = 0,
                             .prepared_windows    = 0,
                             .released_windows    = 0,
                             .state               = request.reference_count == 0 ? detail::ChunkCandidateState::Ready
                                                                                 : detail::ChunkCandidateState::Preparing};
        expected_checksum = request.reference_checksum;
        manifest.assign(request.manifest.begin(), request.manifest.end());
        return lose_begin ? Status::unavailable() : Status::Ok();
    }

    Status load_candidate(uint64_t /*unused*/, detail::ChunkStageId id,
                          std::optional<detail::ChunkCandidateStatus> *out) const override
    {
        if (fail_query) {
            return Status::unavailable();
        }
        *out = candidate && candidate->id == id ? candidate : std::nullopt;
        return Status::Ok();
    }

    Status prepare_references(uint64_t /*unused*/, detail::ChunkStageId id, uint64_t window,
                              std::span<const detail::ChunkStageId> refs) override
    {
        ++prepare_calls;
        if (!candidate || candidate->id != id || candidate->prepared_windows != window || refs.size() > 64) {
            return Status::invalid_argument();
        }
        for (auto stage : refs) {
            const auto found = records.find(stage);
            if (found == records.end() || found->second.state != detail::ChunkStageState::Reloadable) {
                return Status::corruption();
            }
        }
        checksum = detail::chunk_reference_checksum(checksum, refs);
        ++candidate->prepared_windows;
        candidate->prepared_references += refs.size();
        if (candidate->prepared_references == candidate->reference_count) {
            if (checksum != expected_checksum) {
                return Status::corruption();
            }
            candidate->state = detail::ChunkCandidateState::Ready;
        }
        return lose_prepare ? Status::unavailable() : Status::Ok();
    }

    Status finish_candidate(uint64_t /*unused*/, detail::ChunkStageId id, uint32_t action) override
    {
        if (!candidate || candidate->id != id) {
            return Status::not_found();
        }
        if (action == CT_CHUNK_CANDIDATE_COMMIT) {
            ++commit_calls;
            if (fail_commit) {
                return Status::unavailable();
            }
            if (candidate->state != detail::ChunkCandidateState::Ready) {
                return Status::invalid_argument();
            }
            candidate->state                   = detail::ChunkCandidateState::Committed;
            retained_roots[current_generation] = committed_manifest;
            current_generation                 = candidate->generation;
            committed_manifest                 = manifest;
            if (lose_commit_outcome) {
                fail_query = true;
                return Status::unavailable("injected lost commit and query replies");
            }
            return lose_commit ? Status::unavailable() : Status::Ok();
        }
        ++abort_calls;
        if (candidate->state == detail::ChunkCandidateState::Committed) {
            return Status::unavailable();
        }
        candidate->state = detail::ChunkCandidateState::Aborted;
        return Status::Ok();
    }

    Status release_references(uint64_t /*unused*/, detail::ChunkStageId /*unused*/, uint64_t window) override
    {
        if (!candidate || candidate->state != detail::ChunkCandidateState::Aborted ||
            candidate->released_windows != window) {
            return Status::invalid_argument();
        }
        ++candidate->released_windows;
        ++release_calls;
        return Status::Ok();
    }

    Status change_pin(uint64_t /*unused*/, detail::ChunkStageId stage, detail::ChunkStageId /*unused*/,
                      bool acquire) override
    {
        if (!acquire) {
            return Status::Ok();
        }
        ++acquire_calls;
        if (delete_before_acquire) {
            records.at(stage).state = detail::ChunkStageState::Deleting;
        }
        return records.at(stage).state == detail::ChunkStageState::Reloadable ? Status::Ok() : Status::unavailable();
    }

    Status list_candidates(uint64_t /*unused*/, std::optional<detail::ChunkStageId> /*unused*/, uint32_t /*unused*/,
                           std::vector<detail::ChunkCandidateStatus> * /*unused*/) const override
    {
        return Status::not_supported();
    }

    Status prune_pins(uint64_t /*unused*/, detail::ChunkStageId /*unused*/,
                      std::optional<detail::ChunkStageId> /*unused*/, uint32_t /*unused*/,
                      detail::ChunkPinProgress * /*unused*/) override
    {
        return Status::not_supported();
    }

    // Every generation whose root is still kept, ascending.
    [[nodiscard]] std::vector<uint64_t> generations() const
    {
        std::vector<uint64_t> kept;
        for (const auto &[generation, root] : retained_roots) {
            // The first commit files the empty predecessor under zero.
            if (generation != 0) {
                kept.push_back(generation);
            }
        }
        if (current_generation != 0) {
            kept.push_back(current_generation);
        }
        return kept;
    }

    uint64_t reclaim_before(uint64_t /*tree*/, uint64_t generation) override
    {
        retention_calls.push_back("retire below " + std::to_string(generation));
        auto bound = generation;
        for (const auto &[identity, pinned] : pins) {
            bound = std::min(bound, pinned);
        }
        uint64_t retired = 0;
        for (auto oldest = retained_roots.upper_bound(0);
             oldest != retained_roots.end() && oldest->first < bound && generations().size() > retain_newest;
             oldest = retained_roots.upper_bound(0)) {
            if (keep_retired) {
                retired_manifests.insert(*oldest);
            }
            retained_roots.erase(oldest);
            ++retired;
        }
        return retired;
    }

    // A host that retires in two steps: a retired root can no longer be
    // opened, and its manifest stays until the Tree asks to forget it.
    bool                                     keep_retired = false;
    std::map<uint64_t, std::vector<uint8_t>> retired_manifests;
    std::vector<uint64_t>                    forget_requests;
    Status                                   forget_failure;

    void submit_retired_roots(uint64_t /*tree*/, uint64_t *first, uint64_t *end,
                              AsyncCompletion completion) const override
    {
        if (!keep_retired) {
            completion.complete(Status::not_supported());
            return;
        }
        // Nothing retired: an empty range at the oldest root that is kept.
        const auto kept = generations();
        *first          = kept.empty() ? 0 : kept.front();
        *end            = *first;
        if (!retired_manifests.empty()) {
            *first = retired_manifests.begin()->first;
            *end   = retired_manifests.rbegin()->first + 1;
        }
        completion.complete(Status::Ok());
    }

    void submit_load_retiring_root(uint64_t /*tree*/, uint64_t generation, detail::ChunkRootBytes *out,
                                   AsyncCompletion completion) const override
    {
        const std::vector<uint8_t> *bytes = nullptr;
        if (const auto retired = retired_manifests.find(generation); retired != retired_manifests.end()) {
            bytes = &retired->second;
        }
        else if (const auto kept = retained_roots.find(generation); generation != 0 && kept != retained_roots.end()) {
            bytes = &kept->second;
        }
        else if (generation != 0 && generation == current_generation) {
            bytes = &committed_manifest;
        }
        if (bytes == nullptr) {
            completion.complete(Status::not_found());
            return;
        }
        out->assign(bytes->begin(), bytes->end());
        completion.complete(Status::Ok());
    }

    void submit_forget_roots(uint64_t /*tree*/, uint64_t before, uint64_t *floor, AsyncCompletion completion) override
    {
        forget_requests.push_back(before);
        if (!forget_failure.ok()) {
            completion.complete(forget_failure);
            return;
        }
        const auto end = retired_manifests.empty() ? before : retired_manifests.rbegin()->first + 1;
        retired_manifests.erase(retired_manifests.begin(), retired_manifests.lower_bound(before));
        *floor = std::min(before, end);
        completion.complete(Status::Ok());
    }

    void submit_list_generations(uint64_t /*tree*/, uint64_t after, uint32_t limit, std::vector<uint64_t> *out,
                                 AsyncCompletion completion) const override
    {
        retention_calls.push_back("list after " + std::to_string(after));
        out->clear();
        for (const auto generation : generations()) {
            if (generation > after && out->size() < limit) {
                out->push_back(generation);
            }
        }
        completion.complete(Status::Ok());
    }

    Status pin_generation(uint64_t /*tree*/, uint64_t high, uint64_t low, uint64_t generation) override
    {
        retention_calls.push_back("pin " + std::to_string(generation));
        // One identity names one generation, as the host has it.
        const auto [at, inserted] = pins.try_emplace({high, low}, generation);
        return inserted || at->second == generation ? Status::Ok() : Status::invalid_argument();
    }

    Status unpin_generation(uint64_t /*tree*/, uint64_t high, uint64_t low) override
    {
        retention_calls.emplace_back("unpin");
        pins.erase({high, low});
        return Status::Ok();
    }

    void submit_unpin_generation(uint64_t tree, uint64_t high, uint64_t low, AsyncCompletion completion) override
    {
        auto status = unpin_generation(tree, high, low);
        if (hold_unpin && hold_unpin(completion)) {
            return;
        }
        completion.complete(std::move(status));
    }

  private:
    std::shared_ptr<AllocationBudget> storage_budget_;
};

} // namespace crowdb::tree::test_chunk
