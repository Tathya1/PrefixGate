// Upstream selection policies. Milestone 1 ships round-robin and least-inflight;
// power-of-two-choices and prefix-aware (radix tree) routing arrive in milestone 2.
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

namespace pg {

struct Upstream {
    std::string name;  // "host:port" as given on the command line
    std::string host;
    uint16_t port = 0;
    bool healthy = true;

    // Live counters (single-threaded event loop, so plain integers are fine).
    uint32_t inflight = 0;
    uint64_t requests = 0;
    uint64_t failures = 0;
};

// What a policy may look at when choosing. Kept small and copy-free.
struct RouteContext {
    std::string_view method;
    std::string_view path;
    std::string_view body;  // raw JSON body (prefix routing will read the prompt from here)
};

class Policy {
public:
    virtual ~Policy() = default;
    // Returns an index into `ups`, or -1 if no healthy upstream exists.
    virtual int pick(const RouteContext& ctx, const std::vector<Upstream>& ups) = 0;
    virtual std::string_view name() const = 0;
};

class RoundRobinPolicy final : public Policy {
public:
    int pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "round_robin"; }

private:
    std::size_t next_ = 0;
};

// Picks the healthy upstream with the fewest in-flight requests; ties broken round-robin
// so equal load spreads evenly instead of always hitting upstream 0.
class LeastInflightPolicy final : public Policy {
public:
    int pick(const RouteContext& ctx, const std::vector<Upstream>& ups) override;
    std::string_view name() const override { return "least_inflight"; }

private:
    std::size_t tiebreak_ = 0;
};

std::unique_ptr<Policy> make_policy(std::string_view name);

}  // namespace pg
