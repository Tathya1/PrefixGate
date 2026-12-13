#include <algorithm>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

#include "gateway.hpp"
#include "net.hpp"

namespace {

pg::Gateway* g_gateway = nullptr;

void on_signal(int) {
    if (g_gateway) g_gateway->stop();
}

void usage() {
    std::fprintf(stderr,
                 "usage: prefixgate --upstream HOST:PORT [--upstream HOST:PORT ...] [options]\n"
                 "  --listen HOST:PORT              (default 127.0.0.1:8080)\n"
                 "  --policy NAME                   round_robin | least_inflight | p2c | cache_aware\n"
                 "  cache_aware tuning (defaults follow SGLang's router):\n"
                 "    --block-chars N               prompt chars per cache block (64)\n"
                 "    --cache-capacity-blocks N     blocks remembered per upstream (65536)\n"
                 "    --cache-threshold F           min matched fraction to follow the cache (0.5)\n"
                 "    --balance-abs N               imbalance if max-min in-flight > N ... (32)\n"
                 "    --balance-rel F               ... and max > F * min (1.0001)\n"
                 "  --connect-timeout-ms N  --upstream-idle-timeout-ms N  --keepalive-timeout-ms N\n"
                 "  --tenants FILE                  per-tenant rate/concurrency/token limits (JSON)\n"
                 "  --wal FILE                      write-ahead log: token ledger and idempotent results survive\n"
                 "                                  restarts and crashes (group commit, one fdatasync per batch)\n"
                 "  --wal-no-fsync                  write the log without fdatasync (benchmarks only)\n"
                 "  --wal-compact-bytes N           compact the log past N bytes (64 MiB)\n"
                 "  --debug-wal-delay-ms N          fault injection: stall N ms before each WAL write (tests)\n"
                 "  --idempotency-ttl-s N (86400)  --idempotency-max-keys N (100000)  --idempotency-max-body N (1 MiB)\n"
                 "  --max-attempts N                tries per request on different upstreams (2); after the\n"
                 "                                  request was sent, only with Idempotency-Key or GET/HEAD\n"
                 "  health: --health-path P (/health)  --health-interval-ms N (5000, 0 = off)\n"
                 "          --health-timeout-ms N (1000)  --unhealthy-threshold N (2)  --healthy-threshold N (2)\n"
                 "          --eject-after N (3, 0 = off)  --ejection-base-ms N (5000)  --ejection-max-ms N (60000)\n"
                 "  --no-inject-usage               don't add stream_options.include_usage upstream\n"
                 "  --seed N                        RNG seed for p2c\n"
                 "  --quiet                         no access log\n");
}

}  // namespace

int main(int argc, char** argv) {
    pg::Config cfg;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto need = [&](const char* flag) -> std::string {
            if (i + 1 >= argc) {
                std::fprintf(stderr, "missing value for %s\n", flag);
                std::exit(2);
            }
            return argv[++i];
        };
        if (a == "--upstream") {
            cfg.upstreams.push_back(need("--upstream"));
        } else if (a == "--listen") {
            if (!pg::net::split_host_port(need("--listen"), cfg.listen_host, cfg.listen_port)) {
                std::fprintf(stderr, "bad --listen value\n");
                return 2;
            }
        } else if (a == "--policy") {
            cfg.policy.name = need("--policy");
        } else if (a == "--block-chars") {
            cfg.policy.cache.block_chars = std::strtoull(need("--block-chars").c_str(), nullptr, 10);
        } else if (a == "--cache-capacity-blocks") {
            cfg.policy.cache.capacity_blocks = std::strtoull(need("--cache-capacity-blocks").c_str(), nullptr, 10);
        } else if (a == "--cache-threshold") {
            cfg.policy.cache.cache_threshold = std::strtod(need("--cache-threshold").c_str(), nullptr);
        } else if (a == "--balance-abs") {
            cfg.policy.cache.balance_abs_threshold =
                static_cast<uint32_t>(std::strtoul(need("--balance-abs").c_str(), nullptr, 10));
        } else if (a == "--balance-rel") {
            cfg.policy.cache.balance_rel_threshold = std::strtod(need("--balance-rel").c_str(), nullptr);
        } else if (a == "--wal") {
            cfg.wal_path = need("--wal");
        } else if (a == "--debug-wal-delay-ms") {
            cfg.debug_wal_delay_ms = std::atoi(need("--debug-wal-delay-ms").c_str());
        } else if (a == "--wal-no-fsync") {
            cfg.wal_fsync = false;
        } else if (a == "--wal-compact-bytes") {
            cfg.wal_compact_bytes = std::strtoull(need("--wal-compact-bytes").c_str(), nullptr, 10);
        } else if (a == "--idempotency-ttl-s") {
            cfg.idempotency.ttl_s = std::atof(need("--idempotency-ttl-s").c_str());
        } else if (a == "--idempotency-max-keys") {
            cfg.idempotency.max_keys = std::strtoull(need("--idempotency-max-keys").c_str(), nullptr, 10);
        } else if (a == "--idempotency-max-body") {
            cfg.idempotency.max_body = std::strtoull(need("--idempotency-max-body").c_str(), nullptr, 10);
        } else if (a == "--max-attempts") {
            cfg.max_attempts = std::max(1, std::atoi(need("--max-attempts").c_str()));
        } else if (a == "--health-path") {
            cfg.health_path = need("--health-path");
        } else if (a == "--health-interval-ms") {
            cfg.health.interval_s = std::atof(need("--health-interval-ms").c_str()) / 1000.0;
        } else if (a == "--health-timeout-ms") {
            cfg.health.timeout_s = std::atof(need("--health-timeout-ms").c_str()) / 1000.0;
        } else if (a == "--unhealthy-threshold") {
            cfg.health.unhealthy_threshold = static_cast<uint32_t>(std::atoi(need("--unhealthy-threshold").c_str()));
        } else if (a == "--healthy-threshold") {
            cfg.health.healthy_threshold = static_cast<uint32_t>(std::atoi(need("--healthy-threshold").c_str()));
        } else if (a == "--eject-after") {
            cfg.health.eject_after = static_cast<uint32_t>(std::atoi(need("--eject-after").c_str()));
        } else if (a == "--ejection-base-ms") {
            cfg.health.base_ejection_s = std::atof(need("--ejection-base-ms").c_str()) / 1000.0;
        } else if (a == "--ejection-max-ms") {
            cfg.health.max_ejection_s = std::atof(need("--ejection-max-ms").c_str()) / 1000.0;
        } else if (a == "--tenants") {
            cfg.tenants_path = need("--tenants");
        } else if (a == "--no-inject-usage") {
            cfg.inject_stream_usage = false;
        } else if (a == "--seed") {
            cfg.policy.seed = std::strtoull(need("--seed").c_str(), nullptr, 10);
        } else if (a == "--keepalive-timeout-ms") {
            cfg.keepalive_timeout_ms = std::atoi(need("--keepalive-timeout-ms").c_str());
        } else if (a == "--connect-timeout-ms") {
            cfg.connect_timeout_ms = std::atoi(need("--connect-timeout-ms").c_str());
        } else if (a == "--upstream-idle-timeout-ms") {
            cfg.upstream_idle_timeout_ms = std::atoi(need("--upstream-idle-timeout-ms").c_str());
        } else if (a == "--quiet") {
            cfg.access_log = false;
        } else if (a == "-h" || a == "--help") {
            usage();
            return 0;
        } else {
            std::fprintf(stderr, "unknown argument: %s\n", a.c_str());
            usage();
            return 2;
        }
    }

    if (cfg.policy.cache.block_chars == 0) {
        std::fprintf(stderr, "--block-chars must be > 0\n");
        return 2;
    }
    pg::Gateway gw(cfg);
    std::string err;
    if (!gw.init(err)) {
        std::fprintf(stderr, "prefixgate: %s\n", err.c_str());
        usage();
        return 1;
    }
    g_gateway = &gw;
    std::signal(SIGPIPE, SIG_IGN);
    struct sigaction sa {};
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, nullptr);
    sigaction(SIGTERM, &sa, nullptr);
    return gw.run();
}
