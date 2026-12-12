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
                 "usage: prefixgate --upstream HOST:PORT [--upstream HOST:PORT ...]\n"
                 "                  [--listen HOST:PORT] [--policy round_robin|least_inflight]\n"
                 "                  [--connect-timeout-ms N] [--upstream-idle-timeout-ms N] [--quiet]\n");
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
            cfg.policy = need("--policy");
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
