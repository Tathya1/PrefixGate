// Thin POSIX socket helpers.
#pragma once

#include <netinet/in.h>
#include <sys/socket.h>

#include <cstdint>
#include <string>

namespace pg::net {

struct Endpoint {
    sockaddr_storage addr{};
    socklen_t len = 0;
};

// "host:port" -> host, port. Returns false on bad input.
bool split_host_port(const std::string& s, std::string& host, uint16_t& port);

// Resolve host:port (IPv4/IPv6) once, at startup.
bool resolve(const std::string& host, uint16_t port, Endpoint& out, std::string& err);

// Non-blocking listening socket with SO_REUSEADDR. Returns fd or -1.
int listen_tcp(const std::string& host, uint16_t port, std::string& err);

// Start a non-blocking connect. Returns fd (connect may still be in progress) or -1.
int connect_nonblocking(const Endpoint& ep, bool& in_progress, std::string& err);

void set_nodelay(int fd);

std::string peer_ip(int fd);

}  // namespace pg::net
