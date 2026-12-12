// A deliberately tiny test harness (no external dependency): TEST(name) registers a function,
// CHECK / CHECK_EQ record failures without aborting the test.
#pragma once

#include <functional>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace check {

struct Case {
    const char* name;
    std::function<void()> fn;
};

inline std::vector<Case>& registry() {
    static std::vector<Case> r;
    return r;
}
inline int& failures() {
    static int f = 0;
    return f;
}

struct Registrar {
    Registrar(const char* n, std::function<void()> f) { registry().push_back({n, std::move(f)}); }
};

inline void fail(const char* file, int line, const std::string& msg) {
    ++failures();
    std::cerr << "  FAIL " << file << ':' << line << ": " << msg << '\n';
}

}  // namespace check

#define PG_CAT2(a, b) a##b
#define PG_CAT(a, b) PG_CAT2(a, b)
#define TEST(name)                                                              \
    static void PG_CAT(test_, name)();                                         \
    static ::check::Registrar PG_CAT(reg_, name)(#name, PG_CAT(test_, name)); \
    static void PG_CAT(test_, name)()

#define CHECK(cond) \
    do {            \
        if (!(cond)) ::check::fail(__FILE__, __LINE__, "CHECK(" #cond ")"); \
    } while (0)

#define CHECK_EQ(a, b)                                                                    \
    do {                                                                                  \
        auto&& _va = (a);                                                                 \
        auto&& _vb = (b);                                                                 \
        if (!(_va == _vb)) {                                                              \
            std::ostringstream _os;                                                       \
            _os << "CHECK_EQ(" #a ", " #b "): " << _va << " != " << _vb;                  \
            ::check::fail(__FILE__, __LINE__, _os.str());                                 \
        }                                                                                 \
    } while (0)
