#include "check.hpp"

int main() {
    int before = 0;
    for (const auto& c : check::registry()) {
        before = check::failures();
        c.fn();
        std::cout << (check::failures() == before ? "[ OK ] " : "[FAIL] ") << c.name << '\n';
    }
    std::cout << check::registry().size() << " tests, " << check::failures() << " failed checks\n";
    return check::failures() == 0 ? 0 : 1;
}
