// Weather update client: SUB socket filtering on a zip code (zguide wuclient).
#include <iostream>
#include <sstream>
#include <string>

#include "mq/mq.hpp"

int main(int argc, char** argv) {
    const std::string filter = argc > 1 ? argv[1] : "10001 ";
    const std::string endpoint = argc > 2 ? argv[2] : "tcp://localhost:5556";
    mq::context ctx;
    mq::socket sub(ctx, mq::socket_type::sub);
    sub.connect(endpoint);
    sub.set(mq::opt::subscribe, filter);

    constexpr int updates = 100;
    long total_temp = 0;
    for (int i = 0; i < updates; ++i) {
        auto m = sub.recv();
        if (!m) return 1;
        std::istringstream is(m->to_string());
        int zipcode, temperature, relhumidity;
        is >> zipcode >> temperature >> relhumidity;
        total_temp += temperature;
    }
    std::cout << "Average temperature for zipcode '" << filter << "' was "
              << static_cast<double>(total_temp) / updates << "F\n";
}
