// Weather update server: PUB socket bound to tcp://*:5556 publishing
// "zipcode temperature humidity" (zguide wuserver).
#include <format>
#include <random>

#include "mq/mq.hpp"

int main() {
    mq::context ctx;
    mq::socket pub(ctx, mq::socket_type::pub);
    pub.bind("tcp://*:5556");
    std::mt19937 rng(std::random_device{}());
    std::uniform_int_distribution<int> zip(0, 99999), temp(-80, 134), rel(10, 59);
    for (;;) {
        const auto update = std::format("{:05d} {} {}", zip(rng), temp(rng), rel(rng));
        if (!pub.send(update)) return 1;
    }
}
