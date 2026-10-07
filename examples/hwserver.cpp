// Hello World server: REP socket bound to tcp://*:5555 (compatible with the
// zguide's hwclient, including libzmq ones).
#include <chrono>
#include <iostream>
#include <thread>

#include "mq/mq.hpp"

int main() {
    mq::context ctx;
    mq::socket rep(ctx, mq::socket_type::rep);
    rep.bind("tcp://*:5555");
    std::cout << "hwserver listening on " << rep.get(mq::opt::last_endpoint) << "\n";
    for (;;) {
        auto req = rep.recv();
        if (!req) {
            std::cerr << "recv: " << req.error().message() << "\n";
            return 1;
        }
        std::cout << "Received " << req->to_string_view() << "\n";
        std::this_thread::sleep_for(std::chrono::milliseconds(100)); // "work"
        if (!rep.send("World")) return 1;
    }
}
