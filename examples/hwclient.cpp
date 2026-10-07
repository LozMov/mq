// Hello World client: REQ socket connecting to tcp://localhost:5555.
#include <iostream>
#include <string>

#include "mq/mq.hpp"

int main(int argc, char** argv) {
    const std::string endpoint = argc > 1 ? argv[1] : "tcp://localhost:5555";
    mq::context ctx;
    mq::socket req(ctx, mq::socket_type::req);
    req.set(mq::opt::rcvtimeo, 5000);
    req.connect(endpoint);
    for (int i = 0; i < 10; ++i) {
        std::cout << "Sending Hello " << i << "...\n";
        if (!req.send("Hello")) return 1;
        auto reply = req.recv();
        if (!reply) {
            std::cerr << "no reply: " << reply.error().message() << "\n";
            return 1;
        }
        std::cout << "Received " << reply->to_string_view() << " " << i << "\n";
    }
}
