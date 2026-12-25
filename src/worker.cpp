#include <iostream>
#include <string>
#include <map>
#include <memory>
#include <sstream>
#include <chrono>
#include <vector>
#include <cstdint>
#include <cctype>
#include <zmq.hpp>

struct PendingForward {
    std::string identity;
    std::chrono::steady_clock::time_point sent_at;
};

const int FORWARD_TIMEOUT_MS = 2500;

std::string get_address(int id) {
    return "ipc:///tmp/worker_" + std::to_string(id) + ".ipc";
}

std::unique_ptr<zmq::socket_t> connect_child(int id, zmq::context_t& context) {
    auto socket = std::make_unique<zmq::socket_t>(context, zmq::socket_type::dealer);
    socket->set(zmq::sockopt::linger, 0);
    socket->connect(get_address(id));
    return socket;
}

void send_reply(
    zmq::socket_t& router,
    const std::string& identity,
    const std::string& message
) {
    router.send(zmq::buffer(identity), zmq::send_flags::sndmore);
    router.send(zmq::buffer(message), zmq::send_flags::none);
}

bool is_valid_key(const std::string& key) {
    if (key.empty()) {
        return false;
    }

    for (unsigned char ch : key) {
        if (!std::isalnum(ch)) {
            return false;
        }
    }

    return true;
}

void handle_request(
    zmq::socket_t& router,
    const std::string& identity,
    const std::string& message,
    std::map<int, std::unique_ptr<zmq::socket_t>>& children,
    std::map<unsigned long long, PendingForward>& pending,
    std::map<std::string, int>& dictionary,
    zmq::context_t& context
) {
    std::istringstream input(message);
    unsigned long long token;
    std::string route;
    std::string operation;

    if (!(input >> token >> route >> operation)) {
        send_reply(router, identity, "0 ERROR");
        return;
    }

    if (route != "-") {
        size_t comma = route.find(',');
        std::string child_text = (comma == std::string::npos)
            ? route
            : route.substr(0, comma);
        int child_id;

        std::istringstream child_input(child_text);
        if (!(child_input >> child_id) || children.count(child_id) == 0) {
            send_reply(router, identity, std::to_string(token) + " UNAVAILABLE");
            return;
        }

        std::string next_route = (comma == std::string::npos)
            ? "-"
            : route.substr(comma + 1);
        std::string arguments;
        std::getline(input, arguments);

        std::string forwarded = std::to_string(token) + " " +
            next_route + " " + operation + arguments;

        try {
            children[child_id]->send(zmq::buffer(forwarded), zmq::send_flags::none);
            pending[token] = {identity, std::chrono::steady_clock::now()};
        }
        catch (const zmq::error_t&) {
            send_reply(router, identity, std::to_string(token) + " UNAVAILABLE");
        }

        return;
    }

    std::string response = "ERROR";

    if (operation == "ping") {
        response = "OK";
    }
    else if (operation == "link") {
        int child_id;
        std::string extra;

        if ((input >> child_id) && !(input >> extra) && child_id >= 0) {
            children[child_id] = connect_child(child_id, context);
            response = "OK";
        }
    }
    else if (operation == "unlink") {
        int child_id;
        std::string extra;

        if ((input >> child_id) && !(input >> extra)) {
            children.erase(child_id);
            response = "OK";
        }
    }
    else if (operation == "set") {
        std::string key;
        int value;
        std::string extra;

        if ((input >> key >> value) && !(input >> extra) && is_valid_key(key)) {
            dictionary[key] = value;
            response = "OK";
        }
    }
    else if (operation == "get") {
        std::string key;
        std::string extra;

        if ((input >> key) && !(input >> extra) && is_valid_key(key)) {
            auto it = dictionary.find(key);
            if (it == dictionary.end()) {
                response = "NOT_FOUND";
            }
            else {
                response = std::to_string(it->second);
            }
        }
    }

    send_reply(router, identity, std::to_string(token) + " " + response);
}

int main(int argc, char* argv[]) {
    if (argc < 2) {
        std::cerr << "Error: ID is required" << std::endl;
        return 1;
    }

    int id;
    try {
        size_t position = 0;
        id = std::stoi(argv[1], &position);
        if (position != std::string(argv[1]).size() || id < 0) {
            std::cerr << "Error: Invalid ID" << std::endl;
            return 1;
        }
    }
    catch (...) {
        std::cerr << "Error: Invalid ID" << std::endl;
        return 1;
    }

    zmq::context_t context(1);
    zmq::socket_t router(context, zmq::socket_type::router);
    router.set(zmq::sockopt::linger, 0);

    try {
        router.bind(get_address(id));
    }
    catch (const zmq::error_t& error) {
        std::cerr << "Error: Cannot bind Worker socket: " << error.what() << std::endl;
        return 1;
    }

    std::map<std::string, int> dictionary;
    std::map<int, std::unique_ptr<zmq::socket_t>> children;
    std::map<unsigned long long, PendingForward> pending;

    while (true) {
        std::vector<int> child_ids;
        std::vector<zmq_pollitem_t> items;
        items.push_back({router.handle(), 0, ZMQ_POLLIN, 0});

        for (const auto& [child_id, socket] : children) {
            child_ids.push_back(child_id);
            items.push_back({socket->handle(), 0, ZMQ_POLLIN, 0});
        }

        int polled = zmq_poll(items.data(), static_cast<int>(items.size()), 20);
        if (polled < 0) {
            continue;
        }

        if (items[0].revents & ZMQ_POLLIN) {
            while (true) {
                zmq::message_t identity_frame;
                auto received = router.recv(identity_frame, zmq::recv_flags::dontwait);
                if (!received) {
                    break;
                }

                zmq::message_t request_frame;
                if (!router.recv(request_frame, zmq::recv_flags::none)) {
                    break;
                }

                std::string identity(
                    static_cast<char*>(identity_frame.data()),
                    identity_frame.size()
                );
                std::string request(
                    static_cast<char*>(request_frame.data()),
                    request_frame.size()
                );

                handle_request(
                    router,
                    identity,
                    request,
                    children,
                    pending,
                    dictionary,
                    context
                );
            }
        }

        for (size_t i = 0; i < child_ids.size(); ++i) {
            if (!(items[i + 1].revents & ZMQ_POLLIN)) {
                continue;
            }

            auto child_it = children.find(child_ids[i]);
            if (child_it == children.end()) {
                continue;
            }

            while (true) {
                zmq::message_t reply;
                auto received = child_it->second->recv(reply, zmq::recv_flags::dontwait);
                if (!received) {
                    break;
                }

                std::string message(static_cast<char*>(reply.data()), reply.size());
                std::istringstream input(message);
                unsigned long long token;

                if (!(input >> token)) {
                    continue;
                }

                auto pending_it = pending.find(token);
                if (pending_it == pending.end()) {
                    continue;
                }

                send_reply(router, pending_it->second.identity, message);
                pending.erase(pending_it);
            }
        }

        auto now = std::chrono::steady_clock::now();
        std::vector<unsigned long long> expired;

        for (const auto& [token, request] : pending) {
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - request.sent_at
            ).count();

            if (elapsed >= FORWARD_TIMEOUT_MS) {
                expired.push_back(token);
            }
        }

        for (unsigned long long token : expired) {
            auto it = pending.find(token);
            if (it == pending.end()) {
                continue;
            }

            send_reply(router, it->second.identity, std::to_string(token) + " UNAVAILABLE");
            pending.erase(it);
        }
    }

    return 0;
}
