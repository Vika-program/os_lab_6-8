#include <map>
#include <deque>
#include <unistd.h>
#include <signal.h>
#include <poll.h>
#include <iostream>
#include <string>
#include <memory>
#include <utility>
#include <zmq.hpp>
#include <vector>
#include <sys/wait.h>
#include <algorithm>
#include <chrono>
#include <sstream>
#include <cctype>
#include <cerrno>
#include <cstdint>

struct Node {
    pid_t pid;
    int parent;
    std::vector<int> children;
};

struct Request {
    int id;
    std::string key;
    std::string command;
    bool is_set;
    unsigned long long token;
    std::chrono::steady_clock::time_point sent_at;
};

const int REQUEST_TIMEOUT_MS = 5000;
const int WORKER_TIMEOUT_MS = 2500;

std::string get_address(int id) {
    return "ipc:///tmp/worker_" + std::to_string(id) + ".ipc";
}

bool parse_integer(const std::string& value, int& number) {
    std::istringstream input(value);
    input >> number;

    if (!input) {
        return false;
    }

    input >> std::ws;
    return input.eof();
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

bool get_route(
    int id,
    int& root,
    std::string& route,
    const std::map<int, Node>& nodes
) {
    std::vector<int> path;
    int current = id;

    while (current != -1) {
        auto it = nodes.find(current);
        if (it == nodes.end() || path.size() > nodes.size()) {
            return false;
        }

        path.push_back(current);
        current = it->second.parent;
    }

    if (path.empty()) {
        return false;
    }

    std::reverse(path.begin(), path.end());
    root = path[0];
    route = "-";

    for (size_t i = 1; i < path.size(); ++i) {
        if (route == "-") {
            route = std::to_string(path[i]);
        }
        else {
            route += "," + std::to_string(path[i]);
        }
    }

    return true;
}

void create_socket(
    int id,
    zmq::context_t& context,
    std::map<int, std::unique_ptr<zmq::socket_t>>& sockets
) {
    auto socket = std::make_unique<zmq::socket_t>(context, zmq::socket_type::dealer);
    socket->set(zmq::sockopt::linger, 0);
    socket->connect(get_address(id));
    sockets[id] = std::move(socket);
}

std::string read_response(zmq::message_t& reply, unsigned long long expected_token) {
    std::string message(static_cast<char*>(reply.data()), reply.size());
    std::istringstream input(message);
    unsigned long long token;
    std::string response;

    if (!(input >> token) || token != expected_token) {
        return "UNAVAILABLE";
    }

    std::getline(input, response);
    auto pos = response.find_first_not_of(" \t");
    if (pos == std::string::npos) {
        return "";
    }

    return response.substr(pos);
}

std::string call(
    int id,
    const std::string& request,
    zmq::context_t& context,
    const std::map<int, Node>& nodes,
    unsigned long long& next_token
) {
    int root;
    std::string route;

    if (!get_route(id, root, route, nodes)) {
        return "UNAVAILABLE";
    }

    unsigned long long token = next_token++;

    try {
        zmq::socket_t socket(context, zmq::socket_type::dealer);
        socket.set(zmq::sockopt::linger, 0);
        socket.set(zmq::sockopt::sndtimeo, REQUEST_TIMEOUT_MS);
        socket.set(zmq::sockopt::rcvtimeo, REQUEST_TIMEOUT_MS);
        socket.connect(get_address(root));

        std::string message = std::to_string(token) + " " + route + " " + request;
        socket.send(zmq::buffer(message), zmq::send_flags::none);

        zmq::message_t reply;
        auto received = socket.recv(reply, zmq::recv_flags::none);

        if (!received) {
            return "UNAVAILABLE";
        }

        return read_response(reply, token);
    }
    catch (const zmq::error_t&) {
        return "UNAVAILABLE";
    }
}

bool ping_worker(
    int id,
    zmq::context_t& context,
    const std::map<int, Node>& nodes,
    unsigned long long& next_token
) {
    return call(id, "ping", context, nodes, next_token) == "OK";
}

bool is_descendant_or_self(int id, int ancestor, const std::map<int, Node>& nodes) {
    int current = id;

    while (current != -1) {
        if (current == ancestor) {
            return true;
        }

        auto it = nodes.find(current);
        if (it == nodes.end()) {
            return false;
        }

        current = it->second.parent;
    }

    return false;
}

bool has_requests_in_subtree(
    int id,
    const std::map<int, Node>& nodes,
    const std::map<int, unsigned long long>& active,
    const std::map<int, std::deque<Request>>& requests
) {
    for (const auto& [node_id, node] : nodes) {
        if (is_descendant_or_self(node_id, id, nodes)) {
            auto queue_it = requests.find(node_id);
            if (active.count(node_id) ||
                (queue_it != requests.end() && !queue_it->second.empty())) {
                return true;
            }
        }
    }

    return false;
}

void send_next(
    int id,
    zmq::context_t& context,
    const std::map<int, Node>& nodes,
    std::map<int, std::unique_ptr<zmq::socket_t>>& sockets,
    std::map<int, std::deque<Request>>& requests,
    std::map<int, unsigned long long>& active,
    std::map<unsigned long long, Request>& pending,
    unsigned long long& next_token
) {
    if (active.count(id) || requests[id].empty()) {
        return;
    }

    int root;
    std::string route;
    if (!get_route(id, root, route, nodes)) {
        std::cout << "Error:" << id << ": Not found" << std::endl;
        requests[id].clear();
        return;
    }

    if (sockets.count(root) == 0) {
        create_socket(root, context, sockets);
    }

    Request request = requests[id].front();
    requests[id].pop_front();
    request.token = next_token++;
    request.sent_at = std::chrono::steady_clock::now();

    std::string message = std::to_string(request.token) + " " + route + " " + request.command;

    try {
        sockets[root]->send(zmq::buffer(message), zmq::send_flags::none);
        active[id] = request.token;
        pending[request.token] = request;
    }
    catch (const zmq::error_t&) {
        std::cout << "Error:" << id << ": Node is unavailable" << std::endl;
        requests[id].clear();
    }
}

void print_result(const Request& request, const std::string& response) {
    int id = request.id;

    if (response == "OK") {
        std::cout << "Ok:" << id << std::endl;
    }
    else if (response == "NOT_FOUND") {
        std::cout << "Ok:" << id << ": '" << request.key << "' not found" << std::endl;
    }
    else if (response == "UNAVAILABLE") {
        std::cout << "Error:" << id << ": Node is unavailable" << std::endl;
    }
    else if (response == "ERROR") {
        std::cout << "Error:" << id << ": Worker error" << std::endl;
    }
    else if (!request.is_set) {
        std::cout << "Ok:" << id << ": " << response << std::endl;
    }
    else {
        std::cout << "Error:" << id << ": Unexpected response" << std::endl;
    }
}

void process_replies(
    zmq::context_t& context,
    const std::map<int, Node>& nodes,
    std::map<int, std::unique_ptr<zmq::socket_t>>& sockets,
    std::map<int, std::deque<Request>>& requests,
    std::map<int, unsigned long long>& active,
    std::map<unsigned long long, Request>& pending,
    unsigned long long& next_token
) {
    std::vector<int> roots;
    for (const auto& [root, socket] : sockets) {
        roots.push_back(root);
    }

    for (int root : roots) {
        auto socket_it = sockets.find(root);
        if (socket_it == sockets.end()) {
            continue;
        }

        while (true) {
            zmq::message_t reply;
            auto received = socket_it->second->recv(reply, zmq::recv_flags::dontwait);
            if (!received) {
                break;
            }

            std::string message(static_cast<char*>(reply.data()), reply.size());
            std::istringstream input(message);
            unsigned long long token;
            std::string response;

            if (!(input >> token)) {
                continue;
            }

            std::getline(input, response);
            auto pos = response.find_first_not_of(" \t");
            response = (pos == std::string::npos) ? "" : response.substr(pos);

            auto it = pending.find(token);
            if (it == pending.end()) {
                continue;
            }

            int id = it->second.id;
            print_result(it->second, response);
            pending.erase(it);
            active.erase(id);
            send_next(id, context, nodes, sockets, requests, active, pending, next_token);
        }
    }

    auto now = std::chrono::steady_clock::now();
    std::vector<unsigned long long> expired;

    for (const auto& [token, request] : pending) {
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - request.sent_at
        ).count();

        if (elapsed >= REQUEST_TIMEOUT_MS) {
            expired.push_back(token);
        }
    }

    for (unsigned long long token : expired) {
        auto it = pending.find(token);
        if (it == pending.end()) {
            continue;
        }

        int id = it->second.id;
        std::cout << "Error:" << id << ": Node is unavailable" << std::endl;
        pending.erase(it);
        active.erase(id);
        requests[id].clear();
    }
}

int main() {
    std::ios::sync_with_stdio(false);

    std::map<int, Node> nodes;
    std::map<int, std::unique_ptr<zmq::socket_t>> sockets;
    std::map<int, std::deque<Request>> requests;
    std::map<int, unsigned long long> active;
    std::map<unsigned long long, Request> pending;

    zmq::context_t context(1);
    unsigned long long next_token = 1;
    bool running = true;

    while (running) {
        process_replies(
            context, nodes, sockets, requests, active, pending, next_token
        );

        if (std::cin.rdbuf()->in_avail() <= 0) {
            pollfd input_fd = {STDIN_FILENO, POLLIN, 0};
            int result = poll(&input_fd, 1, 20);

            if (result < 0) {
                if (errno == EINTR) {
                    continue;
                }
                break;
            }

            if (result == 0) {
                continue;
            }
        }

        std::string line;
        if (!std::getline(std::cin, line)) {
            break;
        }

        std::istringstream input(line);
        std::string command;
        if (!(input >> command)) {
            continue;
        }

        if (command == "create") {
            int id;
            int parent = -1;

            if (!(input >> id)) {
                std::cout << "Error: Invalid arguments" << std::endl;
                continue;
            }

            std::string parent_text;
            if (input >> parent_text) {
                if (!parse_integer(parent_text, parent)) {
                    std::cout << "Error: Invalid arguments" << std::endl;
                    continue;
                }
            }

            if (id < 0 || parent < -1) {
                std::cout << "Error: Invalid arguments" << std::endl;
                continue;
            }

            if (nodes.count(id)) {
                std::cout << "Error: Already exists" << std::endl;
                continue;
            }

            if (parent != -1 && nodes.count(parent) == 0) {
                std::cout << "Error: Parent not found" << std::endl;
                continue;
            }

            if (parent != -1 && !ping_worker(parent, context, nodes, next_token)) {
                std::cout << "Error: Parent is unavailable" << std::endl;
                continue;
            }

            pid_t pid = fork();
            if (pid == -1) {
                std::cout << "Error: Cannot create process" << std::endl;
                continue;
            }

            if (pid == 0) {
                std::string id_str = std::to_string(id);
                execl("./worker", "worker", id_str.c_str(), (char*)nullptr);
                std::cerr << "Error: Cannot start Worker" << std::endl;
                _exit(1);
            }

            nodes[id] = {pid, parent, {}};
            bool linked = true;

            if (parent == -1) {
                create_socket(id, context, sockets);
            }
            else {
                linked = call(
                    parent,
                    "link " + std::to_string(id),
                    context,
                    nodes,
                    next_token
                ) == "OK";
            }

            if (!linked || !ping_worker(id, context, nodes, next_token)) {
                if (parent != -1 && linked) {
                    call(
                        parent,
                        "unlink " + std::to_string(id),
                        context,
                        nodes,
                        next_token
                    );
                }

                sockets.erase(id);
                nodes.erase(id);
                kill(pid, SIGTERM);
                waitpid(pid, nullptr, 0);
                std::cout << "Error: Cannot start Worker" << std::endl;
                continue;
            }

            if (parent != -1) {
                nodes[parent].children.push_back(id);
            }

            std::cout << "Ok: " << pid << std::endl;
        }
        else if (command == "exec") {
            int id;
            std::string key;

            if (!(input >> id >> key)) {
                std::cout << "Error: Invalid arguments" << std::endl;
                continue;
            }

            if (nodes.count(id) == 0) {
                std::cout << "Error:" << id << ": Not found" << std::endl;
                continue;
            }

            if (!is_valid_key(key)) {
                std::cout << "Error:" << id << ": Invalid key" << std::endl;
                continue;
            }

            std::string value;
            std::string extra;
            Request request{};
            request.id = id;
            request.key = key;
            request.is_set = false;

            if (input >> value) {
                int number;
                if (!parse_integer(value, number) || (input >> extra)) {
                    std::cout << "Error:" << id << ": Invalid value" << std::endl;
                    continue;
                }

                request.command = "set " + key + " " + std::to_string(number);
                request.is_set = true;
            }
            else {
                request.command = "get " + key;
            }

            requests[id].push_back(request);
            send_next(id, context, nodes, sockets, requests, active, pending, next_token);
        }
        else if (command == "remove") {
            int id;
            if (!(input >> id)) {
                std::cout << "Error: Invalid arguments" << std::endl;
                continue;
            }

            auto it = nodes.find(id);
            if (it == nodes.end()) {
                std::cout << "Error: Not found" << std::endl;
                continue;
            }

            while (has_requests_in_subtree(id, nodes, active, requests)) {
                process_replies(
                    context, nodes, sockets, requests, active, pending, next_token
                );
                usleep(1000);
            }

            if (!ping_worker(id, context, nodes, next_token)) {
                std::cout << "Error: Node is unavailable" << std::endl;
                continue;
            }

            int parent = it->second.parent;
            std::vector<int> children = it->second.children;
            bool topology_updated = true;

            if (parent != -1) {
                if (!ping_worker(parent, context, nodes, next_token)) {
                    std::cout << "Error: Node is unavailable" << std::endl;
                    continue;
                }

                std::vector<int> linked_children;
                for (int child : children) {
                    if (call(
                        parent,
                        "link " + std::to_string(child),
                        context,
                        nodes,
                        next_token
                    ) != "OK") {
                        topology_updated = false;
                        break;
                    }
                    linked_children.push_back(child);
                }

                if (topology_updated && call(
                    parent,
                    "unlink " + std::to_string(id),
                    context,
                    nodes,
                    next_token
                ) != "OK") {
                    topology_updated = false;
                }

                if (!topology_updated) {
                    for (int child : linked_children) {
                        call(
                            parent,
                            "unlink " + std::to_string(child),
                            context,
                            nodes,
                            next_token
                        );
                    }
                    std::cout << "Error: Node is unavailable" << std::endl;
                    continue;
                }

                auto& siblings = nodes[parent].children;
                siblings.erase(
                    std::remove(siblings.begin(), siblings.end(), id),
                    siblings.end()
                );

                for (int child : children) {
                    siblings.push_back(child);
                    nodes[child].parent = parent;
                }
            }
            else {
                sockets.erase(id);
                for (int child : children) {
                    nodes[child].parent = -1;
                    create_socket(child, context, sockets);
                }
            }

            kill(it->second.pid, SIGTERM);
            int status;
            while (waitpid(it->second.pid, &status, 0) == -1 && errno == EINTR) {
            }

            sockets.erase(id);
            nodes.erase(id);
            std::cout << "Ok" << std::endl;
        }
        else if (command == "ping") {
            int id;
            if (!(input >> id)) {
                std::cout << "Error: Invalid arguments" << std::endl;
                continue;
            }

            if (nodes.count(id) == 0) {
                std::cout << "Error: Not found" << std::endl;
                continue;
            }

            std::cout << "Ok: "
                      << (ping_worker(id, context, nodes, next_token) ? 1 : 0)
                      << std::endl;
        }
        else if (command == "exit") {
            running = false;
        }
        else {
            std::cout << "Error: Unknown command" << std::endl;
        }
    }

    while (!pending.empty()) {
        process_replies(
            context, nodes, sockets, requests, active, pending, next_token
        );
        if (!pending.empty()) {
            usleep(10000);
        }
    }

    for (const auto& [id, node] : nodes) {
        kill(node.pid, SIGTERM);
    }

    for (const auto& [id, node] : nodes) {
        int status;
        while (waitpid(node.pid, &status, 0) == -1 && errno == EINTR) {
        }
    }

    sockets.clear();
    return 0;
}
