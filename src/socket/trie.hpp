#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace mq::detail {

/// Byte-wise prefix trie mapping subscription prefixes to a value `V`
/// (a refcount for SUB filters, a pipe list for PUB fan-out). Matching walks
/// the message bytes once and visits every node on the path, so a lone empty
/// subscription costs O(1).
template <class V>
class Trie {
    struct Node {
        V value{};
        std::vector<std::pair<unsigned char, std::unique_ptr<Node>>> children;

        Node* child(unsigned char c) const noexcept {
            for (const auto& [k, n] : children)
                if (k == c) return n.get();
            return nullptr;
        }
    };

public:
    using bytes = std::span<const unsigned char>;

    V& operator[](bytes prefix) {
        Node* n = &root_;
        for (unsigned char c : prefix) {
            Node* next = n->child(c);
            if (!next) {
                n->children.emplace_back(c, std::make_unique<Node>());
                next = n->children.back().second.get();
            }
            n = next;
        }
        return n->value;
    }

    V* find(bytes prefix) noexcept {
        Node* n = &root_;
        for (unsigned char c : prefix) {
            n = n->child(c);
            if (!n) return nullptr;
        }
        return &n->value;
    }

    /// Visit the value of every node whose key is a prefix of `data`. The
    /// visitor returns false to stop early.
    template <class F>
    void match(bytes data, F&& f) {
        Node* n = &root_;
        if (!f(n->value)) return;
        for (unsigned char c : data) {
            n = n->child(c);
            if (!n || !f(n->value)) return;
        }
    }

    /// Visit (prefix, value) for every node.
    template <class F>
    void for_each(F&& f) {
        std::string key;
        walk(root_, key, f);
    }

    /// Remove nodes whose value satisfies `is_empty` and that have no children.
    template <class Empty>
    void prune(Empty&& is_empty) {
        prune_node(root_, is_empty);
    }

private:
    template <class F>
    static void walk(Node& n, std::string& key, F& f) {
        f(std::string_view(key), n.value);
        for (auto& [c, child] : n.children) {
            key.push_back(static_cast<char>(c));
            walk(*child, key, f);
            key.pop_back();
        }
    }

    template <class Empty>
    static bool prune_node(Node& n, Empty& is_empty) {
        for (std::size_t i = 0; i < n.children.size();) {
            if (prune_node(*n.children[i].second, is_empty)) {
                n.children[i] = std::move(n.children.back());
                n.children.pop_back();
            } else {
                ++i;
            }
        }
        return n.children.empty() && is_empty(n.value);
    }

    Node root_;
};

} // namespace mq::detail
